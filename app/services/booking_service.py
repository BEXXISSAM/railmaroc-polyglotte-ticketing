import asyncio
import logging
import secrets
import time
import uuid
from decimal import Decimal

from psycopg.errors import ExclusionViolation, ForeignKeyViolation
from psycopg_pool import AsyncConnectionPool

from app.config import Settings
from app.models import (
    BookingResponse,
    ConfirmBookingRequest,
    DirectBookingRequest,
    LockRequest,
    LockResponse,
)
from app.services.availability_service import AvailabilityService
from app.services.lua_scripts import RedisLockManager

logger = logging.getLogger(__name__)


class TicketingError(Exception):

    def __init__(self, message: str, status_code: int, error_code: str) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.error_code = error_code


class LockConflictError(TicketingError):

    def __init__(self, message: str = "Siège déjà verrouillé par un autre acheteur.") -> None:
        super().__init__(message, status_code=409, error_code="REDIS_LOCK_CONFLICT")


class LockOwnershipError(TicketingError):
    def __init__(self, message: str = "Verrou Redis expiré ou jeton invalide.") -> None:
        super().__init__(message, status_code=409, error_code="LOCK_EXPIRED_OR_INVALID")


class BookingConflictError(TicketingError):
    def __init__(
        self,
        message: str = "Conflit SQL : ce siège est déjà réservé sur un tronçon qui chevauche.",
    ) -> None:
        super().__init__(message, status_code=409, error_code="SQL_EXCLUSION_VIOLATION")


class PaymentFailedError(TicketingError):
    def __init__(self, message: str = "Le paiement a été refusé.") -> None:
        super().__init__(message, status_code=402, error_code="PAYMENT_FAILED")


class ResourceNotFoundError(TicketingError):
    def __init__(self, message: str) -> None:
        super().__init__(message, status_code=404, error_code="RESOURCE_NOT_FOUND")


class BookingService:
    def __init__(
        self,
        pg_pool: AsyncConnectionPool,
        lock_manager: RedisLockManager,
        availability_service: AvailabilityService,
        settings: Settings,
    ) -> None:
        self._pg_pool = pg_pool
        self._locks = lock_manager
        self._availability = availability_service
        self._settings = settings

    async def lock_seat(self, req: LockRequest) -> LockResponse:
        ttl = req.ttl_seconds or self._settings.redis_lock_ttl_seconds
        token = secrets.token_hex(16)
        acquired, keys = await self._locks.acquire(
            train_id=req.train_id,
            seat_id=req.seat_id,
            from_order=req.from_order,
            to_order=req.to_order,
            lock_token=token,
            ttl_seconds=ttl,
        )
        if not acquired:
            raise LockConflictError(
                f"Impossible de verrouiller le siège {req.seat_id} du train {req.train_id} "
                f"sur [{req.from_order}, {req.to_order}) : verrou Redis actif."
            )

        return LockResponse(
            lock_token=token,
            train_id=req.train_id,
            seat_id=req.seat_id,
            from_order=req.from_order,
            to_order=req.to_order,
            locked_segments=keys,
            ttl_seconds=ttl,
        )

    async def confirm_booking(self, req: ConfirmBookingRequest) -> BookingResponse:
        """Valide le paiement, exécute la transaction SQL, invalide le cache et libère Lua."""
        started_at = time.perf_counter()
        delay_ms = (
            req.payment_delay_ms
            if req.payment_delay_ms is not None
            else self._settings.default_payment_delay_ms
        )
        lock_released = False
        try:
            owns_lock = await self._locks.verify(
                train_id=req.train_id,
                seat_id=req.seat_id,
                from_order=req.from_order,
                to_order=req.to_order,
                lock_token=req.lock_token,
            )
            if not owns_lock:
                raise LockOwnershipError()

            await self._simulate_payment(delay_ms, req.simulate_payment_failure)

            # Seconde vérification après la latence de paiement : protège contre
            # un verrou expiré durant l'appel prestataire (filet avant SQL).
            still_owns_lock = await self._locks.verify(
                train_id=req.train_id,
                seat_id=req.seat_id,
                from_order=req.from_order,
                to_order=req.to_order,
                lock_token=req.lock_token,
            )
            if not still_owns_lock:
                raise LockOwnershipError(
                    "Le verrou Redis a expiré pendant le traitement du paiement."
                )

            booking_data = await self._persist_booking_transaction(
                train_id=req.train_id,
                seat_id=req.seat_id,
                from_order=req.from_order,
                to_order=req.to_order,
                customer_email=str(req.customer_email),
                customer_name=req.customer_name,
                payment_method=req.payment_method,
                lock_token=req.lock_token,
            )

            invalidated = await self._availability.invalidate_train_cache(
                train_id=req.train_id,
                from_order=req.from_order,
                to_order=req.to_order,
            )
            released_count = await self._locks.release(
                train_id=req.train_id,
                seat_id=req.seat_id,
                from_order=req.from_order,
                to_order=req.to_order,
                lock_token=req.lock_token,
            )
            lock_released = released_count > 0
            elapsed_ms = (time.perf_counter() - started_at) * 1000.0
            return BookingResponse(
                **booking_data,
                lock_token=req.lock_token,
                lock_released=lock_released,
                cache_keys_invalidated=invalidated,
                execution_time_ms=round(elapsed_ms, 3),
            )
        finally:
            if not lock_released:
                try:
                    await self._locks.release(
                        train_id=req.train_id,
                        seat_id=req.seat_id,
                        from_order=req.from_order,
                        to_order=req.to_order,
                        lock_token=req.lock_token,
                    )
                except Exception as exc:  # pragma: no cover - nettoyage défensif
                    logger.warning("Échec de libération de secours Lua : %s", exc)

    async def direct_booking(self, req: DirectBookingRequest) -> BookingResponse:
        """Enchaîne verrou Redis -> délai paiement -> transaction ACID -> invalidation -> libération."""
        started_at = time.perf_counter()
        delay_ms = (
            req.payment_delay_ms
            if req.payment_delay_ms is not None
            else self._settings.default_payment_delay_ms
        )
        ttl = req.lock_ttl_seconds or self._settings.redis_lock_ttl_seconds
        token = secrets.token_hex(16)
        lock_acquired = False
        lock_released = False

        if not req.skip_redis_lock:
            lock_acquired, _ = await self._locks.acquire(
                train_id=req.train_id,
                seat_id=req.seat_id,
                from_order=req.from_order,
                to_order=req.to_order,
                lock_token=token,
                ttl_seconds=ttl,
            )
            if not lock_acquired:
                raise LockConflictError()

        try:
            await self._simulate_payment(delay_ms, req.simulate_payment_failure)

            booking_data = await self._persist_booking_transaction(
                train_id=req.train_id,
                seat_id=req.seat_id,
                from_order=req.from_order,
                to_order=req.to_order,
                customer_email=str(req.customer_email),
                customer_name=req.customer_name,
                payment_method=req.payment_method,
                lock_token=token,
            )

            invalidated = await self._availability.invalidate_train_cache(
                train_id=req.train_id,
                from_order=req.from_order,
                to_order=req.to_order,
            )

            if lock_acquired:
                released_count = await self._locks.release(
                    train_id=req.train_id,
                    seat_id=req.seat_id,
                    from_order=req.from_order,
                    to_order=req.to_order,
                    lock_token=token,
                )
                lock_released = released_count > 0

            elapsed_ms = (time.perf_counter() - started_at) * 1000.0
            return BookingResponse(
                **booking_data,
                lock_token=token,
                lock_released=lock_released,
                cache_keys_invalidated=invalidated,
                execution_time_ms=round(elapsed_ms, 3),
            )
        finally:
            if lock_acquired and not lock_released:
                try:
                    await self._locks.release(
                        train_id=req.train_id,
                        seat_id=req.seat_id,
                        from_order=req.from_order,
                        to_order=req.to_order,
                        lock_token=token,
                    )
                except Exception as exc:  # pragma: no cover - nettoyage défensif
                    logger.warning("Échec de libération Lua dans finally : %s", exc)

    async def _simulate_payment(self, delay_ms: int, should_fail: bool) -> None:
        """Simule la latence d'une passerelle monétique (CMI / Wallet)."""
        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)
        if should_fail:
            raise PaymentFailedError("Paiement refusé par l'émetteur (simulation).")

    async def _persist_booking_transaction(
        self,
        train_id: int,
        seat_id: int,
        from_order: int,
        to_order: int,
        customer_email: str,
        customer_name: str,
        payment_method: str,
        lock_token: str,
    ) -> dict[str, object]:
        """Exécute la transaction atomique PostgreSQL (client + réservation + paiement)."""
        booking_ref = f"RAIL-{uuid.uuid4().hex[:10].upper()}"
        payment_ref = f"PAY-{uuid.uuid4().hex[:12].upper()}"

        try:
            async with self._pg_pool.connection() as conn:
                async with conn.transaction():
                    async with conn.cursor() as cur:
                        # 1. Récupère le siège et calcule le tarif exact depuis segment_fares
                        await cur.execute(
                            """
                            SELECT s.seat_class, COALESCE(SUM(sf.price_mad), 0) AS total_price
                            FROM seats s
                            LEFT JOIN segment_fares sf
                                ON sf.train_id = s.train_id
                               AND sf.seat_class = s.seat_class
                               AND sf.from_order >= %s
                               AND sf.to_order <= %s
                            WHERE s.seat_id = %s AND s.train_id = %s
                            GROUP BY s.seat_class;
                            """,
                            (from_order, to_order, seat_id, train_id),
                        )
                        seat_row = await cur.fetchone()
                        if seat_row is None:
                            raise ResourceNotFoundError(
                                f"Siège {seat_id} introuvable sur le train {train_id}."
                            )
                        seat_class: str = seat_row[0]
                        total_price = Decimal(str(seat_row[1]))
                        if total_price <= 0:
                            raise ResourceNotFoundError(
                                f"Aucun tarif configuré pour [{from_order}, {to_order})."
                            )

                        # 2. Upsert idempotent du client
                        await cur.execute(
                            """
                            INSERT INTO customers (full_name, email)
                            VALUES (%s, %s)
                            ON CONFLICT (email) DO UPDATE
                                SET full_name = EXCLUDED.full_name
                            RETURNING customer_id;
                            """,
                            (customer_name, customer_email),
                        )
                        customer_id = (await cur.fetchone())[0]  # type: ignore[index]

                        # 3. Insertion de la réservation (protégée par EXCLUDE USING gist)
                        await cur.execute(
                            """
                            INSERT INTO bookings (
                                booking_ref, train_id, seat_id, customer_id,
                                from_order, to_order, seat_class, total_price_mad,
                                status, lock_token
                            )
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'CONFIRMED', %s)
                            RETURNING booking_id, segment_range::text;
                            """,
                            (
                                booking_ref,
                                train_id,
                                seat_id,
                                customer_id,
                                from_order,
                                to_order,
                                seat_class,
                                total_price,
                                lock_token,
                            ),
                        )
                        booking_id, segment_range = await cur.fetchone()  # type: ignore[misc]

                        # 4. Insertion du paiement dans la même transaction ACID
                        await cur.execute(
                            """
                            INSERT INTO payments (
                                booking_id, amount_mad, method, payment_ref, status
                            )
                            VALUES (%s, %s, %s, %s, 'CAPTURED');
                            """,
                            (booking_id, total_price, payment_method, payment_ref),
                        )

            return {
                "booking_id": int(booking_id),
                "booking_ref": booking_ref,
                "payment_ref": payment_ref,
                "train_id": train_id,
                "seat_id": seat_id,
                "from_order": from_order,
                "to_order": to_order,
                "segment_range": str(segment_range),
                "seat_class": seat_class,
                "total_price_mad": total_price,
                "status": "CONFIRMED",
            }
        except ExclusionViolation as exc:
            raise BookingConflictError(
                f"Conflit PostgreSQL (excl_no_overlapping_seat_booking) sur le siège {seat_id} "
                f"du train {train_id} pour [{from_order}, {to_order})."
            ) from exc
        except ForeignKeyViolation as exc:
            raise ResourceNotFoundError(
                f"Trajet ou arrêts [{from_order}, {to_order}) invalides pour le train {train_id}."
            ) from exc
