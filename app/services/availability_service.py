import json
import logging
import time
from decimal import Decimal

from psycopg_pool import AsyncConnectionPool
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.config import Settings
from app.models import AvailabilityResponse, AvailableSeatOut
from app.services.lua_scripts import (
    build_availability_cache_key,
    build_availability_index_key,
    build_segment_lock_keys,
)

logger = logging.getLogger(__name__)


class AvailabilityService:
    """Calcule les sièges libres sur [from_order, to_order) avec Cache-Aside."""

    def __init__(
        self,
        pg_pool: AsyncConnectionPool,
        redis: Redis,
        settings: Settings,
    ) -> None:
        self._pg_pool = pg_pool
        self._redis = redis
        self._settings = settings

    async def get_availability(
        self,
        train_id: int,
        from_order: int,
        to_order: int,
        use_cache: bool = True,
    ) -> AvailabilityResponse:
        started_at = time.perf_counter()
        cache_key = build_availability_cache_key(train_id, from_order, to_order)
        cache_hit = False
        sql_seats: list[dict[str, str | int]] | None = None

        if use_cache:
            try:
                cached_raw = await self._redis.get(cache_key)
                if cached_raw is not None:
                    sql_seats = json.loads(cached_raw)
                    cache_hit = True
            except RedisError as exc:
                logger.warning("Lecture cache Redis impossible (%s), fallback SQL.", exc)

        if sql_seats is None:
            sql_seats = await self._fetch_sql_available_seats(train_id, from_order, to_order)
            if use_cache:
                await self._store_cache(train_id, cache_key, sql_seats)

        free_seats, locked_excluded = await self._exclude_redis_locked_seats(
            train_id=train_id,
            from_order=from_order,
            to_order=to_order,
            sql_seats=sql_seats,
        )

        elapsed_ms = (time.perf_counter() - started_at) * 1000.0
        return AvailabilityResponse(
            train_id=train_id,
            from_order=from_order,
            to_order=to_order,
            cache_hit=cache_hit,
            execution_time_ms=round(elapsed_ms, 3),
            total_available=len(free_seats),
            sql_available_count=len(sql_seats),
            redis_locked_excluded_count=locked_excluded,
            seats=[
                AvailableSeatOut(
                    seat_id=int(s["seat_id"]),
                    car_number=int(s["car_number"]),
                    seat_number=str(s["seat_number"]),
                    seat_class=str(s["seat_class"]),  # type: ignore[arg-type]
                    position=str(s["position"]),  # type: ignore[arg-type]
                    price_mad=Decimal(str(s["price_mad"])),
                )
                for s in free_seats
            ],
        )

    async def _fetch_sql_available_seats(
        self,
        train_id: int,
        from_order: int,
        to_order: int,
    ) -> list[dict[str, str | int]]:
        """Interroge PostgreSQL avec l'opérateur de chevauchement && sur int4range."""
        query = """
            SELECT
                s.seat_id,
                s.car_number,
                s.seat_number,
                s.seat_class,
                s.position,
                COALESCE(SUM(sf.price_mad), 0)::text AS price_mad
            FROM seats s
            LEFT JOIN segment_fares sf
                ON sf.train_id = s.train_id
               AND sf.seat_class = s.seat_class
               AND sf.from_order >= %s
               AND sf.to_order <= %s
            WHERE s.train_id = %s
              AND NOT EXISTS (
                  SELECT 1
                  FROM bookings b
                  WHERE b.train_id = s.train_id
                    AND b.seat_id = s.seat_id
                    AND b.status = 'CONFIRMED'
                    AND b.segment_range && int4range(%s, %s, '[)')
              )
            GROUP BY s.seat_id, s.car_number, s.seat_number, s.seat_class, s.position
            ORDER BY s.car_number, s.seat_id;
        """
        async with self._pg_pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    query,
                    (from_order, to_order, train_id, from_order, to_order),
                )
                rows = await cur.fetchall()

        return [
            {
                "seat_id": row[0],
                "car_number": row[1],
                "seat_number": row[2],
                "seat_class": row[3],
                "position": row[4],
                "price_mad": row[5],
            }
            for row in rows
        ]

    async def _store_cache(
        self,
        train_id: int,
        cache_key: str,
        payload: list[dict[str, str | int]],
    ) -> None:
        """Stocke la réponse SQL dans Redis et l'indexe pour invalidation ciblée."""
        index_key = build_availability_index_key(train_id)
        try:
            async with self._redis.pipeline(transaction=False) as pipe:
                pipe.set(cache_key, json.dumps(payload), ex=self._settings.cache_ttl_seconds)
                pipe.sadd(index_key, cache_key)
                pipe.expire(index_key, self._settings.cache_ttl_seconds * 2)
                await pipe.execute()
        except RedisError as exc:
            logger.warning("Écriture cache Redis impossible (%s).", exc)

    async def _exclude_redis_locked_seats(
        self,
        train_id: int,
        from_order: int,
        to_order: int,
        sql_seats: list[dict[str, str | int]],
    ) -> tuple[list[dict[str, str | int]], int]:
        """Filtre en un seul aller-retour MGET les sièges actuellement verrouillés."""
        if not sql_seats:
            return [], 0

        num_segments = to_order - from_order
        all_keys: list[str] = []
        for seat in sql_seats:
            all_keys.extend(
                build_segment_lock_keys(train_id, int(seat["seat_id"]), from_order, to_order)
            )

        try:
            lock_values = await self._redis.mget(all_keys)
        except RedisError as exc:
            logger.warning("Lecture verrous Redis impossible (%s).", exc)
            return sql_seats, 0

        available: list[dict[str, str | int]] = []
        locked_count = 0
        for idx, seat in enumerate(sql_seats):
            slice_start = idx * num_segments
            seat_locks = lock_values[slice_start : slice_start + num_segments]
            if any(val is not None for val in seat_locks):
                locked_count += 1
            else:
                available.append(seat)

        return available, locked_count

    async def invalidate_train_cache(
        self,
        train_id: int,
        from_order: int,
        to_order: int,
    ) -> int:
        """Invalide de façon ciblée toutes les clés de cache chevauchant [from_order, to_order)."""
        index_key = build_availability_index_key(train_id)
        try:
            tracked_keys = await self._redis.smembers(index_key)
            if not tracked_keys:
                return 0

            keys_to_delete: list[str] = []
            for key in tracked_keys:
                parts = key.split(":")
                if len(parts) != 7:
                    keys_to_delete.append(key)
                    continue
                try:
                    cached_from = int(parts[4])
                    cached_to = int(parts[6])
                except ValueError:
                    keys_to_delete.append(key)
                    continue
                if max(cached_from, from_order) < min(cached_to, to_order):
                    keys_to_delete.append(key)

            if not keys_to_delete:
                return 0

            async with self._redis.pipeline(transaction=False) as pipe:
                pipe.delete(*keys_to_delete)
                pipe.srem(index_key, *keys_to_delete)
                await pipe.execute()
            return len(keys_to_delete)
        except RedisError as exc:
            logger.warning("Invalidation du cache Redis échouée (%s).", exc)
            return 0
