
import logging
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.config import Settings, get_settings
from app.database import DatabaseManager
from app.models import (
    AvailabilityResponse,
    BookingResponse,
    ConfirmBookingRequest,
    DirectBookingRequest,
    HealthResponse,
    LockRequest,
    LockResponse,
    StationOut,
    TrainOut,
    TrainStopOut,
)
from app.services.availability_service import AvailabilityService
from app.services.booking_service import BookingService, TicketingError
from app.services.lua_scripts import RedisLockManager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("railmaroc.api")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Initialise les pools PostgreSQL / Redis au démarrage et les ferme proprement."""
    settings = get_settings()
    db_manager = DatabaseManager(settings)
    await db_manager.start()

    lock_manager = RedisLockManager(db_manager.require_redis())
    availability_service = AvailabilityService(
        pg_pool=db_manager.require_pg(),
        redis=db_manager.require_redis(),
        settings=settings,
    )
    booking_service = BookingService(
        pg_pool=db_manager.require_pg(),
        lock_manager=lock_manager,
        availability_service=availability_service,
        settings=settings,
    )

    app.state.settings = settings
    app.state.db = db_manager
    app.state.availability_service = availability_service
    app.state.booking_service = booking_service

    yield

    await db_manager.close()


app = FastAPI(
    title="RailMaroc Polyglotte — API de Billetterie Ferroviaire",
    description=(
        "Système distribué combinant PostgreSQL 16 (source de vérité ACID avec "
        "contrainte d'exclusion GiST sur int4range) et Redis 7 (verrous atomiques "
        "Lua multi-tronçons et cache Cache-Aside)."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(TicketingError)
async def ticketing_exception_handler(_: Request, exc: TicketingError) -> JSONResponse:
    """Convertit les erreurs métier typées en réponses JSON structurées."""
    return JSONResponse(
        status_code=exc.status_code,
        content={"error_code": exc.error_code, "detail": exc.message},
    )


def get_db(request: Request) -> DatabaseManager:
    return request.app.state.db


def get_availability_service(request: Request) -> AvailabilityService:
    return request.app.state.availability_service


def get_booking_service(request: Request) -> BookingService:
    return request.app.state.booking_service


def get_app_settings(request: Request) -> Settings:
    return request.app.state.settings


@app.get("/health", response_model=HealthResponse, tags=["Système"])
async def health(db: DatabaseManager = Depends(get_db)) -> HealthResponse:
    """Vérifie activement la connectivité et la latence PostgreSQL et Redis."""
    pg_status = "down"
    redis_status = "down"
    pg_latency_ms: float | None = None
    redis_latency_ms: float | None = None

    try:
        t0 = time.perf_counter()
        async with db.require_pg().connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT 1;")
                await cur.fetchone()
        pg_latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        pg_status = "up"
    except Exception as exc:
        logger.error("Health check PostgreSQL en échec : %s", exc)

    try:
        t0 = time.perf_counter()
        await db.require_redis().ping()
        redis_latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        redis_status = "up"
    except Exception as exc:
        logger.error("Health check Redis en échec : %s", exc)

    overall = "ok" if (pg_status == "up" and redis_status == "up") else "degraded"
    return HealthResponse(
        status=overall,
        postgres=pg_status,
        redis=redis_status,
        postgres_latency_ms=pg_latency_ms,
        redis_latency_ms=redis_latency_ms,
    )


@app.get("/stations", response_model=list[StationOut], tags=["Réseau"])
async def list_stations(db: DatabaseManager = Depends(get_db)) -> list[StationOut]:
    """Retourne l'ensemble des gares du réseau ferroviaire marocain triées par nom."""
    async with db.require_pg().connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT station_id, code, name, city, region
                FROM stations
                ORDER BY name;
                """
            )
            rows = await cur.fetchall()
    return [
        StationOut(
            station_id=r[0],
            code=r[1],
            name=r[2],
            city=r[3],
            region=r[4],
        )
        for r in rows
    ]


@app.get("/trains", response_model=list[TrainOut], tags=["Réseau"])
async def list_trains(db: DatabaseManager = Depends(get_db)) -> list[TrainOut]:
    """Liste tous les trains avec leurs arrêts ordonnés (stop_order)."""
    async with db.require_pg().connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT
                    t.train_id, t.code, t.name, t.service_type, t.departure_time, t.total_seats,
                    ts.stop_order, st.station_id, st.code, st.name, st.city,
                    ts.arrival_offset_min, ts.departure_offset_min
                FROM trains t
                LEFT JOIN train_stops ts ON ts.train_id = t.train_id
                LEFT JOIN stations st ON st.station_id = ts.station_id
                ORDER BY t.departure_time, t.train_id, ts.stop_order;
                """
            )
            rows = await cur.fetchall()

    trains_map: dict[int, TrainOut] = {}
    stops_map: dict[int, list[TrainStopOut]] = defaultdict(list)

    for r in rows:
        train_id = r[0]
        if train_id not in trains_map:
            trains_map[train_id] = TrainOut(
                train_id=train_id,
                code=r[1],
                name=r[2],
                service_type=r[3],
                departure_time=r[4],
                total_seats=r[5],
                stops=[],
            )
        if r[6] is not None:
            stops_map[train_id].append(
                TrainStopOut(
                    stop_order=r[6],
                    station_id=r[7],
                    station_code=r[8],
                    station_name=r[9],
                    city=r[10],
                    arrival_offset_min=r[11],
                    departure_offset_min=r[12],
                )
            )

    result: list[TrainOut] = []
    for train_id, train in trains_map.items():
        train.stops = stops_map[train_id]
        result.append(train)
    return result


@app.get(
    "/trains/{train_id}/availability",
    response_model=AvailabilityResponse,
    tags=["Disponibilités"],
)
async def train_availability(
    train_id: int,
    from_order: int = Query(..., ge=1, description="Ordre de la gare de départ"),
    to_order: int = Query(..., ge=2, description="Ordre de la gare d'arrivée"),
    use_cache: bool = Query(default=True, description="Active la stratégie Cache-Aside Redis"),
    availability: AvailabilityService = Depends(get_availability_service),
) -> AvailabilityResponse:
    """Liste les sièges libres sur [from_order, to_order) (SQL + exclusion verrous Redis)."""
    if from_order >= to_order:
        raise HTTPException(
            status_code=422,
            detail="from_order doit être strictement inférieur à to_order.",
        )
    return await availability.get_availability(
        train_id=train_id,
        from_order=from_order,
        to_order=to_order,
        use_cache=use_cache,
    )


@app.post("/bookings/lock", response_model=LockResponse, status_code=201, tags=["Réservations"])
async def lock_booking_seat(
    payload: LockRequest,
    bookings: BookingService = Depends(get_booking_service),
) -> LockResponse:
    """Pose un verrou Redis temporaire multi-tronçons via script Lua atomique."""
    return await bookings.lock_seat(payload)


@app.post("/bookings/confirm", response_model=BookingResponse, status_code=201, tags=["Réservations"])
async def confirm_booking(
    payload: ConfirmBookingRequest,
    bookings: BookingService = Depends(get_booking_service),
) -> BookingResponse:
    """Valide le paiement, insère en transaction ACID, invalide le cache et libère le verrou Lua."""
    return await bookings.confirm_booking(payload)


@app.post("/bookings/direct", response_model=BookingResponse, status_code=201, tags=["Réservations"])
async def direct_booking(
    payload: DirectBookingRequest,
    bookings: BookingService = Depends(get_booking_service),
) -> BookingResponse:
    """Enchaîne verrouillage Redis + paiement + transaction PostgreSQL en un seul appel."""
    return await bookings.direct_booking(payload)
