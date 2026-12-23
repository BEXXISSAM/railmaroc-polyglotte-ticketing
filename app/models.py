"""Schémas Pydantic v2 pour la validation des requêtes et des réponses API."""

from datetime import datetime
from decimal import Decimal
from typing import Literal
from pydantic import BaseModel, ConfigDict, EmailStr, Field, model_validator


class HealthResponse(BaseModel):
    """État de santé des dépendances PostgreSQL et Redis."""

    status: Literal["ok", "degraded"]
    postgres: Literal["up", "down"]
    redis: Literal["up", "down"]
    postgres_latency_ms: float | None = None
    redis_latency_ms: float | None = None


class StationOut(BaseModel):
    """Représentation d'une gare ferroviaire."""

    model_config = ConfigDict(from_attributes=True)

    station_id: int
    code: str
    name: str
    city: str
    region: str


class TrainStopOut(BaseModel):
    """Arrêt ordonné d'un train sur son parcours."""

    stop_order: int
    station_id: int
    station_code: str
    station_name: str
    city: str
    arrival_offset_min: int
    departure_offset_min: int


class TrainOut(BaseModel):
    """Informations d'un train et liste ordonnée de ses arrêts."""

    train_id: int
    code: str
    name: str
    service_type: Literal["AL_BORAQ", "ATLAS", "TNR"]
    departure_time: datetime
    total_seats: int
    stops: list[TrainStopOut]


class AvailableSeatOut(BaseModel):
    """Siège disponible sur un intervalle [from_order, to_order)."""

    seat_id: int
    car_number: int
    seat_number: str
    seat_class: Literal["FIRST", "SECOND"]
    position: Literal["WINDOW", "AISLE", "CENTER"]
    price_mad: Decimal


class AvailabilityResponse(BaseModel):
    """Résultat de la recherche de disponibilités avec télémétrie cache."""

    train_id: int
    from_order: int
    to_order: int
    cache_hit: bool
    execution_time_ms: float
    total_available: int
    sql_available_count: int
    redis_locked_excluded_count: int
    seats: list[AvailableSeatOut]


class LockRequest(BaseModel):
    """Demande de pose d'un verrou Redis multi-tronçons."""

    train_id: int = Field(..., ge=1)
    seat_id: int = Field(..., ge=1)
    from_order: int = Field(..., ge=1)
    to_order: int = Field(..., ge=2)
    ttl_seconds: int | None = Field(default=None, ge=1, le=600)

    @model_validator(mode="after")
    def validate_segment(self) -> "LockRequest":
        if self.from_order >= self.to_order:
            raise ValueError("from_order doit être strictement inférieur à to_order.")
        return self


class LockResponse(BaseModel):
    """Confirmation d'acquisition du verrou Redis."""

    lock_token: str
    train_id: int
    seat_id: int
    from_order: int
    to_order: int
    locked_segments: list[str]
    ttl_seconds: int


class ConfirmBookingRequest(BaseModel):
    """Validation d'une réservation préalablement verrouillée."""

    lock_token: str = Field(..., min_length=8, max_length=64)
    train_id: int = Field(..., ge=1)
    seat_id: int = Field(..., ge=1)
    from_order: int = Field(..., ge=1)
    to_order: int = Field(..., ge=2)
    customer_email: EmailStr
    customer_name: str = Field(default="Voyageur", min_length=2, max_length=120)
    payment_method: Literal["CARD", "WALLET", "RAIL_PASS"] = "CARD"
    payment_delay_ms: int | None = Field(default=None, ge=0, le=15000)
    simulate_payment_failure: bool = False

    @model_validator(mode="after")
    def validate_segment(self) -> "ConfirmBookingRequest":
        if self.from_order >= self.to_order:
            raise ValueError("from_order doit être strictement inférieur à to_order.")
        return self


class DirectBookingRequest(BaseModel):
    """Enchaînement complet verrou Redis + paiement + transaction PostgreSQL."""

    train_id: int = Field(..., ge=1)
    seat_id: int = Field(..., ge=1)
    from_order: int = Field(..., ge=1)
    to_order: int = Field(..., ge=2)
    customer_email: EmailStr
    customer_name: str = Field(default="Voyageur", min_length=2, max_length=120)
    payment_method: Literal["CARD", "WALLET", "RAIL_PASS"] = "CARD"
    lock_ttl_seconds: int | None = Field(default=None, ge=1, le=600)
    payment_delay_ms: int | None = Field(default=None, ge=0, le=15000)
    simulate_payment_failure: bool = False
    # Utile uniquement pour démontrer la contrainte PostgreSQL ExclusionViolation
    # lorsqu'un verrou Redis est court-circuité ou expire trop tôt.
    skip_redis_lock: bool = False

    @model_validator(mode="after")
    def validate_segment(self) -> "DirectBookingRequest":
        if self.from_order >= self.to_order:
            raise ValueError("from_order doit être strictement inférieur à to_order.")
        return self


class BookingResponse(BaseModel):
    """Réponse détaillée d'une réservation confirmée en base PostgreSQL."""

    booking_id: int
    booking_ref: str
    payment_ref: str
    train_id: int
    seat_id: int
    from_order: int
    to_order: int
    segment_range: str
    seat_class: Literal["FIRST", "SECOND"]
    total_price_mad: Decimal
    status: Literal["CONFIRMED"]
    lock_token: str
    lock_released: bool
    cache_keys_invalidated: int
    execution_time_ms: float
