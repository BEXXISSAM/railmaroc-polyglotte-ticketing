"""Gestion des pools de connexions asynchrones PostgreSQL (psycopg_pool) et Redis."""

import logging
from psycopg_pool import AsyncConnectionPool
from redis.asyncio import ConnectionPool as RedisConnectionPool
from redis.asyncio import Redis

from app.config import Settings

logger = logging.getLogger(__name__)


class DatabaseManager:
    """Encapsule le cycle de vie des pools PostgreSQL et Redis."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self.pg_pool: AsyncConnectionPool | None = None
        self.redis_pool: RedisConnectionPool | None = None
        self.redis: Redis | None = None

    async def start(self) -> None:
        """Ouvre les pools de connexions et valide leur disponibilité."""
        self.pg_pool = AsyncConnectionPool(
            conninfo=self._settings.postgres_dsn,
            min_size=self._settings.db_pool_min_size,
            max_size=self._settings.db_pool_max_size,
            timeout=15.0,
            open=False,
        )
        await self.pg_pool.open(wait=True, timeout=20.0)
        logger.info(
            "Pool PostgreSQL initialisé (min=%d, max=%d)",
            self._settings.db_pool_min_size,
            self._settings.db_pool_max_size,
        )

        self.redis_pool = RedisConnectionPool.from_url(
            self._settings.redis_url,
            max_connections=self._settings.redis_max_connections,
            decode_responses=True,
            socket_connect_timeout=5.0,
            socket_timeout=5.0,
        )
        self.redis = Redis(connection_pool=self.redis_pool)
        await self.redis.ping()
        logger.info(
            "Pool Redis initialisé (max=%d)",
            self._settings.redis_max_connections,
        )

    async def close(self) -> None:
        """Ferme proprement les pools PostgreSQL et Redis."""
        if self.redis is not None:
            await self.redis.aclose()
            self.redis = None
        if self.redis_pool is not None:
            await self.redis_pool.disconnect()
            self.redis_pool = None
        if self.pg_pool is not None:
            await self.pg_pool.close()
            self.pg_pool = None
        logger.info("Pools PostgreSQL et Redis fermés.")

    def require_pg(self) -> AsyncConnectionPool:
        """Retourne le pool PostgreSQL actif ou lève une RuntimeError."""
        if self.pg_pool is None:
            raise RuntimeError("Le pool PostgreSQL n'est pas initialisé.")
        return self.pg_pool

    def require_redis(self) -> Redis:
        """Retourne le client Redis actif ou lève une RuntimeError."""
        if self.redis is None:
            raise RuntimeError("Le client Redis n'est pas initialisé.")
        return self.redis
