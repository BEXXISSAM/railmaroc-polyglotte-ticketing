"""Configuration centralisée chargée depuis les variables d'environnement."""

from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Paramètres d'exécution de l'API, de PostgreSQL et de Redis."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # PostgreSQL 16
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "railmaroc_ticketing"
    postgres_user: str = "railmaroc_user"
    postgres_password: str = "railmaroc_secret_password"
    db_pool_min_size: int = 10
    db_pool_max_size: int = 60

    # Redis 7
    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0
    redis_password: str | None = None
    redis_max_connections: int = 150

    # Politiques de concurrence et de cache
    redis_lock_ttl_seconds: int = 120
    cache_ttl_seconds: int = 45
    default_payment_delay_ms: int = 150

    # API
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    log_level: str = "INFO"

    @property
    def postgres_dsn(self) -> str:
        """Construit le DSN PostgreSQL compatible psycopg 3."""
        return (
            f"host={self.postgres_host} "
            f"port={self.postgres_port} "
            f"dbname={self.postgres_db} "
            f"user={self.postgres_user} "
            f"password={self.postgres_password}"
        )

    @property
    def redis_url(self) -> str:
        """Construit l'URL Redis pour redis-py."""
        auth = f":{self.redis_password}@" if self.redis_password else ""
        return f"redis://{auth}{self.redis_host}:{self.redis_port}/{self.redis_db}"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Retourne l'instance singleton des paramètres."""
    return Settings()
