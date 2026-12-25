"""Application configuration loaded from environment variables."""

from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "Tomato Live"
    env: str = "development"
    database_url: str = "sqlite+aiosqlite:///./tomato.db"
    db_path: str = "./tomato.db"

    jwt_secret: str = "tomato-live-dev-secret-change-in-prod"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440

    webhook_secret: str = "whsec_aiopen_r2_test"
    webhook_tolerance_seconds: int = 300

    enable_eval_hooks: bool = True

    rider_offline_seconds: int = 60
    offer_timeout_seconds: int = 30
    dispatch_radius_km: float = 10.0
    dispatch_worker_count: int = 4
    batching_max_detour_km: float = 2.5

    rate_limit_enabled: bool = True
    rate_limit_rpm: int = 6000

    openai_api_key: str = ""
    openai_model: str = "gpt-4o-mini"


@lru_cache
def get_settings() -> Settings:
    return Settings()
