"""Central, validated configuration (environment variables)."""
from functools import lru_cache

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    env: str = "development"
    database_url: str = "sqlite:///./audioforge.db"          # production: postgresql+psycopg://...
    redis_url: str = "memory://"                              # Celery broker; memory:// = in-process (dev/tests)
    kafka_bootstrap: str = ""                                 # empty = in-memory event bus
    kafka_topic: str = "audioforge.events"
    kafka_group: str = "audioforge-dispatcher"

    # object storage: empty bucket = local directory
    s3_bucket: str = ""
    s3_region: str = "us-east-1"
    s3_endpoint_url: str = ""
    local_storage_dir: str = "./data"

    # auth: "key:role,key:role" with roles admin|write|read
    api_keys: str = "dev-admin-key:admin,dev-read-key:read"

    # uploads
    max_upload_bytes: int = 2 * 1024**3
    multipart_part_size: int = 16 * 1024 * 1024

    # processing policy
    min_duration_s: float = 0.5
    reject_quality_below: int = 30
    near_dup_max_ber: float = 0.20          # bit-error-rate under which two fingerprints are "the same audio"
    fingerprint_seconds: int = 60
    lease_seconds: int = 300                # a worker owns an item for this long; expired lease => another may take over
    max_failures: int = 5                   # transient failures before an item is marked failed
    sweeper_stale_minutes: int = 10

    # AI providers (empty key = deterministic mock)
    elevenlabs_api_key: str = ""
    elevenlabs_base_url: str = "https://api.elevenlabs.io"
    elevenlabs_stt_model: str = "scribe_v1"
    openai_api_key: str = ""
    openai_base_url: str = "https://api.openai.com"
    openai_model: str = "gpt-4o-mini"
    provider_timeout_seconds: float = 120.0
    provider_max_retries: int = 3

    celery_eager: bool = False
    metrics_token: str = ""

    @model_validator(mode="after")
    def _production_guards(self) -> "Settings":
        if self.env == "production" and "dev-admin-key" in self.api_keys:
            raise ValueError("API_KEYS must not contain the development keys in production")
        return self

    def parsed_keys(self) -> dict[str, str]:
        out = {}
        for pair in self.api_keys.split(","):
            if ":" in pair:
                key, role = pair.rsplit(":", 1)
                out[key.strip()] = role.strip()
        return out


@lru_cache
def get_settings() -> Settings:
    return Settings()
