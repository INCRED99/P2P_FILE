"""config.py - every tunable value lives here, read from environment variables or backend/.env.

Why one file: the rest of the code never calls os.getenv directly, so you can see every
setting in one place and Pydantic validates the types (a bad port or number fails at startup).
"""
from functools import lru_cache

from pydantic import BaseModel, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

class IceServer(BaseModel):
    """One entry of the list the browser passes to RTCPeerConnection (I1 A, I2 A).
    STUN needs only `urls`. username and credential stay empty until TURN exists."""
    urls: str | list[str]
    username: str | None = None
    credential: str | None = None

    @field_validator("urls")
    @classmethod
    def urls_must_use_known_schemes(cls, value: str | list[str]) -> str | list[str]:
        # A typo here would only show up later as a confusing WebRTC error in the browser.
        for url in [value] if isinstance(value, str) else value:
            if not url.startswith(("stun:", "turn:", "turns:")):
                raise ValueError(f"ICE url must start with stun:, turn: or turns: (got {url!r})")
        return value
class Settings(BaseSettings):
    # Read backend/.env when it exists (run uvicorn from the backend/ folder).
    # extra="ignore": keys this slice does not use (e.g. the Sarvam keys) do not cause errors.
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Where Redis listens. The N6 Docker command publishes port 6379 on localhost.
    redis_url: str = "redis://localhost:6379/0"

    # N2 B: seconds a disconnected peer's slot stays reserved so the same peer can rejoin.
    room_ttl_seconds: int = 60

    # Seconds a room lives while peers are (or recently were) connected; refreshed on each join.
    room_active_ttl_seconds: int = 86400

    # Browser origins allowed to open the WebSocket and call the API, comma separated.
    allowed_origins: str = "http://localhost:5173"

    # N8 B: largest accepted WebSocket message in bytes ...
    max_message_bytes: int = 65536

    # ... and how many bad messages one connection may send before it is closed.
    max_violations: int = 5

    # K1 B: rate limit on POST /rooms. One IP may create at most `create_rate_limit` rooms
    # per `create_rate_window_seconds`. Without it, a loop of POST /rooms fills Redis with
    # rooms that each live up to 24 hours. ge=1 makes a zero or negative value fail at startup.
    create_rate_limit: int = Field(default=10, ge=1)
    create_rate_window_seconds: int = Field(default=60, ge=1)

    # K1 B: which IP address is "the client"?
    #  False (default): use the address of the direct TCP connection.
    #  True: use the first value of the X-Forwarded-For header. Turn this on ONLY when a
    #  reverse proxy you control sits in front of the server and sets that header. If no such
    #  proxy exists, any client can send a fake header and dodge the limit.
    trust_proxy_headers: bool = False
     # I1 A / I2 A: ICE servers handed to browsers by GET /ice-servers. In .env this is a
    # JSON string. pydantic-settings parses it and validates every entry at startup.
    # Default: one public STUN server. TURN can be added later by config only.
    ice_servers: list[IceServer] = Field(
        default_factory=lambda: [IceServer(urls="stun:stun.l.google.com:19302")]
    )

    @property
    def origins_list(self) -> list[str]:
        """Turn the comma separated string into a clean list for origin checks."""
        return [origin.strip() for origin in self.allowed_origins.split(",") if origin.strip()]


@lru_cache
def get_settings() -> Settings:
    """Build Settings once and reuse it (lru_cache), so .env is read a single time."""
    return Settings()