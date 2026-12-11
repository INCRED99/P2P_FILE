"""main.py - HTTP endpoints and the /ws signaling endpoint.

Job split:
  config.py   settings            schemas.py  message shapes + error codes
  rooms.py    Redis room logic    main.py     wiring: HTTP, WebSocket, in-memory socket registry

Signaling only: this server forwards offer / answer / ice-candidate between the two peers.
File bytes never pass through here (they travel over the WebRTC DataChannel).
"""
import json
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Path, Request, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from pydantic import ValidationError
from redis.asyncio import Redis

from .config import Settings, get_settings
from .rooms import RoomStore
from .schemas import (
    ROOM_ID_PATTERN,
    AnswerMsg,
    ErrorCode,
    IceCandidateMsg,
    JoinMsg,
    LeaveMsg,
    OfferMsg,
    client_message_adapter,
    error_msg,
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("p2p")

# ---------------------------------------------------------------------------------------
# In-memory socket registry (C4).
# Redis stores WHO is in a room, but a live WebSocket object cannot be stored in Redis.
# So each server process keeps: room_id -> {slot: WebSocket}.
# Consequence: one server instance only for now (a second instance would not see these
# sockets). Fix later with Redis pub/sub.
# ---------------------------------------------------------------------------------------
registry: dict[str, dict[int, WebSocket]] = {}


def short(room_id: str) -> str:
    """Log only 6 chars of a room ID. The full ID is the only access control (N1 C)."""
    return room_id[:6]


def other_slot(slot: int) -> int:
    """Slots are 1 and 2, so the other one is 3 - slot."""
    return 3 - slot


async def safe_send(ws: WebSocket, data: dict) -> bool:
    """Send JSON; return False instead of raising if that socket is already dead.
    The peer's socket can close at any moment, and that must not crash this connection."""
    try:
        await ws.send_json(data)
        return True
    except Exception:
        return False


async def safe_close(ws: WebSocket, code: int = 1000) -> None:
    """Close a socket, ignoring 'already closed' errors."""
    try:
        await ws.close(code=code)
    except Exception:
        pass


def client_ip(request: Request, settings: Settings) -> str:
    """K1 B: which address is 'the client' for rate limiting?
    Default: the direct TCP peer. With trust_proxy_headers on, the first X-Forwarded-For
    value is used instead. Enable that ONLY behind a proxy you control that overwrites the
    header, because any client can send a fake one."""
    if settings.trust_proxy_headers:
        forwarded = request.headers.get("x-forwarded-for", "")
        first = forwarded.split(",")[0].strip()
        if first:
            return first
    return request.client.host if request.client else "unknown"


# ---------------------------------------------------------------------------------------
# App setup
# ---------------------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    """Runs once at startup and once at shutdown."""
    settings = get_settings()
    # decode_responses=True: Redis returns str instead of bytes (rooms.py expects str).
    client = Redis.from_url(settings.redis_url, decode_responses=True)
    store = RoomStore(client, settings)
    try:
        await store.ping()  # C6: refuse to start if Redis is down
    except Exception:
        log.error("Cannot reach Redis at %s. Start it: docker start p2p-redis", settings.redis_url)
        raise
    app.state.store = store
    log.info("Redis OK. Allowed origins: %s", settings.origins_list)
    yield
    await client.aclose()


app = FastAPI(title="P2P signaling server", lifespan=lifespan)

# CORS covers normal HTTP calls from the browser. It does NOT cover WebSockets,
# so /ws checks the Origin header by hand below.
app.add_middleware(
    CORSMiddleware,
    allow_origins=get_settings().origins_list,
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


def get_store(request: Request) -> RoomStore:
    return request.app.state.store


# ---------------------------------------------------------------------------------------
# HTTP endpoints
# ---------------------------------------------------------------------------------------
@app.get("/health")
async def health(request: Request):
    """Liveness check that also proves Redis answers."""
    try:
        await get_store(request).ping()
    except Exception:
        raise HTTPException(status_code=503, detail="Redis unreachable")
    return {"status": "ok", "redis": "up"}


@app.post("/rooms")
async def create_room(request: Request):
    """Create an empty room and return its ID. The client builds the share link from it."""
    store = get_store(request)

    # K1 B: one client may only create so many rooms per time window.
    allowed, retry_after = await store.check_create_rate(client_ip(request, get_settings()))
    if not allowed:
        log.warning("room creation rate limit hit")
        raise HTTPException(
            status_code=429,
            detail="Too many rooms created. Try again later.",
            headers={"Retry-After": str(retry_after)},  # seconds until the window resets
        )

    room_id = await store.create_room()
    log.info("room created %s...", short(room_id))
    return {"room_id": room_id}


@app.get("/rooms/{room_id}")
async def room_info(
    request: Request,
    # Same pattern as the WebSocket join, so a weird ID never reaches Redis.
    room_id: str = Path(min_length=16, max_length=64, pattern=ROOM_ID_PATTERN),
):
    """Debug view of a room. Never returns peer tokens."""
    info = await get_store(request).info(room_id)
    if info is None:
        raise HTTPException(status_code=404, detail="Room not found")
    return info


# ---------------------------------------------------------------------------------------
# WebSocket signaling
# ---------------------------------------------------------------------------------------
class Session:
    """State of ONE WebSocket connection: which room and slot it holds, how many bad
    messages it has sent. One Session object per connection keeps this state out of
    global variables."""

    def __init__(self, ws: WebSocket, store: RoomStore, settings: Settings) -> None:
        self.ws = ws
        self.store = store
        self.settings = settings
        self.room_id: str | None = None  # set after a successful join
        self.slot: int | None = None
        # K3 B: the generation number Redis gave this connection when it claimed the slot.
        # On disconnect it is sent back, so Redis can ignore the report if the slot has
        # been claimed again since (e.g. the same peer rejoined on a new socket).
        self.gen: int | None = None
        self.violations = 0

    async def reject(self, code: ErrorCode, detail: str, strike: bool = True) -> bool:
        """Send an error reply (N8 B). Returns True if the connection must now close.
        strike=False for honest timing errors (e.g. peer just left), so a normal client
        is never kicked for them."""
        await safe_send(self.ws, error_msg(code, detail))
        if not strike:
            return False
        self.violations += 1
        if self.violations >= self.settings.max_violations:
            await safe_send(self.ws, error_msg(ErrorCode.TOO_MANY_VIOLATIONS, "Closing connection."))
            await safe_close(self.ws, code=1008)  # 1008 = policy violation
            return True
        return False

    async def run(self) -> None:
        """Main loop: read one message, validate it, dispatch it."""
        while True:
            # receive() (not receive_text()) so a binary frame or a disconnect does not raise.
            message = await self.ws.receive()
            if message["type"] == "websocket.disconnect":
                return

            raw = message.get("text")
            if raw is None:  # binary frame: signaling is text JSON only
                if await self.reject(ErrorCode.INVALID_MESSAGE, "Only text frames are accepted."):
                    return
                continue

            # N8 B size limit. Measured in bytes, not characters.
            if len(raw.encode("utf-8")) > self.settings.max_message_bytes:
                if await self.reject(ErrorCode.MESSAGE_TOO_LARGE, "Message exceeds size limit."):
                    return
                continue

            # Step 1: is it JSON at all?
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                if await self.reject(ErrorCode.INVALID_JSON, "Message is not valid JSON."):
                    return
                continue

            # Step 2: does it match one of the known message shapes (D3, C8)?
            try:
                msg = client_message_adapter.validate_python(data)
            except ValidationError:
                if await self.reject(ErrorCode.INVALID_MESSAGE, "Unknown or malformed message."):
                    return
                continue

            # Step 3: dispatch. Each handler returns True if the connection must close.
            if isinstance(msg, JoinMsg):
                should_close = await self.on_join(msg)
            elif isinstance(msg, LeaveMsg):
                return  # cleanup() runs in the endpoint's finally block
            else:  # OfferMsg | AnswerMsg | IceCandidateMsg
                should_close = await self.on_relay(msg)
            if should_close:
                return

    async def on_join(self, msg: JoinMsg) -> bool:
        if self.room_id is not None:
            return await self.reject(ErrorCode.ALREADY_JOINED, "This connection already joined a room.")

        # The atomic slot claim happens inside Redis (Lua script in rooms.py).
        result = await self.store.join(msg.room_id, msg.peer_token)
        if result.status == "no_room":
            return await self.reject(ErrorCode.ROOM_NOT_FOUND, "Room does not exist or has expired.")
        if result.status == "full":
            return await self.reject(ErrorCode.ROOM_FULL, "Room already has two peers.")

        # status is "joined" (fresh peer) or "rejoined" (same peer came back with its token).
        # No await between here and the end of the registry update, so no other task can
        # interleave with it.
        rooms = registry.setdefault(msg.room_id, {})
        old_ws = rooms.get(result.slot)
        rooms[result.slot] = self.ws
        self.room_id, self.slot, self.gen = msg.room_id, result.slot, result.gen

        # Rejoin: the old socket may not be closed yet. We replaced it in the registry, so
        # its cleanup() sees it no longer owns the slot and does nothing. Even if it got
        # further, Redis would ignore its report because its generation is out of date (K3 B).
        if old_ws is not None and old_ws is not self.ws:
            await safe_close(old_ws, code=1000)

        peer_ws = rooms.get(other_slot(result.slot))
        await safe_send(
            self.ws,
            {
                "type": "joined",
                "room_id": msg.room_id,
                "slot": result.slot,
                "peer_token": result.token,  # client keeps it in sessionStorage (N7 A)
                "rejoined": result.status == "rejoined",
                "peer_present": peer_ws is not None,
            },
        )
        log.info("join room=%s... slot=%s status=%s", short(msg.room_id), result.slot, result.status)

        # N3 B: the peer who just ARRIVED creates the WebRTC offer. The server says so,
        # which avoids "glare" (both peers sending an offer at the same time).
        if peer_ws is not None:
            await safe_send(peer_ws, {"type": "peer-joined", "slot": result.slot})
            await safe_send(self.ws, {"type": "create-offer"})
        return False

    async def on_relay(self, msg: OfferMsg | AnswerMsg | IceCandidateMsg) -> bool:
        """Forward offer / answer / ice-candidate to the other peer, content untouched."""
        if self.room_id is None or self.slot is None:
            return await self.reject(ErrorCode.NOT_JOINED, "Join a room first.")

        peer_ws = registry.get(self.room_id, {}).get(other_slot(self.slot))
        if peer_ws is None:
            # Timing error, not abuse: do not count as a strike.
            return await self.reject(ErrorCode.PEER_NOT_CONNECTED, "The other peer is not connected.", strike=False)

        if isinstance(msg, IceCandidateMsg):
            payload = {"type": "ice-candidate", "candidate": msg.candidate, "from_slot": self.slot}
        else:  # offer or answer: both carry sdp
            payload = {"type": msg.type, "sdp": msg.sdp, "from_slot": self.slot}
        await safe_send(peer_ws, payload)
        return False

    async def cleanup(self) -> None:
        """Runs when the connection ends for any reason (leave, close, crash)."""
        if self.room_id is None or self.slot is None or self.gen is None:
            return  # never joined, nothing to undo

        rooms = registry.get(self.room_id)
        if rooms is None or rooms.get(self.slot) is not self.ws:
            return  # slot already taken over by a rejoin, leave it alone

        peer_ws = rooms.get(other_slot(self.slot))
        del rooms[self.slot]
        if not rooms:
            del registry[self.room_id]

        # Slot stays reserved for the grace period (N2 B); Redis shrinks the TTL if the
        # room is now empty. K3 B: Redis answers False if this report is stale, meaning the
        # peer already rejoined on a newer socket. Then nobody left, so say nothing.
        applied = True
        try:
            applied = await self.store.mark_left(self.room_id, self.slot, self.gen)
        except Exception:
            # Redis trouble: we cannot tell. This socket really is gone, so still inform the peer.
            log.exception("mark_left failed for room=%s...", short(self.room_id))

        if not applied:
            log.info("stale leave ignored room=%s... slot=%s", short(self.room_id), self.slot)
            return

        if peer_ws is not None:
            await safe_send(peer_ws, {"type": "peer-left", "slot": self.slot})
        log.info("left room=%s... slot=%s", short(self.room_id), self.slot)


@app.websocket("/ws")
async def signaling(websocket: WebSocket):
    settings = get_settings()

    # Browsers do not apply CORS to WebSockets, so check Origin by hand.
    # C5: a missing Origin header is allowed (non-browser tools send none, and any
    # non-browser client can fake the header anyway).
    origin = websocket.headers.get("origin")
    if origin is not None and origin not in settings.origins_list:
        log.warning("ws refused, origin=%s", origin)
        await websocket.close(code=1008)  # closing before accept() = HTTP 403 to the client
        return

    await websocket.accept()
    session = Session(websocket, websocket.app.state.store, settings)
    try:
        await session.run()
    except Exception:
        log.exception("signaling connection crashed")
    finally:
        await session.cleanup()
        await safe_close(websocket)