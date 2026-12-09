"""rooms.py - all Redis room logic. main.py never touches Redis keys directly.

Room layout (N4 B): one Redis HASH per room, key `room:<room_id>`:
    created_at        unix seconds
    peer1_token       secret token of the peer in slot 1   (N7 A)
    peer1_left_at     0 while connected, else unix seconds when it disconnected
    peer2_token / peer2_left_at   same for slot 2
The whole key has a TTL, so abandoned rooms delete themselves (N2 B).

Why Lua: "check the slot, then claim it" must be ONE atomic step. Done as separate
Redis calls, two peers joining at the same moment could both see slot 2 free and both
take it (a race condition). A Lua script runs inside Redis without interruption.
"""
import secrets
import time
from dataclasses import dataclass

from redis.asyncio import Redis

from .config import Settings

# ---- Lua: join -------------------------------------------------------------------
# KEYS[1] room key
# ARGV: 1 presented peer token ('' if none), 2 new token for a fresh peer,
#       3 now (unix s), 4 grace seconds (N2 B), 5 active TTL seconds
# Returns {status, slot, token}; status is no_room | rejoined | joined | full
JOIN_LUA = """
local key = KEYS[1]
local presented = ARGV[1]
local new_token = ARGV[2]
local now = tonumber(ARGV[3])
local grace = tonumber(ARGV[4])
local active_ttl = tonumber(ARGV[5])

-- Rooms are created only by POST /rooms; a missing key means unknown or expired room.
if redis.call('EXISTS', key) == 0 then
  return {'no_room', 0, ''}
end

-- 1) Returning peer (N7 A): the presented token matches a slot, so reclaim it.
if presented ~= '' then
  for slot = 1, 2 do
    if redis.call('HGET', key, 'peer' .. slot .. '_token') == presented then
      redis.call('HSET', key, 'peer' .. slot .. '_left_at', 0)
      redis.call('EXPIRE', key, active_ttl)
      return {'rejoined', slot, presented}
    end
  end
end

-- 2) New peer: take the first free slot. A slot is free if nobody ever took it, or its
--    peer has been disconnected for longer than the grace period.
for slot = 1, 2 do
  local token = redis.call('HGET', key, 'peer' .. slot .. '_token')
  local left_at = tonumber(redis.call('HGET', key, 'peer' .. slot .. '_left_at') or '0')
  if (not token) or (left_at > 0 and (now - left_at) > grace) then
    redis.call('HSET', key, 'peer' .. slot .. '_token', new_token, 'peer' .. slot .. '_left_at', 0)
    redis.call('EXPIRE', key, active_ttl)
    return {'joined', slot, new_token}
  end
end

-- 3) Both slots are connected or still reserved for a returning peer.
return {'full', 0, ''}
"""

# ---- Lua: leave ------------------------------------------------------------------
# KEYS[1] room key; ARGV: 1 slot ('1' or '2'), 2 now (unix s), 3 grace seconds
# Marks the slot disconnected. If no peer is connected afterwards, the room is given
# only the grace period to live (N2 B), so a rejoin works but ghost rooms vanish.
LEAVE_LUA = """
local key = KEYS[1]
if redis.call('EXISTS', key) == 0 then
  return 0
end
local slot = ARGV[1]
redis.call('HSET', key, 'peer' .. slot .. '_left_at', ARGV[2])
local other = '1'
if slot == '1' then other = '2' end
local other_token = redis.call('HGET', key, 'peer' .. other .. '_token')
local other_left = tonumber(redis.call('HGET', key, 'peer' .. other .. '_left_at') or '0')
if (not other_token) or other_left > 0 then
  redis.call('EXPIRE', key, tonumber(ARGV[3]))
end
return 1
"""


@dataclass
class JoinResult:
    """What the join script decided."""
    status: str  # no_room | rejoined | joined | full
    slot: int
    token: str


class RoomStore:
    """Thin wrapper around Redis that exposes room operations, not raw commands."""

    def __init__(self, client: Redis, settings: Settings) -> None:
        self._r = client
        self._s = settings
        # register_script sends the Lua source once and calls it by hash afterwards (EVALSHA).
        self._join_script = client.register_script(JOIN_LUA)
        self._leave_script = client.register_script(LEAVE_LUA)

    @staticmethod
    def _key(room_id: str) -> str:
        return f"room:{room_id}"

    async def ping(self) -> None:
        """Raises if Redis is unreachable (used by /health and startup)."""
        await self._r.ping()

    async def create_room(self) -> str:
        """N1 C: unguessable 128-bit token. The room ID is the only access control."""
        room_id = secrets.token_urlsafe(16)
        key = self._key(room_id)
        # Pipeline = both commands sent together, so the hash never exists without a TTL.
        async with self._r.pipeline(transaction=True) as pipe:
            pipe.hset(key, "created_at", int(time.time()))
            pipe.expire(key, self._s.room_active_ttl_seconds)
            await pipe.execute()
        return room_id

    async def join(self, room_id: str, presented_token: str | None) -> JoinResult:
        """Claim a slot atomically. Returns what happened (see JOIN_LUA)."""
        status, slot, token = await self._join_script(
            keys=[self._key(room_id)],
            args=[
                presented_token or "",
                secrets.token_urlsafe(16),  # used only if this turns out to be a fresh peer
                int(time.time()),
                self._s.room_ttl_seconds,
                self._s.room_active_ttl_seconds,
            ],
        )
        return JoinResult(status=status, slot=int(slot), token=token)

    async def mark_left(self, room_id: str, slot: int) -> None:
        """Record a disconnect; the slot stays reserved for the grace period."""
        await self._leave_script(
            keys=[self._key(room_id)],
            args=[slot, int(time.time()), self._s.room_ttl_seconds],
        )

    async def info(self, room_id: str) -> dict | None:
        """Safe summary for debugging (never returns peer tokens). None if no such room."""
        key = self._key(room_id)
        data = await self._r.hgetall(key)
        if not data:
            return None
        peers = []
        for slot in (1, 2):
            has_token = f"peer{slot}_token" in data
            connected = has_token and int(data.get(f"peer{slot}_left_at", "0")) == 0
            peers.append({"slot": slot, "taken": has_token, "connected": connected})
        return {"peers": peers, "ttl_seconds": await self._r.ttl(key)}