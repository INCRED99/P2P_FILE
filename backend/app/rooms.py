"""rooms.py - all Redis room logic. main.py never touches Redis keys directly.

Room layout (N4 B): one Redis HASH per room, key `room:<room_id>`:
    created_at        unix seconds (informational only, no logic reads it)
    peer1_token       secret token of the peer in slot 1   (N7 A)
    peer1_left_at     0 while connected, else Redis-clock seconds when it disconnected
    peer1_gen         generation counter of slot 1 (K3 B), see below
    peer2_token / peer2_left_at / peer2_gen   same for slot 2
The whole key has a TTL, so abandoned rooms delete themselves (N2 B).

Why Lua: "check the slot, then claim it" must be ONE atomic step. Done as separate
Redis calls, two peers joining at the same moment could both see slot 2 free and both
take it (a race condition). A Lua script runs inside Redis without interruption.

K2 B - one clock: the scripts read the time with Redis TIME instead of receiving it from
the app server. Every app server talks to the same Redis, so "left_at" and the grace-period
check always use the same clock, even when several servers run and their own clocks drift.
(Needs Redis 5+, where a script may write after calling TIME. This project uses Redis 7.)

K3 B - generation counter: every successful claim of a slot (fresh join OR rejoin)
increments peerN_gen and hands the new number to that connection. When the connection ends
it reports the number it holds. If the slot has been claimed again since, the numbers differ
and the late "left" report is ignored. This fixes the rejoin race: a dead old socket cleaning
up after the same peer already reconnected can no longer mark the slot as disconnected.
Like a deli ticket: the clerk calling number 41 is ignored once you hold number 42.
"""
import secrets
import time
from dataclasses import dataclass

from redis.asyncio import Redis

from .config import Settings

# ---- Lua: join -------------------------------------------------------------------
# KEYS[1] room key
# ARGV: 1 presented peer token ('' if none), 2 new token for a fresh peer,
#       3 grace seconds (N2 B), 4 active TTL seconds
# Returns {status, slot, token, gen}; status is no_room | rejoined | joined | full
JOIN_LUA = """
local key = KEYS[1]
local presented = ARGV[1]
local new_token = ARGV[2]
local grace = tonumber(ARGV[3])
local active_ttl = tonumber(ARGV[4])

-- Rooms are created only by POST /rooms; a missing key means unknown or expired room.
if redis.call('EXISTS', key) == 0 then
  return {'no_room', 0, '', 0}
end

-- K2 B: the one clock for everybody is Redis itself.
local t = redis.call('TIME')
local now = tonumber(t[1])

-- 1) Returning peer (N7 A): the presented token matches a slot, so reclaim it.
if presented ~= '' then
  for slot = 1, 2 do
    if redis.call('HGET', key, 'peer' .. slot .. '_token') == presented then
      redis.call('HSET', key, 'peer' .. slot .. '_left_at', 0)
      -- K3 B: new generation, so any older connection of this slot becomes stale.
      local gen = redis.call('HINCRBY', key, 'peer' .. slot .. '_gen', 1)
      redis.call('EXPIRE', key, active_ttl)
      return {'rejoined', slot, presented, gen}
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
    local gen = redis.call('HINCRBY', key, 'peer' .. slot .. '_gen', 1)
    redis.call('EXPIRE', key, active_ttl)
    return {'joined', slot, new_token, gen}
  end
end

-- 3) Both slots are connected or still reserved for a returning peer.
return {'full', 0, '', 0}
"""

# ---- Lua: leave ------------------------------------------------------------------
# KEYS[1] room key; ARGV: 1 slot ('1' or '2'), 2 generation held by the leaving
# connection, 3 grace seconds
# Returns 1 if the leave was applied, 0 if it was ignored (no such room, or stale).
# Marks the slot disconnected. If no peer is connected afterwards, the room is given
# only the grace period to live (N2 B), so a rejoin works but ghost rooms vanish.
LEAVE_LUA = """
local key = KEYS[1]
if redis.call('EXISTS', key) == 0 then
  return 0
end
local slot = ARGV[1]

-- K3 B: only the connection that holds the CURRENT generation may mark the slot as left.
local current = tonumber(redis.call('HGET', key, 'peer' .. slot .. '_gen') or '0')
if current ~= tonumber(ARGV[2]) then
  return 0
end

local t = redis.call('TIME')
local now = tonumber(t[1])
redis.call('HSET', key, 'peer' .. slot .. '_left_at', now)

local other = '1'
if slot == '1' then other = '2' end
local other_token = redis.call('HGET', key, 'peer' .. other .. '_token')
local other_left = tonumber(redis.call('HGET', key, 'peer' .. other .. '_left_at') or '0')
if (not other_token) or other_left > 0 then
  redis.call('EXPIRE', key, tonumber(ARGV[3]))
end
return 1
"""

# ---- Lua: rate limit for room creation (K1 B) ------------------------------------
# KEYS[1] counter key for one client; ARGV: 1 max requests, 2 window seconds
# Returns {allowed (1 or 0), seconds_until_the_window_resets}.
# Fixed window: the first request starts a countdown, later ones only add to the count.
# INCR and EXPIRE are in one script so a crash between them cannot leave a counter with
# no expiry, which would block that client forever.
RATE_LIMIT_LUA = """
local count = redis.call('INCR', KEYS[1])
local window = tonumber(ARGV[2])
if count == 1 then
  redis.call('EXPIRE', KEYS[1], window)
end
local ttl = redis.call('TTL', KEYS[1])
if ttl < 0 then
  -- Safety net: a counter must never live without an expiry.
  redis.call('EXPIRE', KEYS[1], window)
  ttl = window
end
if count > tonumber(ARGV[1]) then
  return {0, ttl}
end
return {1, ttl}
"""


@dataclass
class JoinResult:
    """What the join script decided."""
    status: str  # no_room | rejoined | joined | full
    slot: int
    token: str
    gen: int  # K3 B: generation of this claim; 0 when nothing was claimed


class RoomStore:
    """Thin wrapper around Redis that exposes room operations, not raw commands."""

    def __init__(self, client: Redis, settings: Settings) -> None:
        self._r = client
        self._s = settings
        # register_script sends the Lua source once and calls it by hash afterwards (EVALSHA).
        self._join_script = client.register_script(JOIN_LUA)
        self._leave_script = client.register_script(LEAVE_LUA)
        self._rate_script = client.register_script(RATE_LIMIT_LUA)

    @staticmethod
    def _key(room_id: str) -> str:
        return f"room:{room_id}"

    async def ping(self) -> None:
        """Raises if Redis is unreachable (used by /health and startup)."""
        await self._r.ping()

    async def check_create_rate(self, client_id: str) -> tuple[bool, int]:
        """K1 B: count one room-creation attempt for this client.
        Returns (allowed, seconds_until_reset). Every call counts, allowed or not."""
        # Cap the length: the id becomes part of a Redis key name.
        key = f"rate:create:{client_id[:64]}"
        allowed, ttl = await self._rate_script(
            keys=[key],
            args=[self._s.create_rate_limit, self._s.create_rate_window_seconds],
        )
        return bool(allowed), int(ttl)

    async def create_room(self) -> str:
        """N1 C: unguessable 128-bit token. The room ID is the only access control."""
        room_id = secrets.token_urlsafe(16)
        key = self._key(room_id)
        # Pipeline = both commands sent together, so the hash never exists without a TTL.
        async with self._r.pipeline(transaction=True) as pipe:
            pipe.hset(key, "created_at", int(time.time()))  # informational only
            pipe.expire(key, self._s.room_active_ttl_seconds)
            await pipe.execute()
        return room_id

    async def join(self, room_id: str, presented_token: str | None) -> JoinResult:
        """Claim a slot atomically. Returns what happened (see JOIN_LUA)."""
        status, slot, token, gen = await self._join_script(
            keys=[self._key(room_id)],
            args=[
                presented_token or "",
                secrets.token_urlsafe(16),  # used only if this turns out to be a fresh peer
                self._s.room_ttl_seconds,  # grace period
                self._s.room_active_ttl_seconds,
            ],
        )
        return JoinResult(status=status, slot=int(slot), token=token, gen=int(gen))

    async def mark_left(self, room_id: str, slot: int, gen: int) -> bool:
        """Record a disconnect; the slot stays reserved for the grace period.
        Returns False if the report was stale (the slot was claimed again since), in
        which case nothing changed and the caller must not announce that the peer left."""
        applied = await self._leave_script(
            keys=[self._key(room_id)],
            args=[slot, gen, self._s.room_ttl_seconds],
        )
        return bool(applied)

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