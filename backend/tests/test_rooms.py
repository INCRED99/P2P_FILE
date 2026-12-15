"""test_rooms.py - tests for rooms.py (RoomStore + the three Lua scripts) against a REAL Redis.

Fixtures come from conftest.py (never imported here, pytest hands them in by name):
  store        a RoomStore with default settings, on the empty test DB 15
  make_store   factory: make_store(room_ttl_seconds=1) = a RoomStore with changed settings
Every test starts with an empty Redis (conftest's clean_redis), so tests cannot affect each other.

Layout (P3 A): join -> atomicity (P7 A) -> rejoin -> stale leave (K3) -> grace and TTL -> rate limit (K1).
Async tests need no decorator: pytest.ini sets asyncio_mode = auto (P5 A).
"""
import asyncio
import json

# Real-time waits. Redis TIME has 1 second resolution, so the grace-period tests use a
# 1 second grace and sleep a bit more than 2 seconds to be safe (decision P8 below).
GRACE_SLEEP = 2.5


async def two_peers(store, room_id):
    """Helper: fill both slots with fresh peers. Returns (peer1_result, peer2_result)."""
    p1 = await store.join(room_id, None)
    p2 = await store.join(room_id, None)
    return p1, p2


# ====================================================================== join basics
async def test_create_room_returns_22_char_id_with_empty_slots(store):
    room = await store.create_room()
    assert len(room) == 22  # 16 random bytes in base64url (N1 C)
    info = await store.info(room)
    assert [p["taken"] for p in info["peers"]] == [False, False]


async def test_first_two_peers_get_slot_1_and_2_with_different_tokens(store):
    room = await store.create_room()
    p1, p2 = await two_peers(store, room)
    assert (p1.status, p1.slot, p1.gen) == ("joined", 1, 1)
    assert (p2.status, p2.slot, p2.gen) == ("joined", 2, 1)
    assert p1.token != p2.token  # each peer gets its own secret


async def test_third_peer_gets_full(store):
    room = await store.create_room()
    await two_peers(store, room)
    third = await store.join(room, None)
    assert third.status == "full"
    assert third.slot == 0  # nothing was claimed


async def test_join_unknown_room_gives_no_room(store):
    result = await store.join("A" * 22, None)  # well-formed ID, but never created
    assert result.status == "no_room"


# ====================================================================== atomicity (P7 A)
async def test_20_simultaneous_joins_claim_exactly_2_slots(store):
    """The reason the join is a Lua script (C1). 20 peers hit the same room at the same
    moment. With separate GET-then-SET calls, two peers could both see slot 2 free and
    both take it. Atomic script: exactly 2 win, 18 are told 'full', slots are 1 and 2 once."""
    room = await store.create_room()
    results = await asyncio.gather(*(store.join(room, None) for _ in range(20)))

    winners = [r for r in results if r.status == "joined"]
    losers = [r for r in results if r.status == "full"]
    assert len(winners) == 2
    assert len(losers) == 18
    assert sorted(r.slot for r in winners) == [1, 2]  # no slot handed out twice


# ====================================================================== rejoin (N2 B, N7 A)
async def test_rejoin_with_own_token_gets_same_slot_and_token(store):
    room = await store.create_room()
    first = await store.join(room, None)
    again = await store.join(room, first.token)
    assert again.status == "rejoined"
    assert again.slot == first.slot
    assert again.token == first.token  # same identity, not a new one


async def test_unknown_token_does_not_reclaim_a_slot(store):
    """A stranger who guesses or invents a token must not get into a full room."""
    room = await store.create_room()
    await two_peers(store, room)
    stranger = await store.join(room, "not-a-real-token-1234")
    assert stranger.status == "full"


async def test_generation_increases_on_every_claim(store):
    room = await store.create_room()
    first = await store.join(room, None)
    second = await store.join(room, first.token)
    third = await store.join(room, first.token)
    assert [first.gen, second.gen, third.gen] == [1, 2, 3]


async def test_peer_can_rejoin_within_grace_after_leaving(store):
    room = await store.create_room()
    p1, _ = await two_peers(store, room)
    assert await store.mark_left(room, p1.slot, p1.gen) is True
    back = await store.join(room, p1.token)  # well inside the 60 s grace period
    assert (back.status, back.slot) == ("rejoined", p1.slot)


# ====================================================================== stale leave (K3 B)
async def test_stale_leave_report_is_ignored(store):
    """K3 B, the hole the smoke test cannot reach. Peer reconnects on a new socket (gen 2);
    then the DEAD old socket finally reports leaving with gen 1. Redis must ignore it."""
    room = await store.create_room()
    old = await store.join(room, None)  # old socket holds gen 1
    new = await store.join(room, old.token)  # same peer back on a new socket, gen 2

    assert await store.mark_left(room, old.slot, old.gen) is False  # stale: ignored
    info = await store.info(room)
    assert info["peers"][0]["connected"] is True  # peer was NOT marked as left

    assert await store.mark_left(room, new.slot, new.gen) is True  # current gen: applied
    info = await store.info(room)
    assert info["peers"][0]["connected"] is False


async def test_leave_on_missing_room_returns_false(store):
    assert await store.mark_left("A" * 22, 1, 1) is False


# ====================================================================== grace period and TTL (N2 B, K2 B)
async def test_slot_stays_reserved_during_grace_then_frees_up(make_store):
    """Grace 1 s. While reserved, a stranger gets 'full'. After it passes, the stranger
    gets the slot with a NEW token (the old owner's token is gone)."""
    store = make_store(room_ttl_seconds=1)
    room = await store.create_room()
    p1, _ = await two_peers(store, room)
    await store.mark_left(room, p1.slot, p1.gen)

    assert (await store.join(room, None)).status == "full"  # slot 1 still reserved

    await asyncio.sleep(GRACE_SLEEP)
    newcomer = await store.join(room, None)
    assert (newcomer.status, newcomer.slot) == ("joined", p1.slot)
    assert newcomer.token != p1.token


async def test_empty_room_ttl_shrinks_to_grace_period(store, settings):
    room = await store.create_room()
    p1, p2 = await two_peers(store, room)
    assert (await store.info(room))["ttl_seconds"] > settings.room_ttl_seconds  # active: ~24 h

    await store.mark_left(room, p1.slot, p1.gen)
    await store.mark_left(room, p2.slot, p2.gen)  # last peer gone
    assert (await store.info(room))["ttl_seconds"] <= settings.room_ttl_seconds


async def test_empty_room_is_deleted_after_grace(make_store):
    store = make_store(room_ttl_seconds=1)
    room = await store.create_room()
    p1, p2 = await two_peers(store, room)
    await store.mark_left(room, p1.slot, p1.gen)
    await store.mark_left(room, p2.slot, p2.gen)

    await asyncio.sleep(2)
    assert await store.info(room) is None  # Redis removed the key by itself (no ghost rooms)


async def test_join_refreshes_ttl_back_to_active_lifetime(store):
    """C3: the 24 h lifetime is refreshed on each join. We shorten it by hand through the
    store's Redis client (test-only use of the private attribute), then join."""
    room = await store.create_room()
    await store._r.expire(f"room:{room}", 100)
    await store.join(room, None)
    assert (await store.info(room))["ttl_seconds"] > 100


# ====================================================================== info()
async def test_info_shows_flags_and_never_leaks_tokens(store):
    room = await store.create_room()
    p1, p2 = await two_peers(store, room)
    await store.mark_left(room, p2.slot, p2.gen)

    info = await store.info(room)
    assert info["peers"] == [
        {"slot": 1, "taken": True, "connected": True},
        {"slot": 2, "taken": True, "connected": False},
    ]
    dumped = json.dumps(info)
    assert p1.token not in dumped and p2.token not in dumped
    assert "token" not in dumped


async def test_info_of_unknown_room_is_none(store):
    assert await store.info("A" * 22) is None


# ====================================================================== rate limit (K1 B)
async def test_rate_limit_blocks_after_the_limit(make_store):
    store = make_store(create_rate_limit=3)
    results = [await store.check_create_rate("ip-a") for _ in range(5)]
    assert [allowed for allowed, _ in results] == [True, True, True, False, False]
    assert all(1 <= ttl <= 60 for _, ttl in results)  # seconds until reset, never 0 or negative


async def test_rate_limit_counts_each_client_separately(make_store):
    store = make_store(create_rate_limit=1)
    assert (await store.check_create_rate("ip-a"))[0] is True
    assert (await store.check_create_rate("ip-a"))[0] is False  # a is used up
    assert (await store.check_create_rate("ip-b"))[0] is True  # b is unaffected


async def test_rate_limit_resets_after_the_window(make_store):
    store = make_store(create_rate_limit=1, create_rate_window_seconds=1)
    assert (await store.check_create_rate("ip-a"))[0] is True
    assert (await store.check_create_rate("ip-a"))[0] is False
    await asyncio.sleep(1.5)
    assert (await store.check_create_rate("ip-a"))[0] is True  # new window


async def test_rate_limit_counter_always_has_an_expiry(store):
    """INCR + EXPIRE live in one Lua script so a counter can never exist without a TTL
    (otherwise that client would be blocked forever)."""
    await store.check_create_rate("ip-a")
    assert await store._r.ttl("rate:create:ip-a") > 0