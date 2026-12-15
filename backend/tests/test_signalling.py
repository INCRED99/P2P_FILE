"""test_signaling.py - tests for main.py: HTTP endpoints and the /ws signaling flow.

The whole FastAPI app runs INSIDE the test through the `client` fixture (P2 A, conftest.py).
Tests are plain sync functions: TestClient's WebSocket API is synchronous.

DANGER: ws.receive_json() waits forever if the server sends nothing. So every receive in
this file is one we EXPECT. pytest-timeout (timeout = 20 in pytest.ini, decision P9) kills a
test that hangs instead of freezing the whole run.

Not repeated here: what smoke_test.py already covers well (basic join, simple errors).
These tests cover what it cannot: ordering, strikes that must NOT happen, rejoin replacing
a live socket, the Origin rules, and the rate limit through HTTP.
"""
from contextlib import contextmanager

import pytest
from starlette.websockets import WebSocketDisconnect


# ====================================================================== helpers
@pytest.fixture
def hdr(settings):
    """Headers of a browser on an allowed origin (the first entry of ALLOWED_ORIGINS)."""
    return {"origin": settings.origins_list[0]}


def join(ws, room_id, token=None):
    """Send a join message and return the server's first reply."""
    msg = {"type": "join", "room_id": room_id}
    if token:
        msg["peer_token"] = token
    ws.send_json(msg)
    return ws.receive_json()


@contextmanager
def paired(client, hdr):
    """Two fake browsers already joined to one room, with the join chatter drained:
    A is slot 1, B is slot 2. Yields (a, b, room_id, joined_a, joined_b)."""
    room = client.post("/rooms").json()["room_id"]
    with client.websocket_connect("/ws", headers=hdr) as a, client.websocket_connect("/ws", headers=hdr) as b:
        ja = join(a, room)
        jb = join(b, room)
        assert a.receive_json()["type"] == "peer-joined"  # A learns B arrived
        assert b.receive_json()["type"] == "create-offer"  # B (the arriver) must create the offer
        yield a, b, room, ja, jb


# ====================================================================== relay
def test_relay_keeps_content_and_order(client, hdr):
    """The server must forward untouched (only adds from_slot) and must not reorder:
    ICE candidates arrive one by one (trickle ICE) and order matters to the browser."""
    with paired(client, hdr) as (a, b, room, ja, jb):
        b.send_json({"type": "offer", "sdp": "fake-offer"})
        assert a.receive_json() == {"type": "offer", "sdp": "fake-offer", "from_slot": 2}

        a.send_json({"type": "answer", "sdp": "fake-answer"})
        assert b.receive_json() == {"type": "answer", "sdp": "fake-answer", "from_slot": 1}

        candidates = [
            {"candidate": f"candidate:{i} 1 udp 1 1.2.3.4 5000 typ host", "sdpMid": "0", "sdpMLineIndex": 0}
            for i in range(10)
        ]
        for c in candidates:
            b.send_json({"type": "ice-candidate", "candidate": c})
        received = [a.receive_json() for _ in candidates]
        assert [m["candidate"] for m in received] == candidates  # same content, same order
        assert all(m["from_slot"] == 2 for m in received)


def test_null_ice_candidate_is_relayed_as_end_of_candidates(client, hdr):
    """A browser sends candidate = null when it has no more candidates. Must pass through."""
    with paired(client, hdr) as (a, b, room, ja, jb):
        a.send_json({"type": "ice-candidate", "candidate": None})
        assert b.receive_json() == {"type": "ice-candidate", "candidate": None, "from_slot": 1}


# ====================================================================== leave and disconnect
def test_explicit_leave_message_notifies_the_other_peer(client, hdr):
    with paired(client, hdr) as (a, b, room, ja, jb):
        a.send_json({"type": "leave"})
        assert b.receive_json() == {"type": "peer-left", "slot": 1}


def test_closing_a_socket_notifies_the_other_peer(client, hdr):
    """A plain disconnect (tab closed) must also produce peer-left. We leave B's
    `with` block, which closes its socket."""
    room = client.post("/rooms").json()["room_id"]
    with client.websocket_connect("/ws", headers=hdr) as a:
        join(a, room)
        with client.websocket_connect("/ws", headers=hdr) as b:
            join(b, room)
            a.receive_json()  # peer-joined
            b.receive_json()  # create-offer
        # B's socket is closed here
        assert a.receive_json() == {"type": "peer-left", "slot": 2}


def test_rejoin_on_new_socket_closes_old_one_and_sends_no_peer_left(client, hdr):
    """C4 + K3 through the real server. B comes back with its token on a NEW socket while
    the old one is still open. The server must close the old socket and tell A only
    'peer-joined' (B is back), never 'peer-left'."""
    with paired(client, hdr) as (a, b, room, ja, jb):
        with client.websocket_connect("/ws", headers=hdr) as b2:
            back = join(b2, room, token=jb["peer_token"])
            assert (back["rejoined"], back["slot"], back["peer_token"]) == (True, 2, jb["peer_token"])
            assert a.receive_json()["type"] == "peer-joined"  # not peer-left
            assert b2.receive_json()["type"] == "create-offer"

            with pytest.raises(WebSocketDisconnect):  # the server closed the old socket
                b.receive_json()

            # Outcome check: Redis still shows slot 2 connected (the old socket's late
            # cleanup did not mark it as left). This checks the result, not the timing;
            # the exact stale-report rule is tested directly in test_rooms.py.
            info = client.get(f"/rooms/{room}").json()
            assert info["peers"][1]["connected"] is True

            # And the new socket really owns the slot: its offer reaches A.
            b2.send_json({"type": "offer", "sdp": "after-rejoin"})
            assert a.receive_json() == {"type": "offer", "sdp": "after-rejoin", "from_slot": 2}


# ====================================================================== strikes (N8 B, M1 A, M2 A)
def test_bad_messages_close_the_connection_after_max_violations(client, hdr, settings):
    with client.websocket_connect("/ws", headers=hdr) as ws:
        for _ in range(settings.max_violations):
            ws.send_text("{not json")
            assert ws.receive_json()["code"] == "INVALID_JSON"
        assert ws.receive_json()["code"] == "TOO_MANY_VIOLATIONS"  # sent after the last strike
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 1008  # policy violation


def test_peer_not_connected_is_not_a_strike(client, hdr, settings):
    """M1 A: an honest client can hit this by timing (peer just left). Even far more than
    max_violations of them must not get the socket closed."""
    room = client.post("/rooms").json()["room_id"]
    with client.websocket_connect("/ws", headers=hdr) as ws:
        join(ws, room)  # alone in the room
        for _ in range(settings.max_violations + 3):
            ws.send_json({"type": "offer", "sdp": "x"})
            assert ws.receive_json()["code"] == "PEER_NOT_CONNECTED"
        ws.send_json({"type": "join", "room_id": room})  # proves the socket is still open
        assert ws.receive_json()["code"] == "ALREADY_JOINED"


def test_socket_stays_open_after_room_not_found_and_can_retry(client, hdr):
    """M2 A: after ROOM_NOT_FOUND the same socket may try again."""
    room = client.post("/rooms").json()["room_id"]
    with client.websocket_connect("/ws", headers=hdr) as ws:
        ws.send_json({"type": "join", "room_id": "A" * 22})
        assert ws.receive_json()["code"] == "ROOM_NOT_FOUND"
        assert join(ws, room)["type"] == "joined"


# ====================================================================== Origin (C5)
def test_unlisted_origin_is_refused_at_handshake(client):
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect("/ws", headers={"origin": "http://evil.example"}):
            pass


def test_missing_origin_is_allowed(client):
    """C5: non-browser tools send no Origin header, so none is accepted."""
    room = client.post("/rooms").json()["room_id"]
    with client.websocket_connect("/ws") as ws:  # no headers at all
        assert join(ws, room)["type"] == "joined"


# ====================================================================== HTTP
def test_health_reports_redis_up(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "redis": "up"}


def test_room_info_over_http_never_leaks_tokens(client, hdr):
    with paired(client, hdr) as (a, b, room, ja, jb):
        response = client.get(f"/rooms/{room}")
        assert response.status_code == 200
        assert ja["peer_token"] not in response.text
        assert jb["peer_token"] not in response.text


def test_room_info_rejects_bad_ids(client):
    assert client.get("/rooms/short").status_code == 422  # fails the length/pattern check
    assert client.get(f"/rooms/{'A' * 22}").status_code == 404  # well-formed but unknown


def test_create_room_returns_429_with_retry_after_when_over_the_limit(client, settings):
    for _ in range(settings.create_rate_limit):
        assert client.post("/rooms").status_code == 200
    blocked = client.post("/rooms")
    assert blocked.status_code == 429
    retry_after = blocked.headers["retry-after"]
    assert retry_after.isdigit() and 1 <= int(retry_after) <= settings.create_rate_window_seconds


def test_fake_forwarded_header_cannot_dodge_the_rate_limit(client, settings):
    """K1 B: TRUST_PROXY_HEADERS is off by default, so X-Forwarded-For is ignored. A client
    that invents a new 'address' per request must still hit the limit."""
    if settings.trust_proxy_headers:
        pytest.skip("TRUST_PROXY_HEADERS is on in this environment")
    for i in range(settings.create_rate_limit):
        assert client.post("/rooms", headers={"X-Forwarded-For": f"10.0.0.{i}"}).status_code == 200
    assert client.post("/rooms", headers={"X-Forwarded-For": "9.9.9.9"}).status_code == 429