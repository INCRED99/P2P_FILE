"""smoke_test.py - plays two fake browsers against a RUNNING server and checks the protocol.

A smoke test = quick "does it basically work?" check, not a full test suite.
Needs: Redis running, server running (uvicorn app.main:app --port 8000), package `websockets`.

Settings can be overridden with environment variables:
  SMOKE_HTTP    base URL of the HTTP API        (default http://localhost:8000)
  SMOKE_WS      WebSocket URL                   (default ws://localhost:8000/ws)
  SMOKE_ORIGIN  an allowed Origin (must be in ALLOWED_ORIGINS)  (default http://localhost:5173)
  SMOKE_GRACE   room_ttl_seconds of the server  (default 60)

Rerun trap: the LAST section (rate limit) uses up the room-creation quota
(10 rooms per 60 s per IP). Wait a minute or run `docker restart p2p-redis` before a rerun.
"""
import asyncio
import json
import os
import sys
import urllib.error
import urllib.request
from email.message import Message  # type of response headers (case-insensitive .get)

import websockets
from websockets.exceptions import ConnectionClosed, InvalidHandshake

HTTP_URL = os.getenv("SMOKE_HTTP", "http://localhost:8000")
WS_URL = os.getenv("SMOKE_WS", "ws://localhost:8000/ws")
ORIGIN = os.getenv("SMOKE_ORIGIN", "http://localhost:5173")
GRACE = int(os.getenv("SMOKE_GRACE", "60"))

passed = 0
failed = 0


def check(name: str, condition: bool) -> None:
    """Print PASS/FAIL for one check and keep the totals."""
    global passed, failed
    if condition:
        passed += 1
        print(f"  PASS  {name}")
    else:
        failed += 1
        print(f"  FAIL  {name}")


def http(method: str, path: str) -> tuple[int, dict | None]:
    """Tiny blocking HTTP helper (standard library only). Returns (status, json or None)."""
    req = urllib.request.Request(HTTP_URL + path, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as err:  # 404, 422, 503 ... are answers, not crashes
        return err.code, None


async def http_async(method: str, path: str) -> tuple[int, dict | None]:
    # urllib blocks, so run it in a thread to keep the event loop free.
    return await asyncio.to_thread(http, method, path)


def http_headers(method: str, path: str) -> tuple[int, Message]:
    """Like http(), but returns (status, headers). Needed to read Retry-After on a 429.
    HTTPError is a normal answer here too: urllib raises it for 4xx/5xx, and it carries headers."""
    req = urllib.request.Request(HTTP_URL + path, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, resp.headers
    except urllib.error.HTTPError as err:
        return err.code, err.headers


async def open_ws(origin: str | None = ORIGIN):
    """Open one fake browser connection. origin=None sends no Origin header."""
    return await websockets.connect(WS_URL, origin=origin)


async def send(ws, obj: dict) -> None:
    await ws.send(json.dumps(obj))


async def recv(ws, timeout: float = 3.0) -> dict:
    """Wait for the next server message; a timeout means the server did not answer."""
    return json.loads(await asyncio.wait_for(ws.recv(), timeout))


async def main() -> None:
    # ---------------------------------------------------------------- HTTP basics
    print("HTTP")
    status, body = await http_async("GET", "/health")
    check("GET /health -> 200 and redis up", status == 200 and body["redis"] == "up")

    status, body = await http_async("POST", "/rooms")
    room_id = body["room_id"] if body else ""
    check("POST /rooms -> 22 char room_id", status == 200 and len(room_id) == 22)

    status, info = await http_async("GET", f"/rooms/{room_id}")
    check(
        "GET /rooms/{id} shows empty slots and no tokens",
        status == 200
        and "token" not in json.dumps(info)
        and all(not p["taken"] for p in info["peers"]),
    )
    status, _ = await http_async("GET", f"/rooms/{'A' * 22}")
    check("unknown room -> 404", status == 404)
    status, _ = await http_async("GET", "/rooms/short")
    check("malformed room id -> 422", status == 422)

    # ---------------------------------------------------------------- two peers join
    print("Join")
    a = await open_ws()
    await send(a, {"type": "join", "room_id": room_id})
    ja = await recv(a)
    check(
        "A joins: slot 1, not rejoined, alone",
        ja["type"] == "joined" and ja["slot"] == 1 and ja["rejoined"] is False and ja["peer_present"] is False,
    )

    b = await open_ws()
    await send(b, {"type": "join", "room_id": room_id})
    jb = await recv(b)
    check("B joins: slot 2, peer present", jb["type"] == "joined" and jb["slot"] == 2 and jb["peer_present"] is True)
    check("A is told peer-joined", (await recv(a))["type"] == "peer-joined")
    check("B (the arriver) is told create-offer (N3 B)", (await recv(b))["type"] == "create-offer")
    token_b = jb["peer_token"]

    # ---------------------------------------------------------------- relay
    print("Relay")
    await send(b, {"type": "offer", "sdp": "fake-offer"})
    m = await recv(a)
    check("offer B -> A with from_slot 2", m == {"type": "offer", "sdp": "fake-offer", "from_slot": 2})

    await send(a, {"type": "answer", "sdp": "fake-answer"})
    m = await recv(b)
    check("answer A -> B with from_slot 1", m == {"type": "answer", "sdp": "fake-answer", "from_slot": 1})

    cand = {"candidate": "candidate:1 1 udp 1 1.2.3.4 5000 typ host", "sdpMid": "0", "sdpMLineIndex": 0}
    await send(b, {"type": "ice-candidate", "candidate": cand})
    m = await recv(a)
    check("ice-candidate B -> A unchanged", m["type"] == "ice-candidate" and m["candidate"] == cand and m["from_slot"] == 2)

    # ---------------------------------------------------------------- error cases
    print("Errors")
    c = await open_ws()
    await send(c, {"type": "join", "room_id": room_id})
    check("third peer -> ROOM_FULL", (await recv(c))["code"] == "ROOM_FULL")
    await c.close()

    await send(a, {"type": "join", "room_id": room_id})
    check("second join on same socket -> ALREADY_JOINED", (await recv(a))["code"] == "ALREADY_JOINED")

    d = await open_ws()
    await send(d, {"type": "offer", "sdp": "x"})
    check("offer before join -> NOT_JOINED", (await recv(d))["code"] == "NOT_JOINED")
    await d.close()

    # Origin missing is allowed (C5); join an unknown but well-formed room.
    f = await open_ws(origin=None)
    await send(f, {"type": "join", "room_id": "A" * 22})
    check("no Origin header allowed (C5) and unknown room -> ROOM_NOT_FOUND", (await recv(f))["code"] == "ROOM_NOT_FOUND")
    await f.close()

    try:
        bad = await open_ws(origin="http://evil.example")
        await bad.close()
        check("bad Origin refused", False)
    except InvalidHandshake:
        check("bad Origin refused (HTTP 403 at handshake)", True)

    # Five bad messages on one socket = five strikes, then the server hangs up (N8 B).
    e = await open_ws()
    await e.send("{not json")
    check("broken JSON -> INVALID_JSON", (await recv(e))["code"] == "INVALID_JSON")
    await send(e, {"type": "bogus"})
    check("unknown type -> INVALID_MESSAGE", (await recv(e))["code"] == "INVALID_MESSAGE")
    await e.send("x" * 70000)
    check("70 KB message -> MESSAGE_TOO_LARGE", (await recv(e))["code"] == "MESSAGE_TOO_LARGE")
    await e.send(b"abc")
    check("binary frame -> INVALID_MESSAGE", (await recv(e))["code"] == "INVALID_MESSAGE")
    await e.send("{still not json")  # 5th strike (assumes max_violations = 5)
    await recv(e)  # the INVALID_JSON reply
    check("5th strike -> TOO_MANY_VIOLATIONS", (await recv(e))["code"] == "TOO_MANY_VIOLATIONS")
    try:
        await asyncio.wait_for(e.recv(), 3)
        check("server closes after strike limit", False)
    except ConnectionClosed as closed:
        check("server closes after strike limit (code 1008)", closed.rcvd is not None and closed.rcvd.code == 1008)

    # ---------------------------------------------------------------- leave and rejoin
    print("Leave and rejoin (N2 B, N7 A)")
    await b.close()
    m = await recv(a)
    check("A is told peer-left slot 2", m["type"] == "peer-left" and m["slot"] == 2)

    await send(a, {"type": "offer", "sdp": "x"})
    check("offer to absent peer -> PEER_NOT_CONNECTED", (await recv(a))["code"] == "PEER_NOT_CONNECTED")

    b2 = await open_ws()
    await send(b2, {"type": "join", "room_id": room_id, "peer_token": token_b})
    jb2 = await recv(b2)
    check(
        "B returns with token: same slot 2, same token, rejoined",
        jb2["slot"] == 2 and jb2["peer_token"] == token_b and jb2["rejoined"] is True and jb2["peer_present"] is True,
    )
    check("A is told peer-joined again", (await recv(a))["type"] == "peer-joined")
    check("returning B is told create-offer", (await recv(b2))["type"] == "create-offer")

    # ---------------------------------------------------------------- TTL shrinks when empty
    print("Room lifetime")
    await a.close()
    await b2.close()
    ttl = None
    for _ in range(20):  # the server needs a moment to notice the disconnects
        await asyncio.sleep(0.25)
        status, info = await http_async("GET", f"/rooms/{room_id}")
        if status == 200 and info["ttl_seconds"] <= GRACE:
            ttl = info["ttl_seconds"]
            break
    check(f"empty room TTL shrank to the grace period (<= {GRACE}s)", ttl is not None)

    # ---------------------------------------------------------------- rate limit (K1 B)
    # MUST stay last: it uses up the room-creation quota, so any later POST /rooms would get 429.
    print("Rate limit (K1 B)")
    status, headers = 200, None
    for _ in range(15):  # earlier checks already used 1 room; the limit is 10 per window
        status, headers = await asyncio.to_thread(http_headers, "POST", "/rooms")
        if status == 429:
            break
    check("repeated POST /rooms eventually -> 429", status == 429)

    retry_after = headers.get("Retry-After") if status == 429 else None
    check("429 carries a Retry-After header", retry_after is not None)
    check(
        "Retry-After is a whole number of seconds from 1 to the window (60)",
        retry_after is not None and retry_after.isdigit() and 1 <= int(retry_after) <= 60,
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:  # server down, timeout waiting for a reply, etc.
        print(f"\nTest aborted: {type(exc).__name__}: {exc}")
        print("Is Redis running and is the server started from the backend folder?")
        sys.exit(2)
    print(f"\n{passed} passed, {failed} failed")
    sys.exit(1 if failed else 0)