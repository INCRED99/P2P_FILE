"""test_schemas.py - tests for app/schemas.py (message validation only).

Needs no Redis and no server: Pydantic validation is pure Python. The module-level
clean_redis below overrides the autouse fixture from conftest.py, so these tests run
even when the Redis container is stopped.
"""
import pytest
from pydantic import ValidationError

from app.schemas import (
    AnswerMsg,
    ErrorCode,
    IceCandidateMsg,
    JoinMsg,
    LeaveMsg,
    OfferMsg,
    client_message_adapter,
    error_msg,
)


@pytest.fixture(autouse=True)
def clean_redis():
    """Override conftest's autouse fixture: schema tests do not touch Redis."""
    yield


# 22 chars from the allowed alphabet, the same shape token_urlsafe(16) produces.
VALID_ID = "abcDEF123_-xyzABC12345"
VALID_TOKEN = "tokDEF123_-xyzABC12345"


def validate(data):
    """Run a dict through the same adapter main.py uses."""
    return client_message_adapter.validate_python(data)


# ---------- valid messages: each type is accepted and mapped to the right model ----------

VALID_CASES = [
    ({"type": "join", "room_id": VALID_ID}, JoinMsg),
    ({"type": "join", "room_id": VALID_ID, "peer_token": VALID_TOKEN}, JoinMsg),
    ({"type": "join", "room_id": VALID_ID, "peer_token": None}, JoinMsg),
    ({"type": "offer", "sdp": "v=0..."}, OfferMsg),
    ({"type": "answer", "sdp": "v=0..."}, AnswerMsg),
    ({"type": "ice-candidate", "candidate": {"candidate": "a=1", "sdpMid": "0"}}, IceCandidateMsg),
    ({"type": "ice-candidate", "candidate": None}, IceCandidateMsg),  # end-of-candidates
    ({"type": "ice-candidate"}, IceCandidateMsg),  # candidate defaults to None
    ({"type": "leave"}, LeaveMsg),
]


@pytest.mark.parametrize(
    "data, expected_model",
    VALID_CASES,
    ids=["join", "join+token", "join+null-token", "offer", "answer",
         "ice", "ice-null", "ice-omitted", "leave"],
)
def test_valid_message_maps_to_right_model(data, expected_model):
    # The discriminator (C8) must pick exactly the model for this `type`.
    assert isinstance(validate(data), expected_model)


# ---------- invalid messages: rejected before any room logic runs ----------

INVALID_CASES = [
    {},                                                   # no type at all
    {"type": "dance"},                                    # unknown type
    {"type": None},                                       # type is not a string
    {"type": "join"},                                     # missing room_id
    {"type": "join", "room_id": 12345},                   # wrong type for room_id
    {"type": "offer"},                                    # missing sdp
    {"type": "offer", "sdp": 123},                        # sdp must be a string
    {"type": "answer"},                                   # missing sdp
    {"type": "ice-candidate", "candidate": "not-a-dict"}, # candidate must be dict or null
    {"type": "ice-candidate", "candidate": [1, 2]},       # a list is not a dict
    {"type": "JOIN", "room_id": VALID_ID},                # type is case-sensitive
]


@pytest.mark.parametrize("data", INVALID_CASES)
def test_invalid_message_is_rejected(data):
    with pytest.raises(ValidationError):
        validate(data)


@pytest.mark.parametrize("not_a_dict", ["join", 42, None, ["join"]])
def test_non_object_payload_is_rejected(not_a_dict):
    # Valid JSON that is not an object (e.g. the text "join" or a list).
    with pytest.raises(ValidationError):
        validate(not_a_dict)


# ---------- room_id: pattern and length (N1 C) ----------

@pytest.mark.parametrize(
    "room_id",
    ["a" * 16, "a" * 64, "A-b_C" * 4, VALID_ID],
    ids=["min-16", "max-64", "dash-underscore", "typical-22"],
)
def test_room_id_accepts_valid(room_id):
    assert validate({"type": "join", "room_id": room_id}).room_id == room_id


@pytest.mark.parametrize(
    "room_id",
    [
        "a" * 15,                  # one char too short
        "a" * 65,                  # one char too long
        "",                        # empty
        "a" * 15 + " ",            # space
        "a" * 15 + "/",            # path separator
        "../" + "a" * 16,          # path traversal attempt
        "a" * 15 + ":",            # colon would look like a Redis key separator
        "a" * 15 + ".",            # dot is outside the alphabet
        "a" * 15 + "é",            # non-ASCII
        "a" * 16 + "\n",           # trailing newline (a regex "$" trap)
    ],
    ids=["short-15", "long-65", "empty", "space", "slash", "traversal",
         "colon", "dot", "non-ascii", "trailing-newline"],
)
def test_room_id_rejects_invalid(room_id):
    with pytest.raises(ValidationError):
        validate({"type": "join", "room_id": room_id})


# ---------- peer_token: same rules as room_id (C9) ----------

def test_peer_token_is_optional():
    assert validate({"type": "join", "room_id": VALID_ID}).peer_token is None


@pytest.mark.parametrize(
    "token",
    ["t" * 15, "t" * 65, "", "t" * 15 + " ", "t" * 15 + "/", "t" * 15 + "é", 12345],
    ids=["short", "long", "empty", "space", "slash", "non-ascii", "not-a-string"],
)
def test_peer_token_rejects_invalid(token):
    with pytest.raises(ValidationError):
        validate({"type": "join", "room_id": VALID_ID, "peer_token": token})


# ---------- current behavior that is a design gap (documented, not endorsed) ----------

def test_extra_fields_are_currently_ignored():
    # Pydantic default is extra="ignore". If we later set extra="forbid",
    # change this test to expect a ValidationError.
    msg = validate({"type": "leave", "junk": 1})
    assert isinstance(msg, LeaveMsg)
    assert not hasattr(msg, "junk")


def test_empty_sdp_is_currently_accepted():
    # No min_length on sdp. Only main.py's 64 KB message limit bounds its size.
    assert validate({"type": "offer", "sdp": ""}).sdp == ""


# ---------- error codes and the error message builder ----------

def test_error_codes_are_stable():
    # These strings are a contract with the frontend (protocol.ts) and, later,
    # the knowledge base (S4). Changing one is a breaking change.
    assert {c.value for c in ErrorCode} == {
        "INVALID_JSON", "INVALID_MESSAGE", "MESSAGE_TOO_LARGE", "ROOM_NOT_FOUND",
        "ROOM_FULL", "NOT_JOINED", "ALREADY_JOINED", "PEER_NOT_CONNECTED",
        "TOO_MANY_VIOLATIONS",
    }


def test_error_msg_shape_and_plain_string_code():
    msg = error_msg(ErrorCode.ROOM_FULL, "room is full")
    assert msg == {"type": "error", "code": "ROOM_FULL", "detail": "room is full"}
    assert type(msg["code"]) is str  # plain str, so json.dumps works without a custom encoder