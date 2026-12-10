"""schemas.py - the signaling protocol: which messages a client may send, and the error codes.

D3: plain JSON with a `type` field, validated by Pydantic. A message that does not match
one of these shapes is rejected before any room logic runs.
"""
from enum import StrEnum
from typing import Annotated, Any, Literal, Union

from pydantic import BaseModel, Field, TypeAdapter

# Room IDs come from secrets.token_urlsafe(16) (N1 C): 22 chars of letters, digits, "-" and "_".
# The pattern also stops a client from injecting odd characters into the Redis key name.
ROOM_ID_PATTERN = r"^[A-Za-z0-9_-]+$"
RoomId = Annotated[str, Field(min_length=16, max_length=64, pattern=ROOM_ID_PATTERN)]


class JoinMsg(BaseModel):
    """First message on a connection. peer_token is present only when rejoining (N7 A)."""
    type: Literal["join"]
    room_id: RoomId
    # C9: same safe alphabet as room_id. Tokens come from secrets.token_urlsafe(16).
    peer_token: str | None = Field(
        default=None, min_length=16, max_length=64, pattern=ROOM_ID_PATTERN
    )

class OfferMsg(BaseModel):
    """WebRTC session description offer, relayed to the other peer untouched."""
    type: Literal["offer"]
    sdp: str


class AnswerMsg(BaseModel):
    """WebRTC session description answer, relayed to the other peer untouched."""
    type: Literal["answer"]
    sdp: str


class IceCandidateMsg(BaseModel):
    """One ice candidate (RTCIceCandidateInit as JSON). None marks end-of-candidates."""
    type: Literal["ice-candidate"]
    candidate: dict[str, Any] | None = None


class LeaveMsg(BaseModel):
    """Peer leaves on purpose."""
    type: Literal["leave"]


# Discriminated union: Pydantic reads the `type` field first and validates only that shape.
ClientMessage = Annotated[
    Union[JoinMsg, OfferMsg, AnswerMsg, IceCandidateMsg, LeaveMsg],
    Field(discriminator="type"),
]
client_message_adapter = TypeAdapter(ClientMessage)


class ErrorCode(StrEnum):
    """Stable machine-readable codes (S4: later mapped to knowledge-base articles)."""
    INVALID_JSON = "INVALID_JSON"
    INVALID_MESSAGE = "INVALID_MESSAGE"
    MESSAGE_TOO_LARGE = "MESSAGE_TOO_LARGE"
    ROOM_NOT_FOUND = "ROOM_NOT_FOUND"
    ROOM_FULL = "ROOM_FULL"
    NOT_JOINED = "NOT_JOINED"
    ALREADY_JOINED = "ALREADY_JOINED"
    PEER_NOT_CONNECTED = "PEER_NOT_CONNECTED"
    TOO_MANY_VIOLATIONS = "TOO_MANY_VIOLATIONS"


def error_msg(code: ErrorCode, detail: str) -> dict[str, str]:
    """Build the error message the server sends back (N8 B)."""
    return {"type": "error", "code": code.value, "detail": detail}