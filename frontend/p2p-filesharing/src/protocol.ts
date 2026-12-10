/**
 * protocol.ts - TypeScript description of every signaling message.
 *
 * Mirrors backend/app/schemas.py (client -> server) and the messages built in
 * backend/app/main.py (server -> client). Field names stay snake_case on purpose:
 * they must match the JSON on the wire exactly, so there is no renaming layer to get wrong.
 *
 * Types exist only while you write and build code; they vanish in the browser. So incoming
 * data is still checked at runtime (see parseServerMessage at the bottom).
 */

// ---- shared pieces ---------------------------------------------------------------------

/** A room has exactly two slots (D2 B). */
export type Slot = 1 | 2;

/** Stable machine-readable error codes, same list as ErrorCode in schemas.py. */
export const ERROR_CODES = [
    "INVALID_JSON",
    "INVALID_MESSAGE",
    "MESSAGE_TOO_LARGE",
    "ROOM_NOT_FOUND",
    "ROOM_FULL",
    "NOT_JOINED",
    "ALREADY_JOINED",
    "PEER_NOT_CONNECTED",
    "TOO_MANY_VIOLATIONS",
] as const;
export type ErrorCode = (typeof ERROR_CODES)[number];

// ---- client -> server ------------------------------------------------------------------

/** First message on a connection. peer_token is sent only when rejoining (N7 A). */
export interface JoinMsg {
    type: "join";
    room_id: string;
    peer_token?: string | null;
}

/** WebRTC offer. `sdp` is the session description text. */
export interface OfferMsg {
    type: "offer";
    sdp: string;
}

/** WebRTC answer. */
export interface AnswerMsg {
    type: "answer";
    sdp: string;
}

/** One ICE candidate; null means "no more candidates". Built-in browser type. */
export interface IceCandidateMsg {
    type: "ice-candidate";
    candidate: RTCIceCandidateInit | null;
}

/** Leave on purpose. */
export interface LeaveMsg {
    type: "leave";
}

export type ClientMessage = JoinMsg | OfferMsg | AnswerMsg | IceCandidateMsg | LeaveMsg;

// ---- server -> client ------------------------------------------------------------------

/** Reply to a successful join. Keep peer_token in sessionStorage to rejoin later. */
export interface JoinedMsg {
    type: "joined";
    room_id: string;
    slot: Slot;
    peer_token: string;
    rejoined: boolean;
    peer_present: boolean;
}

/** The other peer arrived (or came back). */
export interface PeerJoinedMsg {
    type: "peer-joined";
    slot: Slot;
}

/** The other peer disconnected. Its slot stays reserved for the grace period (N2 B). */
export interface PeerLeftMsg {
    type: "peer-left";
    slot: Slot;
}

/** You are the peer who just arrived, so YOU create the WebRTC offer (N3 B). */
export interface CreateOfferMsg {
    type: "create-offer";
}

/** Relayed from the other peer, untouched, plus which slot sent it. */
export interface RelayedOfferMsg {
    type: "offer";
    sdp: string;
    from_slot: Slot;
}

export interface RelayedAnswerMsg {
    type: "answer";
    sdp: string;
    from_slot: Slot;
}

export interface RelayedIceCandidateMsg {
    type: "ice-candidate";
    candidate: RTCIceCandidateInit | null;
    from_slot: Slot;
}

export interface ErrorMsg {
    type: "error";
    code: ErrorCode;
    detail: string;
}

export type ServerMessage =
    | JoinedMsg
    | PeerJoinedMsg
    | PeerLeftMsg
    | CreateOfferMsg
    | RelayedOfferMsg
    | RelayedAnswerMsg
    | RelayedIceCandidateMsg
    | ErrorMsg;

// ---- runtime check ---------------------------------------------------------------------

const SERVER_TYPES = new Set<string>([
    "joined",
    "peer-joined",
    "peer-left",
    "create-offer",
    "offer",
    "answer",
    "ice-candidate",
    "error",
]);

/**
 * Turn raw WebSocket text into a ServerMessage, or null if it is not one.
 * Light check only: valid JSON, an object, and a known `type`. We trust the field contents
 * because the server is ours and already validates what it sends.
 */
export function parseServerMessage(raw: string): ServerMessage | null {
    let data: unknown;
    try {
        data = JSON.parse(raw);
    } catch {
        return null;
    }
    if (
        typeof data === "object" &&
        data !== null &&
        "type" in data &&
        typeof data.type === "string" &&
        SERVER_TYPES.has(data.type)
    ) {
        return data as ServerMessage;
    }
    return null;
}