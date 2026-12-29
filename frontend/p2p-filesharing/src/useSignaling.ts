/**
 * useSignaling.ts - a React hook that owns ONE signaling WebSocket for ONE room.
 *
 * It opens the socket, sends `join` (with the saved peer token when there is one), turns
 * every server message into state, and closes the socket when the component goes away.
 *
 * Other code (usePeer) can call subscribe() to receive every server message (W2 B).
 *
 * Use it in a component that is only rendered when a room ID exists, with key={roomId}.
 * A new key means a fresh component, so all state resets by itself when the room changes.
 */
import { useCallback, useEffect, useReducer, useRef, useState } from "react";

import { WS_URL } from "./config";
import {
    parseServerMessage,
    type ClientMessage,
    type ErrorMsg,
    type JoinMsg,
    type JoinedMsg,
    type ServerMessage,
    type Slot,
} from "./protocol";
import { loadToken, saveToken } from "./roomLink";

// ---- state -----------------------------------------------------------------------------

export type Status = "connecting" | "joined" | "disconnected" | "error";

/** A function that wants to be told about every server message. */
export type MessageListener = (msg: ServerMessage) => void;

export interface LogEntry {
    id: number;
    time: string;
    direction: "in" | "out" | "info";
    text: string;
}

export interface SignalingState {
    status: Status;
    slot: Slot | null;
    peerPresent: boolean;
    rejoined: boolean;
    error: string | null;
    log: LogEntry[];
    nextLogId: number;
}

const MAX_LOG_ENTRIES = 200;

// Errors after which this room is unusable from here on.
const FATAL_ERROR_CODES = new Set<string>(["ROOM_NOT_FOUND", "ROOM_FULL", "TOO_MANY_VIOLATIONS"]);

const initialState: SignalingState = {
    status: "connecting", // the effect below starts connecting as soon as the component appears
    slot: null,
    peerPresent: false,
    rejoined: false,
    error: null,
    log: [],
    nextLogId: 1,
};

type NewLogEntry = Omit<LogEntry, "id">;

type Action =
    | { type: "connecting" }
    | { type: "joined"; msg: JoinedMsg }
    | { type: "peer-joined" }
    | { type: "peer-left" }
    | { type: "server-error"; msg: ErrorMsg }
    | { type: "closed" }
    | { type: "log"; entry: NewLogEntry };

// A reducer is a pure function: (old state, action) -> new state. Every change to the
// signaling state goes through here, so there is one place to read to see what can happen.
function reducer(state: SignalingState, action: Action): SignalingState {
    switch (action.type) {
        case "connecting":
            return { ...state, status: "connecting", peerPresent: false, error: null };
        case "joined":
            return {
                ...state,
                status: "joined",
                slot: action.msg.slot,
                rejoined: action.msg.rejoined,
                peerPresent: action.msg.peer_present,
                error: null,
            };
        case "peer-joined":
            return { ...state, peerPresent: true };
        case "peer-left":
            return { ...state, peerPresent: false };
        case "server-error":
            return {
                ...state,
                status: FATAL_ERROR_CODES.has(action.msg.code) ? "error" : state.status,
                error: `${action.msg.code}: ${action.msg.detail}`,
            };
        case "closed":
            // Keep "error" so the real reason stays visible after the server hangs up.
            return { ...state, status: state.status === "error" ? "error" : "disconnected", peerPresent: false };
        case "log": {
            const entry: LogEntry = { ...action.entry, id: state.nextLogId };
            return {
                ...state,
                log: [...state.log, entry].slice(-MAX_LOG_ENTRIES),
                nextLogId: state.nextLogId + 1,
            };
        }
    }
}

// ---- helpers ---------------------------------------------------------------------------

/** Builds one log line with the current time. */
function makeEntry(direction: NewLogEntry["direction"], text: string): NewLogEntry {
    return { direction, text, time: new Date().toLocaleTimeString() };
}

/** One-line description for the log. Never prints the peer token or the full room ID. */
function describe(msg: ClientMessage | ServerMessage): string {
    switch (msg.type) {
        case "join":
            return `join room ${msg.room_id.slice(0, 6)}... ${msg.peer_token ? "(with saved token)" : "(new peer)"}`;
        case "joined":
            return `joined: slot ${msg.slot}, rejoined=${msg.rejoined}, peer_present=${msg.peer_present} (token hidden)`;
        case "peer-joined":
        case "peer-left":
            return `${msg.type}: slot ${msg.slot}`;
        case "create-offer":
            return "create-offer: you are the one who sends the WebRTC offer";
        case "offer":
        case "answer":
            return `${msg.type} (${msg.sdp.length} chars of sdp)${"from_slot" in msg ? ` from slot ${msg.from_slot}` : ""}`;
        case "ice-candidate":
            return `ice-candidate${"from_slot" in msg ? ` from slot ${msg.from_slot}` : ""}`;
        case "error":
            return `error ${msg.code}: ${msg.detail}`;
        case "leave":
            return "leave";
    }
}

// ---- the hook --------------------------------------------------------------------------

export function useSignaling(roomId: string) {
    const [state, dispatch] = useReducer(reducer, initialState);
    const socketRef = useRef<WebSocket | null>(null); // the live socket, for send()
    const listenersRef = useRef(new Set<MessageListener>()); // who wants server messages
    const [attempt, setAttempt] = useState(0); // bump it to open a fresh socket (rejoin)

    // Opens the socket and wires its events. Runs again when the room or attempt changes.
    useEffect(() => {
        const ws = new WebSocket(WS_URL);
        socketRef.current = ws;

        // THE IMPORTANT PART. React (StrictMode, in development) runs this effect, runs its
        // cleanup, then runs it again. The first socket must be closed and then ignored,
        // otherwise two sockets would join the room as two different peers.
        let active = true;

        // Connected: ask to join the room.
        ws.onopen = () => {
            if (!active) return;
            const join: JoinMsg = { type: "join", room_id: roomId, peer_token: loadToken(roomId) };
            ws.send(JSON.stringify(join));
            dispatch({ type: "log", entry: makeEntry("out", describe(join)) });
        };

        // A server message arrived: log it, update state, then tell the listeners.
        ws.onmessage = (event: MessageEvent) => {
            if (!active || typeof event.data !== "string") return;
            const msg = parseServerMessage(event.data);
            if (msg === null) {
                dispatch({ type: "log", entry: makeEntry("info", "ignored a message of unknown type") });
                return;
            }
            dispatch({ type: "log", entry: makeEntry("in", describe(msg)) });

            switch (msg.type) {
                case "joined":
                    saveToken(msg.room_id, msg.peer_token); // N7 A: needed to rejoin later
                    dispatch({ type: "joined", msg });
                    break;
                case "peer-joined":
                    dispatch({ type: "peer-joined" });
                    break;
                case "peer-left":
                    dispatch({ type: "peer-left" });
                    break;
                case "error":
                    dispatch({ type: "server-error", msg });
                    break;
                default:
                    break; // WebRTC messages change no state here; listeners handle them
            }

            // Hand every message, in arrival order, to each subscriber.
            listenersRef.current.forEach((listener) => listener(msg));
        };

        // The server or network closed the socket.
        ws.onclose = (event: CloseEvent) => {
            if (!active) return; // a socket we closed ourselves in the cleanup below
            dispatch({ type: "log", entry: makeEntry("info", `connection closed (code ${event.code})`) });
            dispatch({ type: "closed" });
        };

        // Cleanup: ignore this socket from now on and close it.
        return () => {
            active = false;
            ws.close();
            if (socketRef.current === ws) socketRef.current = null;
        };
    }, [roomId, attempt]);

    /** Send a message to the server. Returns false if the socket is not open. */
    const send = useCallback((msg: ClientMessage): boolean => {
        const ws = socketRef.current;
        if (ws === null || ws.readyState !== WebSocket.OPEN) return false;
        ws.send(JSON.stringify(msg));
        dispatch({ type: "log", entry: makeEntry("out", describe(msg)) });
        return true;
    }, []);

    /** Add a listener for server messages. Returns a function that removes it. */
    const subscribe = useCallback((listener: MessageListener) => {
        const listeners = listenersRef.current;
        listeners.add(listener);
        return () => {
            listeners.delete(listener);
        };
    }, []);

    /** H2 A: no automatic reconnect. The Rejoin button calls this; the saved token is reused. */
    const rejoin = useCallback(() => {
        dispatch({ type: "connecting" });
        setAttempt((n) => n + 1);
    }, []);

    return { state, send, subscribe, rejoin };
}