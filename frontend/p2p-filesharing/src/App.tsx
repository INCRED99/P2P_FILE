/**
 * App.tsx - lobby and room screen (F4 B: plain, no radar styling yet).
 *
 *   No room yet  -> "lobby": create a room, or join by pasting a link / room ID
 *   In a room    -> RoomView: status, slot, other peer, copy-link, peer messages, log
 *
 * App owns the question "which room am I in?" (roomId). RoomView owns the connections.
 */
import { useEffect, useState, type FormEvent } from "react";

import { ApiError, createRoom } from "./api";
import { buildRoomLink, getRoomIdFromUrl, isValidRoomId, setRoomIdInUrl } from "./roomLink";
import { usePeer } from "./usePeer";
import { useSignaling, type Status } from "./useSignaling";

const STATUS_LABEL: Record<Status, string> = {
  connecting: "Connecting...",
  joined: "Joined",
  disconnected: "Disconnected",
  error: "This room cannot be used",
};

const DIRECTION_LABEL = { in: "IN", out: "OUT", info: "INFO" } as const;

/** Accept a full share link or a bare room ID; return the room ID or null. */
function extractRoomId(input: string): string | null {
  const text = input.trim();
  const candidate = text.includes("#") ? text.slice(text.lastIndexOf("#") + 1) : text;
  return isValidRoomId(candidate) ? candidate : null;
}

// ---- the room screen -------------------------------------------------------------------

/** One room: connects to the server and to the other browser, and shows both. */
function RoomView({ roomId, onLeave }: { roomId: string; onLeave: () => void }) {
  // Signaling plane: the WebSocket to the server.
  const { state, send, subscribe, rejoin } = useSignaling(roomId);
  // Data plane: the direct WebRTC link. Must come after useSignaling.
  const { received } = usePeer(send, subscribe, state.status);
  const [copyNote, setCopyNote] = useState<string | null>(null);
  const link = buildRoomLink(roomId);

  /** Copies the share link and reports the result. */
  async function handleCopy() {
    try {
      await navigator.clipboard.writeText(link);
      setCopyNote("Link copied.");
    } catch {
      setCopyNote("Copy failed. Select the link and copy it by hand.");
    }
  }

  return (
    <section>
      <h2>Room</h2>

      <label htmlFor="share-link">Share this link with the other person</label>
      <div className="row">
        <input id="share-link" type="text" readOnly value={link} onFocus={(e) => e.target.select()} />
        <button type="button" onClick={handleCopy}>
          Copy link
        </button>
      </div>
      {copyNote !== null && <p className="note">{copyNote}</p>}

      <dl className="status">
        <dt>Status</dt>
        <dd>{STATUS_LABEL[state.status]}</dd>
        <dt>Your slot</dt>
        <dd>{state.slot ?? "-"}</dd>
        <dt>Other peer</dt>
        <dd>{state.peerPresent ? "present" : "not here"}</dd>
        <dt>Rejoined</dt>
        <dd>{state.rejoined ? "yes (same slot as before)" : "no"}</dd>
      </dl>

      {state.error !== null && <p className="error">{state.error}</p>}

      <div className="row">
        {state.status === "disconnected" && (
          <button type="button" onClick={rejoin}>
            Rejoin
          </button>
        )}
        <button type="button" onClick={onLeave}>
          Leave room
        </button>
      </div>

      {/* Text that came straight from the other browser, not through the server. */}
      <h3>Peer messages</h3>
      <ul className="log">
        {received.map((text, index) => (
          // The list only grows, so the position is a safe key.
          <li key={index}>{text}</li>
        ))}
      </ul>

      <h3>Signaling messages</h3>
      {/* Newest first, so there is no scrolling logic to write. */}
      <ul className="log">
        {state.log
          .slice()
          .reverse()
          .map((entry) => (
            <li key={entry.id} className={`log-${entry.direction}`}>
              <span className="log-time">{entry.time}</span>{" "}
              <span className="log-dir">{DIRECTION_LABEL[entry.direction]}</span> {entry.text}
            </li>
          ))}
      </ul>
    </section>
  );
}

// ---- the app ---------------------------------------------------------------------------

/** Chooses between the lobby and the room screen. */
export default function App() {
  // Passing the function (not calling it) runs it only once, on the first render.
  const [roomId, setRoomId] = useState<string | null>(getRoomIdFromUrl);
  const [creating, setCreating] = useState(false);
  const [joinInput, setJoinInput] = useState("");
  const [lobbyError, setLobbyError] = useState<string | null>(null);

  // If the #fragment changes (pasted link, edited address), follow it.
  useEffect(() => {
    const onHashChange = () => setRoomId(getRoomIdFromUrl());
    window.addEventListener("hashchange", onHashChange);
    return () => window.removeEventListener("hashchange", onHashChange);
  }, []);

  /** Asks the server for a new room and enters it. */
  async function handleCreate() {
    setCreating(true);
    setLobbyError(null);
    try {
      const newRoomId = await createRoom();
      setRoomIdInUrl(newRoomId);
      setRoomId(newRoomId);
    } catch (error) {
      setLobbyError(error instanceof ApiError ? error.message : "Could not create a room.");
    } finally {
      setCreating(false);
    }
  }

  /** Enters the room typed or pasted into the form. */
  function handleJoin(event: FormEvent) {
    event.preventDefault(); // stop the browser from reloading the page
    const id = extractRoomId(joinInput);
    if (id === null) {
      setLobbyError("That does not look like a room link or room ID.");
      return;
    }
    setLobbyError(null);
    setRoomIdInUrl(id);
    setRoomId(id);
  }

  /** Returns to the lobby; unmounting RoomView closes both connections. */
  function handleLeave() {
    // Remove "#<room id>" from the address bar, keep the rest of the URL.
    window.history.replaceState(null, "", window.location.pathname + window.location.search);
    setRoomId(null);
    setJoinInput("");
  }

  return (
    <main className="app">
      <h1>
        P2P File Share <span className="tag">Slice 2: WebRTC test</span>
      </h1>

      {roomId === null ? (
        <section>
          <h2>Start</h2>
          <button type="button" onClick={handleCreate} disabled={creating}>
            {creating ? "Creating..." : "Create a room"}
          </button>

          <form onSubmit={handleJoin}>
            <label htmlFor="join-input">Or join with a link or room ID</label>
            <div className="row">
              <input
                id="join-input"
                type="text"
                value={joinInput}
                onChange={(e) => setJoinInput(e.target.value)}
                placeholder="https://.../#room-id"
              />
              <button type="submit">Join</button>
            </div>
          </form>

          {lobbyError !== null && <p className="error">{lobbyError}</p>}
        </section>
      ) : (
        // key={roomId}: a different room means a brand new RoomView, so its state starts fresh.
        <RoomView key={roomId} roomId={roomId} onLeave={handleLeave} />
      )}
    </main>
  );
}