/**
 * usePeer.ts - a React hook that owns ONE peer object (W1 B).
 *
 * It connects peer.ts (WebRTC) to useSignaling (the WebSocket):
 *   incoming: subscribe() -> peer.onMessage   (W2 B)
 *   outgoing: peer.ts -> send()
 * When the signaling socket is lost, the peer is closed (W3 A).
 */
import { useEffect, useRef, useState } from "react";

import { createPeer } from "./peer";
import type { ClientMessage } from "./protocol";
import type { MessageListener, Status } from "./useSignaling";

export function usePeer(
    send: (msg: ClientMessage) => boolean,
    subscribe: (listener: MessageListener) => () => void,
    status: Status,
) {
    // The current peer object. A ref keeps it across re-renders without causing one.
    const peerRef = useRef<ReturnType<typeof createPeer> | null>(null);
    // Text that arrived from the other browser, for the screen.
    const [received, setReceived] = useState<string[]>([]);

    // True when the signaling socket is gone or the room is unusable.
    const lost = status === "disconnected" || status === "error";

    // Creates the peer while signaling is alive, and closes it when that ends.
    useEffect(() => {
        if (lost) return; // no socket, so no peer until Rejoin

        // Created on mount, not on "joined", so an early create-offer is never missed.
        const peer = createPeer(send, (text) => setReceived((list) => [...list, text]));
        peerRef.current = peer;

        // Every server message goes to the peer, which picks the ones it needs.
        const unsubscribe = subscribe(peer.onMessage);

        // Runs on socket loss, leaving the room and unmount.
        return () => {
            unsubscribe(); // stop new messages first
            peer.close(); // then shut the connection
            peerRef.current = null;
        };
    }, [send, subscribe, lost]);

    return { received };
}