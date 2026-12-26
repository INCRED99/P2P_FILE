/**
 * peer.ts - creates the direct WebRTC connection between the two browsers.
 * The WebSocket server only carries setup messages. Data then goes over the DataChannel.
 */

// Import only the message types. They are removed when the code is built.
import type { ClientMessage, ServerMessage } from "./protocol";

/**
 * createPeer: builds one peer controller.
 * send   - function that sends a message to the server over the WebSocket.
 * onText - function that receives text arriving from the other browser.
 */
export function createPeer(
    send: (msg: ClientMessage) => void,
    onText: (text: string) => void,
) {
    // The current direct connection. null means there is none.
    let pc: RTCPeerConnection | null = null;
    // The data pipe inside that connection.
    let channel: RTCDataChannel | null = null;
    // ICE candidates that arrived too early to be added.
    let pending: (RTCIceCandidateInit | null)[] = [];
    // A chain of promises, used to handle messages one at a time.
    let queue: Promise<void> = Promise.resolve();

    /** close: shuts the channel and the connection, then forgets both. */
    function close() {
        channel?.close(); // "?." means: call only if it exists
        pc?.close();  // close connection if it exists.
        channel = null;
        pc = null;
    }

    /** setup: stores a DataChannel and says what to do on its events. */
    function setup(ch: RTCDataChannel) {
        channel = ch; // remember it so close() can reach it
        ch.onopen = () => ch.send("hello"); // when ready, send a test message
        ch.onmessage = (e) => onText(String(e.data)); // pass received data to the caller
    }

    /** fresh: throws away the old connection and creates a new one. */
    function fresh() {
        close();

        const conn = new RTCPeerConnection({
            // The STUN server tells the browser its public address.
            iceServers: [{ urls: "stun:stun.l.google.com:19302" }],
        });
        // Runs for each network path the browser finds. null marks the end.
        conn.onicecandidate = (e) =>
            send({ type: "ice-candidate", candidate: e.candidate?.toJSON() ?? null });
        // Runs on the answering side when the other peer's channel arrives.
        conn.ondatachannel = (e) => setup(e.channel);
        pc = conn; // save as the current connection
        return conn;
    }

    /** flush: adds the saved candidates, then empties the list. */
    async function flush() {
        // "c ?? undefined" turns null into the end-of-candidates call.
        for (const c of pending) await pc!.addIceCandidate(c ?? undefined);
        pending = [];
    }

    /** handle: reacts to one message from the server. */
    async function handle(msg: ServerMessage) {
        switch (msg.type) {
            // We joined second, so we start the connection.
            case "create-offer": {
                const conn = fresh();
                pending = []; // old candidates are useless now
                setup(conn.createDataChannel("file")); // create the pipe before the offer
                await conn.setLocalDescription(await conn.createOffer()); // describe our side
                send({ type: "offer", sdp: conn.localDescription!.sdp }); // send that description
                break;
            }
            // We received the other peer's offer, so we answer it.
            case "offer": {
                const conn = fresh();
                await conn.setRemoteDescription({ type: "offer", sdp: msg.sdp }); // save their side
                await flush(); // early candidates can be added now
                await conn.setLocalDescription(await conn.createAnswer()); // describe our side
                send({ type: "answer", sdp: conn.localDescription!.sdp }); // reply to them
                break;
            }
            // Our offer was answered.
            case "answer":
                await pc?.setRemoteDescription({ type: "answer", sdp: msg.sdp });
                if (pc) await flush();
                break;
            // A possible network path from the other peer.
            case "ice-candidate":
                // Add it now if we know their description, else save it for later.
                if (pc?.remoteDescription) await pc.addIceCandidate(msg.candidate ?? undefined);
                else pending.push(msg.candidate);
                break;
            // The other peer left, so clean up.
            case "peer-left":
                close();
                pending = [];
                break;
        }
    }

    // The functions that the rest of the app can use.
    return {
        /** onMessage: queues a server message so async steps do not overlap. */
        onMessage(msg: ServerMessage) {
            // Run after the previous message finishes. Log errors and keep going.
            queue = queue.then(() => handle(msg)).catch(console.error);
        },
        close,
    };
}