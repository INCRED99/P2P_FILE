/**
 * fileTransfer.ts - sends and receives ONE file at a time over an open DataChannel (W6 B).
 *
 * Protocol (W5 A), in this order on one channel:
 *   text   {"type":"file-start","id":...,"name":...,"size":...,"mime":...}
 *   binary chunk, chunk, chunk ...
 *   text   {"type":"file-end"}
 * Either side may send {"type":"file-cancel","id":...,"by":"sender"|"receiver"} (W8 B).
 *
 * peer.ts builds the connection. This file only uses the channel.
 */

// Size of one piece of the file.
const CHUNK_SIZE = 16 * 1024;
// Backpressure: pause above HIGH_WATER bytes waiting, resume at LOW_WATER.
const HIGH_WATER = 1024 * 1024;
const LOW_WATER = 256 * 1024;

/** Information about a file, sent before its bytes. */
export interface FileInfo {
    name: string;
    size: number;
    mime: string;
}

/** How far a transfer has got. */
export interface Progress {
    name: string;
    done: number; // bytes
    total: number; // bytes
}

/** Which of our two transfers: the outgoing one or the incoming one. */
export type Direction = "send" | "receive";

type ControlMessage =
    | ({ type: "file-start"; id: number } & FileInfo)
    | { type: "file-end" }
    | { type: "file-cancel"; id: number; by: "sender" | "receiver" };

/** Reads a text message. Returns null if it is not a valid control message. */
function parseControl(text: string): ControlMessage | null {
    try {
        const msg = JSON.parse(text);
        if (msg?.type === "file-end") return { type: "file-end" };
        // The other browser is not trusted, so check every field.
        if (
            msg?.type === "file-cancel" &&
            Number.isSafeInteger(msg.id) &&
            (msg.by === "sender" || msg.by === "receiver")
        ) {
            return { type: "file-cancel", id: msg.id, by: msg.by };
        }
        if (
            msg?.type === "file-start" &&
            Number.isSafeInteger(msg.id) &&
            typeof msg.name === "string" &&
            typeof msg.mime === "string" &&
            Number.isSafeInteger(msg.size) &&
            msg.size >= 0
        ) {
            return { type: "file-start", id: msg.id, name: msg.name, size: msg.size, mime: msg.mime };
        }
    } catch {
        // Not JSON: fall through.
    }
    return null;
}

/**
 * createFileTransfer: attaches file sending and receiving to a channel.
 * onFile  - called when a complete file has arrived.
 * onError - called when an incoming file is broken or cancelled by the sender.
 * onProgress - called as a transfer moves; null means that transfer is over.
 */
export function createFileTransfer(
    channel: RTCDataChannel,
    onFile: (info: FileInfo, file: Blob) => void,
    onError: (reason: string) => void,
    onProgress: (direction: Direction, progress: Progress | null) => void = () => { },
) {
    // The file being received right now. null means none.
    let incoming: { id: number; info: FileInfo; chunks: ArrayBuffer[]; received: number } | null = null;
    // True while we are sending, so two sends cannot mix their chunks.
    let sending = false;
    // Each file we send gets a number, so a late cancel cannot stop the next file.
    let sendId = 0;
    // True once the current outgoing file has been cancelled.
    let cancelled = false;

    // Ask for binary data as ArrayBuffer, not Blob.
    channel.binaryType = "arraybuffer";
    // The level at which the browser fires "bufferedamountlow".
    channel.bufferedAmountLowThreshold = LOW_WATER;

    /** report: passes progress on, only when the whole percentage changes. */
    const lastPercent: Record<Direction, number> = { send: -1, receive: -1 };
    function report(direction: Direction, name: string, done: number, total: number) {
        const percent = total === 0 ? 100 : Math.floor((done / total) * 100);
        if (percent === lastPercent[direction]) return; // avoids thousands of re-renders
        lastPercent[direction] = percent;
        onProgress(direction, { name, done, total });
    }

    /** clear: removes the progress display of one direction. */
    function clear(direction: Direction) {
        lastPercent[direction] = -1;
        onProgress(direction, null);
    }

    /** dropIncoming: forgets the file being received and its pieces. */
    function dropIncoming() {
        incoming = null;
        clear("receive");
    }

    /** fail: drops the incoming file and reports why. */
    function fail(reason: string) {
        dropIncoming();
        onError(reason);
    }

    /** handleControl: starts or finishes an incoming file. */
    function handleControl(msg: ControlMessage) {
        if (msg.type === "file-start") {
            const { id, name, size, mime } = msg;
            incoming = { id, info: { name, size, mime }, chunks: [], received: 0 };
            report("receive", name, 0, size);
            return;
        }
        if (msg.type === "file-cancel") {
            // The receiver asks us to stop sending, or the sender stopped.
            if (msg.by === "receiver") {
                if (msg.id === sendId) cancelled = true;
            } else if (incoming?.id === msg.id) {
                fail("The sender cancelled the file");
            }
            return;
        }
        if (incoming === null) return; // nothing to finish
        const { info, chunks, received } = incoming;
        if (received !== info.size) return fail("file is incomplete");
        dropIncoming();
        onFile(info, new Blob(chunks, { type: info.mime })); // join the pieces
    }

    /** handleChunk: stores one piece of the incoming file. */
    function handleChunk(chunk: ArrayBuffer) {
        if (incoming === null) return; // no file announced, so ignore
        incoming.received += chunk.byteLength;
        if (incoming.received > incoming.info.size) return fail("more data than announced");
        incoming.chunks.push(chunk);
        report("receive", incoming.info.name, incoming.received, incoming.info.size);
    }

    // Text means control information, binary means file data.
    channel.onmessage = (event: MessageEvent) => {
        if (typeof event.data === "string") {
            const msg = parseControl(event.data);
            if (msg !== null) handleControl(msg);
        } else {
            handleChunk(event.data as ArrayBuffer);
        }
    };

    /** waitForDrain: waits until the send buffer is low again. Fails if the channel closes. */
    function waitForDrain() {
        return new Promise<void>((resolve, reject) => {
            /** done: removes both listeners, then finishes the wait. */
            function done() {
                channel.removeEventListener("bufferedamountlow", done);
                channel.removeEventListener("close", done);
                if (channel.readyState === "open") resolve();
                else reject(new Error("Connection closed while sending"));
            }
            channel.addEventListener("bufferedamountlow", done);
            channel.addEventListener("close", done); // otherwise we could wait forever
        });
    }

    /** sendFile: sends one file in chunks. Resolves false if it was cancelled. */
    async function sendFile(file: File): Promise<boolean> {
        if (sending) throw new Error("A file is already being sent");
        sending = true;
        cancelled = false;
        const id = ++sendId;
        try {
            const start: ControlMessage = {
                type: "file-start",
                id,
                name: file.name,
                size: file.size,
                mime: file.type,
            };
            channel.send(JSON.stringify(start));
            report("send", file.name, 0, file.size);
            // Read one slice at a time, so the whole file is never loaded at once.
            for (let offset = 0; offset < file.size && !cancelled; offset += CHUNK_SIZE) {
                const chunk = await file.slice(offset, offset + CHUNK_SIZE).arrayBuffer();
                if (channel.bufferedAmount > HIGH_WATER) await waitForDrain();
                if (cancelled) break; // a cancel may have arrived while we waited
                channel.send(chunk);
                // Bytes still in the buffer have not left yet.
                const queued = offset + chunk.byteLength;
                report("send", file.name, Math.max(0, queued - channel.bufferedAmount), file.size);
            }
            if (cancelled) return false;
            channel.send(JSON.stringify({ type: "file-end" }));
            return true;
        } finally {
            sending = false; // also runs if the channel closes mid-send
            clear("send");
        }
    }

    /** cancelSend: stops our outgoing file and tells the receiver. */
    function cancelSend() {
        if (!sending || cancelled) return;
        cancelled = true;
        if (channel.readyState === "open") {
            channel.send(JSON.stringify({ type: "file-cancel", id: sendId, by: "sender" }));
        }
    }

    /** cancelReceive: refuses the incoming file. Pieces still on the way are ignored. */
    function cancelReceive() {
        if (incoming === null) return;
        if (channel.readyState === "open") {
            channel.send(JSON.stringify({ type: "file-cancel", id: incoming.id, by: "receiver" }));
        }
        dropIncoming();
    }

    return { sendFile, cancelSend, cancelReceive };
}