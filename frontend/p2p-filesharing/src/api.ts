/**
 * api.ts - the HTTP calls to the backend. Right now only one: create a room.
 * (Everything after that, joining and signaling, goes over the WebSocket instead.)
 */
import { API_URL } from "./config";
import { isValidRoomId } from "./roomLink";

// A request that never answers would leave the button stuck forever, so we give up after this.
const REQUEST_TIMEOUT_MS = 8000;

/** One error type for every failure here, so the UI shows `error.message` and nothing else. */
export class ApiError extends Error {
    status: number | undefined;

    constructor(message: string, status?: number) {
        super(message);
        this.name = "ApiError";
        this.status = status;
    }
}

/** Ask the server for a new empty room. Returns its room_id (the secret in the share link). */
export async function createRoom(): Promise<string> {
    // AbortController = a cancel button for fetch. The timer presses it after the timeout.
    const controller = new AbortController();
    const timer = window.setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);

    try {
        const response = await fetch(`${API_URL}/rooms`, {
            method: "POST",
            signal: controller.signal,
        });
        if (!response.ok) {
            throw new ApiError(`Server answered ${response.status}`, response.status);
        }

        // Do not trust the reply blindly: it must be JSON holding a well-formed room_id.
        const data: unknown = await response.json().catch(() => null);
        const roomId = typeof data === "object" && data !== null && "room_id" in data ? data.room_id : null;
        if (typeof roomId !== "string" || !isValidRoomId(roomId)) {
            throw new ApiError("Server sent an invalid room_id");
        }
        return roomId;
    } catch (error) {
        if (error instanceof ApiError) throw error;
        if (error instanceof DOMException && error.name === "AbortError") {
            throw new ApiError("Server did not answer in time");
        }
        // fetch itself throws a TypeError when the server is down or the network is cut.
        throw new ApiError("Cannot reach the server. Is it running?");
    } finally {
        // Always stop the timer, success or failure.
        window.clearTimeout(timer);
    }
}