/**
 * roomLink.ts - two small jobs, both about "which room am I in?":
 *
 *  1. The room ID lives in the URL fragment: https://app/#<room_id>   (F3 A)
 *     The fragment (everything after #) is never sent to any server in the HTTP request,
 *     so it stays out of host access logs and Referer headers. The room ID is the only
 *     access control (N1 C), so keeping it out of logs matters.
 *
 *  2. The peer token lives in sessionStorage, in the message body only, never in the URL
 *     (N7 A). It proves "I am the same peer" when rejoining a room after a dropped connection.
 *
 * Why sessionStorage and not localStorage: sessionStorage is private to ONE tab. Two tabs
 * on the same machine are two different peers, so they must not share a token. With
 * localStorage both tabs would present the same token and fight over one slot.
 */

// Same rule as ROOM_ID_PATTERN + RoomId length in backend/app/schemas.py.
const ROOM_ID_PATTERN = /^[A-Za-z0-9_-]{16,64}$/;

// Token is stored per room, so a tab that visits another room never sends the wrong token.
const TOKEN_KEY_PREFIX = "p2p:peer_token:";

// ---- room ID in the URL ----------------------------------------------------------------

export function isValidRoomId(value: string): boolean {
    return ROOM_ID_PATTERN.test(value);
}

/** Read the room ID from the URL fragment. Returns null if there is none or it is malformed. */
export function getRoomIdFromUrl(): string | null {
    const fragment = window.location.hash.slice(1); // drop the leading "#"
    return isValidRoomId(fragment) ? fragment : null;
}

/** Put the room ID into the address bar. replaceState = no extra Back-button entry. */
export function setRoomIdInUrl(roomId: string): void {
    window.history.replaceState(null, "", `#${roomId}`);
}

/** The full link to give to the other person. */
export function buildRoomLink(roomId: string): string {
    const { origin, pathname } = window.location;
    return `${origin}${pathname}#${roomId}`;
}

// ---- peer token in sessionStorage ------------------------------------------------------
// Every storage call is wrapped in try/catch: browsers can throw when storage is blocked
// (strict privacy mode, disabled cookies). The app must still work, only without rejoin.

export function saveToken(roomId: string, token: string): void {
    try {
        window.sessionStorage.setItem(TOKEN_KEY_PREFIX + roomId, token);
    } catch {
        // Storage unavailable: rejoin after a drop will not work, everything else does.
    }
}

export function loadToken(roomId: string): string | null {
    try {
        return window.sessionStorage.getItem(TOKEN_KEY_PREFIX + roomId);
    } catch {
        return null;
    }
}

export function clearToken(roomId: string): void {
    try {
        window.sessionStorage.removeItem(TOKEN_KEY_PREFIX + roomId);
    } catch {
        // Nothing to clear if storage is unavailable.
    }
}