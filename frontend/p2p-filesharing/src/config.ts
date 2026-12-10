/**
 * config.ts - the ONLY file that reads environment variables.
 *
 * Why one file: the rest of the app imports API_URL and WS_URL from here, so no URL is
 * hard-coded anywhere else and switching from local to deployed is one .env change.
 *
 * Vite rules to remember:
 *  - Only variables starting with VITE_ reach the browser code.
 *  - Values are baked into the JavaScript at build time and anyone can read them in the
 *    browser. NEVER put a secret here (e.g. the Sarvam key stays in the backend, S2 A).
 *  - After editing .env, restart `npm run dev`; it is read only at startup.
 */

// Used only while developing, matching the backend started with --port 8000.
const DEV_API_URL = "http://localhost:8000";
const DEV_WS_URL = "ws://localhost:8000/ws";

type EnvName = "VITE_API_URL" | "VITE_WS_URL";

function read(name: EnvName, devDefault: string): string {
    const value: unknown = import.meta.env[name];

    if (typeof value === "string" && value.trim() !== "") {
        // Drop trailing slashes so we can safely write `${API_URL}/rooms` later.
        return value.trim().replace(/\/+$/, "");
    }

    // Missing value: a fallback is fine on a developer's machine ...
    if (import.meta.env.DEV) {
        return devDefault;
    }

    // ... but a production build must fail loudly instead of silently talking to localhost.
    throw new Error(`Missing ${name}. Set it in the build environment before building.`);
}

/** Base URL for HTTP calls such as POST /rooms. Example: https://api.example.com */
export const API_URL = read("VITE_API_URL", DEV_API_URL);

/** WebSocket signaling URL. Use wss:// when deployed so peer tokens are encrypted (N7 A). */
export const WS_URL = read("VITE_WS_URL", DEV_WS_URL);