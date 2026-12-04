// ADR 0007 §6.3: token arrives in the URL fragment (never sent to servers, logs or Referer), is kept in
// localStorage (origin-isolated, unlike loopback cookies) and sent as a bearer.

export const KEY = "metalake.token";

export class Unauthorized extends Error {
  constructor() {
    super("this page lacks the token of the running `metalake ui`");
    this.name = "Unauthorized";
  }
}

export interface Place {
  location: Pick<Location, "hash" | "pathname" | "search">;
  history: Pick<History, "replaceState" | "state">;
  storage: Pick<Storage, "getItem" | "setItem"> | null;
}

export function place(): Place {
  let storage: Storage | null = null;
  try {
    storage = window.localStorage;
  } catch {
    // storage refused: token lives in the page only
  }
  return { location: window.location, history: window.history, storage };
}

export function adopt(at: Place = place()): string | null {
  const given = new URLSearchParams(at.location.hash.replace(/^#/, "")).get("token");
  if (given) {
    try {
      at.storage?.setItem(KEY, given);
    } catch {
      // storage refused: kept in the page only
    }
    at.history.replaceState(at.history.state, "", at.location.pathname + at.location.search);
    remembered = given;
    return given;
  }
  try {
    remembered = at.storage?.getItem(KEY) ?? remembered;
  } catch {
    // storage refused: nothing kept
  }
  return remembered;
}

let remembered: string | null = null;

export function token(): string | null {
  return remembered;
}

export async function api(path: string, init: RequestInit = {}, call: typeof fetch = fetch): Promise<Response> {
  const headers = new Headers(init.headers);
  if (remembered) {
    headers.set("Authorization", `Bearer ${remembered}`);
  }
  const response = await call(`/api${path}`, { ...init, headers });
  if (response.status === 401) {
    throw new Unauthorized();
  }
  return response;
}

export function forget(): void {
  remembered = null;
}
