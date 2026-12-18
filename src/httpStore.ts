import { ModalStore, type Rpc } from "./modalStore.js";

/** Rpc over HTTP to a coordinator_server.py. Used for local runs and CI, where there is no Modal. */
export function httpRpc(url: string, token?: string): Rpc {
  return async (op, args) => {
    const res = await fetch(`${url.replace(/\/$/, "")}/rpc`, {
      method: "POST",
      headers: { "content-type": "application/json", ...(token ? { authorization: `Bearer ${token}` } : {}) },
      body: JSON.stringify({ op, args }),
    });
    if (!res.ok) throw new Error(`coordinator ${op} failed: HTTP ${res.status}`);
    return ((await res.json()) as { result: unknown }).result;
  };
}

export class HttpStore extends ModalStore {
  constructor(url: string, token?: string) {
    super(httpRpc(url, token));
  }
}
