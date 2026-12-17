import type { JobRecord, JobState, Store } from "./types.js";

/** Calls one coordinator operation. The default implementation uses the Modal SDK. */
export type Rpc = (op: string, args: unknown[]) => Promise<unknown>;

/** Real Modal transport: calls the deployed `Store.rpc` Cls method. Needs MODAL_TOKEN_ID/SECRET. */
export async function modalRpc(app = "modal-bullmq", cls = "Store"): Promise<Rpc> {
  const { ModalClient } = await import("modal");
  // Inside a Modal container MODAL_SERVER_URL points at the container socket; use the public API with the explicit token.
  if (process.env.MODAL_TOKEN_ID && process.env.MODAL_TOKEN_SECRET) process.env.MODAL_SERVER_URL = process.env.MODAL_BULLMQ_ENDPOINT ?? "https://api.modal.com:443";
  const modal = new ModalClient(process.env.MODAL_TOKEN_ID && process.env.MODAL_TOKEN_SECRET ? { tokenId: process.env.MODAL_TOKEN_ID, tokenSecret: process.env.MODAL_TOKEN_SECRET, endpoint: process.env.MODAL_BULLMQ_ENDPOINT ?? "https://api.modal.com:443" } : undefined);
  const c = await modal.cls.fromName(app, cls);
  const inst = await c.instance();
  const fn = (inst as unknown as { method(n: string): { remote(a: unknown[]): Promise<unknown> } }).method("rpc");
  return (op, args) => fn.remote([op, args]);
}

export class ModalStore implements Store {
  private rpcP: Promise<Rpc>;
  constructor(rpc?: Rpc | Promise<Rpc>) {
    this.rpcP = Promise.resolve(rpc ?? modalRpc());
  }
  private async call<T>(op: string, ...args: unknown[]): Promise<T> {
    return (await (await this.rpcP)(op, args)) as T;
  }
  add(q: string, j: JobRecord) { return this.call<JobRecord>("add", q, j); }
  claim(q: string, now: number, lockMs: number) { return this.call<JobRecord | null>("claim", q, now, lockMs); }
  update(q: string, j: JobRecord) { return this.call<void>("update", q, j); }
  get(q: string, id: string) { return this.call<JobRecord | null>("get", q, id); }
  remove(q: string, id: string) { return this.call<boolean>("remove", q, id); }
  list(q: string, s: JobState[]) { return this.call<JobRecord[]>("list", q, s); }
  recoverStalled(q: string, now: number) { return this.call<number>("recoverStalled", q, now); }
  clear(q: string, s?: JobState[]) { return this.call<void>("clear", q, s ?? null); }
}
