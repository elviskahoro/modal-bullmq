import type { JobRecord, JobState, Store } from "./types.js";

/** Talks to the coordinator (`server.ts`) over HTTP. */
export class HttpStore implements Store {
  constructor(private url: string, private token?: string) {}
  private async rpc<T>(op: string, ...args: unknown[]): Promise<T> {
    const res = await fetch(this.url, {
      method: "POST",
      headers: { "content-type": "application/json", ...(this.token ? { authorization: `Bearer ${this.token}` } : {}) },
      body: JSON.stringify({ op, args }),
    });
    const body = (await res.json()) as { result?: T; error?: string };
    if (!res.ok) throw new Error(body.error ?? `coordinator HTTP ${res.status}`);
    return body.result as T;
  }
  add(q: string, j: JobRecord) { return this.rpc<JobRecord>("add", q, j); }
  claim(q: string, now: number, lockMs: number) { return this.rpc<JobRecord | null>("claim", q, now, lockMs); }
  update(q: string, j: JobRecord) { return this.rpc<void>("update", q, j); }
  get(q: string, id: string) { return this.rpc<JobRecord | null>("get", q, id); }
  remove(q: string, id: string) { return this.rpc<boolean>("remove", q, id); }
  list(q: string, s: JobState[]) { return this.rpc<JobRecord[]>("list", q, s); }
  recoverStalled(q: string, now: number) { return this.rpc<number>("recoverStalled", q, now); }
  clear(q: string, s?: JobState[]) { return this.rpc<void>("clear", q, s ?? null); }
}
