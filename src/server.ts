import { createServer } from "node:http";
import { existsSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { MemoryStore } from "./memoryStore.js";

const OPS = ["add", "claim", "update", "get", "remove", "list", "recoverStalled", "clear"] as const;

export interface ServerOptions {
  token?: string;
  /** JSON snapshot file (put it on a Modal Volume). */
  snapshotPath?: string;
  snapshotMs?: number;
}

export function startServer(port: number, opts: ServerOptions = {}) {
  const store = new MemoryStore();
  if (opts.snapshotPath && existsSync(opts.snapshotPath)) store.restore(JSON.parse(readFileSync(opts.snapshotPath, "utf8")));
  const save = () => {
    if (!opts.snapshotPath) return;
    writeFileSync(opts.snapshotPath + ".tmp", JSON.stringify(store.snapshot()));
    renameSync(opts.snapshotPath + ".tmp", opts.snapshotPath);
  };
  const timer = opts.snapshotPath ? setInterval(save, opts.snapshotMs ?? 2000) : undefined;
  // Node runs one request handler at a time per tick and each op is synchronous
  // inside MemoryStore, so every op is atomic.
  const server = createServer((req, res) => {
    if (req.method === "GET" && req.url === "/health") { res.end("ok"); return; }
    if (opts.token && req.headers.authorization !== `Bearer ${opts.token}`) { res.statusCode = 401; res.end(); return; }
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", async () => {
      try {
        const { op, args } = JSON.parse(body) as { op: (typeof OPS)[number]; args: unknown[] };
        if (!OPS.includes(op)) throw new Error(`unknown op ${op}`);
        const out = await (store[op] as (...a: unknown[]) => Promise<unknown>)(...args);
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify({ result: out ?? null }));
      } catch (e) {
        res.statusCode = 400;
        res.end(JSON.stringify({ error: String(e) }));
      }
    });
  });
  server.listen(port);
  const stop = () => { if (timer) clearInterval(timer); save(); server.close(); };
  process.once("SIGTERM", () => { stop(); process.exit(0); });
  return { server, store, stop };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  startServer(Number(process.env.PORT ?? 8080), {
    token: process.env.MODAL_BULLMQ_TOKEN,
    snapshotPath: process.env.SNAPSHOT_PATH,
  });
}
