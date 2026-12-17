import { afterAll, expect, it } from "vitest";
import { HttpStore, Queue, Worker, startServer } from "../src/index.js";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
const snap = join(mkdtempSync(join(tmpdir(), "mb-")), "s.json");
const srv = startServer(18080, { token: "t", snapshotPath: snap, snapshotMs: 20 });
afterAll(() => srv.stop());

it("runs jobs through the HTTP coordinator and rejects bad tokens", async () => {
  const store = new HttpStore("http://127.0.0.1:18080", "t");
  const q = new Queue("h", { store }); let got = 0;
  await q.add("j", 1, { jobId: "a" }); await q.add("j", 2, { jobId: "a" });
  const w = new Worker("h", async () => { got++; }, { store, pollMs: 10 });
  await wait(150); await w.close();
  expect(got).toBe(1);
  await expect(new HttpStore("http://127.0.0.1:18080", "bad").get("h", "a")).rejects.toThrow();
});

it("restores state from the snapshot", async () => {
  const q = new Queue("persist", { store: new HttpStore("http://127.0.0.1:18080", "t") });
  await q.add("j", 1, { jobId: "p" }); await wait(80);
  const { MemoryStore } = await import("../src/index.js");
  const fresh = new MemoryStore();
  fresh.restore(JSON.parse(await (await import("node:fs/promises")).readFile(snap, "utf8")));
  expect(await fresh.get("persist", "p")).toMatchObject({ id: "p" });
});
