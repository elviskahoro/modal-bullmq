import { expect, it } from "vitest";
import { MemoryStore, ModalStore, Queue, Worker } from "../src/index.js";

// Fake Modal transport: routes ModalStore calls to a MemoryStore, serialised
// through JSON like the real wire.
const mem = new MemoryStore();
const rpc = async (op: string, args: unknown[]) =>
  JSON.parse(JSON.stringify(((await (mem as any)[op](...JSON.parse(JSON.stringify(args)))) ?? null)));

it("runs a queue end to end through ModalStore", async () => {
  const store = new ModalStore(rpc);
  const q = new Queue("m", { store }); let got = 0;
  await q.add("j", 1, { jobId: "a" }); await q.add("j", 2, { jobId: "a" });
  const w = new Worker("m", async () => { got++; }, { store, pollMs: 10 });
  await new Promise((r) => setTimeout(r, 120)); await w.close();
  expect(got).toBe(1);
});
