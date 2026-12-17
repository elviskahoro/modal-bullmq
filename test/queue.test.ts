import { describe, expect, it } from "vitest";
import { MemoryStore, Queue, Worker } from "../src/index.js";

const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
const mk = () => ({ store: new MemoryStore() });

describe("modal-bullmq", () => {
  it("processes jobs in priority order", async () => {
    const o = mk(); const q = new Queue("a", o); const seen: string[] = [];
    await q.add("j", "low", { priority: 5 }); await q.add("j", "high", { priority: 1 });
    const w = new Worker("a", async (j) => { seen.push(j.data); }, { ...o, pollMs: 5 });
    await wait(80); await w.close();
    expect(seen).toEqual(["high", "low"]);
  });
  it("dedupes by jobId and honours delay", async () => {
    const o = mk(); const q = new Queue("b", o); let n = 0;
    await q.add("j", 1, { jobId: "x", delay: 60 }); await q.add("j", 2, { jobId: "x" });
    const w = new Worker("b", async () => { n++; }, { ...o, pollMs: 5 });
    await wait(30); expect(n).toBe(0); await wait(100); await w.close();
    expect(n).toBe(1);
  });
  it("retries with backoff then lands in failed", async () => {
    const o = mk(); const q = new Queue("c", o); let tries = 0;
    await q.add("j", {}, { attempts: 3, backoff: { type: "fixed", delay: 10 } });
    const w = new Worker("c", async () => { tries++; throw new Error("boom"); }, { ...o, pollMs: 5 });
    await wait(200); await w.close();
    expect(tries).toBe(3);
    const failed = await q.getFailed();
    expect(failed).toHaveLength(1); expect(failed[0].failedReason).toBe("boom");
  });
  it("respects concurrency and removeOnComplete", async () => {
    const o = mk(); const q = new Queue("d", o); let cur = 0, max = 0;
    for (let i = 0; i < 6; i++) await q.add("j", i, { removeOnComplete: true });
    const w = new Worker("d", async () => { cur++; max = Math.max(max, cur); await wait(20); cur--; }, { ...o, concurrency: 2, pollMs: 5 });
    await wait(200); await w.close();
    expect(max).toBe(2); expect(await q.getJobCounts()).toMatchObject({ completed: 0, waiting: 0 });
  });
});
