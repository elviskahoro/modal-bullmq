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

import { DelayedError, UnrecoverableError } from "../src/index.js";
describe("scheduling and special errors", () => {
  it("runs a recurring job and keeps the next one queued", async () => {
    const o = mk(); const q = new Queue("s", o); let n = 0;
    await q.upsertJobScheduler("tick", { every: 30 }, { name: "tick", data: {} });
    await q.upsertJobScheduler("tick", { every: 30 }, { name: "tick", data: {} }); // upsert is idempotent
    expect(await q.getJobSchedulers()).toHaveLength(1);
    const w = new Worker("s", async () => { n++; }, { ...o, pollMs: 5 });
    await wait(200); await w.close();
    expect(n).toBeGreaterThanOrEqual(3);
    expect(await q.getJobSchedulers()).toHaveLength(1);
    await q.removeJobScheduler("tick"); expect(await q.getJobSchedulers()).toHaveLength(0);
  });
  it("accepts cron patterns", async () => {
    const q = new Queue("cron", mk());
    await q.upsertJobScheduler("c", { pattern: "*/5 * * * *" });
    expect((await q.getJobSchedulers())[0].pattern).toBe("*/5 * * * *");
  });
  it("UnrecoverableError skips retries; DelayedError keeps the job delayed", async () => {
    const o = mk(); const q = new Queue("e", o); let tries = 0, d = 0;
    await q.add("u", {}, { attempts: 5 }); await q.add("d", {});
    const w = new Worker("e", async (job) => {
      if (job.name === "u") { tries++; throw new UnrecoverableError("no"); }
      d++; await job.moveToDelayed(Date.now() + 10_000, job.token); throw new DelayedError();
    }, { ...o, pollMs: 5 });
    await wait(100); await w.close();
    expect(tries).toBe(1); expect(d).toBe(1);
    expect((await q.getJobCounts()).delayed).toBe(1); expect((await q.getJobCounts()).failed).toBe(1);
  });
});
