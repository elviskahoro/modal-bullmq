import { EventEmitter } from "node:events";
import { DelayedError, Job, UnrecoverableError, nextRun, type QueueOptions } from "./queue.js";
import { MemoryStore } from "./memoryStore.js";
import type { JobRecord, Store } from "./types.js";
import * as q from "./queue.js";

export type Processor<T = any, R = any> = (job: Job<T, R>, token?: string) => Promise<R>;

export interface WorkerOptions extends QueueOptions {
  concurrency?: number;
  lockDuration?: number;
  pollMs?: number;
  limiter?: { max: number; duration: number };
}

export class Worker<T = any, R = any> extends EventEmitter {
  private running = true;
  private active = 0;
  private store: Store;
  private loop: Promise<void>;
  private rateWindow: number[] = [];
  constructor(public readonly name: string, private processor: Processor<T, R>, private opts: WorkerOptions = {}) {
    super();
    this.store = opts.store ?? new q.Queue(name).store;
    this.loop = this.run();
  }
  private backoffMs(rec: JobRecord) {
    const b = rec.opts.backoff;
    if (!b) return 0;
    if (typeof b === "number") return b;
    return b.type === "exponential" ? b.delay * 2 ** (rec.attemptsMade - 1) : b.delay;
  }
  private async handle(rec: JobRecord<T>) {
    const job = new Job<T, R>(this.store, this.name, rec);
    const rep = rec.opts.repeat;
    if (rep) {
      // Queue the next occurrence first so a failing run never stops the schedule.
      const now = Date.now();
      const id = `repeat:${rep.schedulerId}:${now}`;
      await this.store.add(this.name, { ...structuredClone(rec), id, state: "delayed", runAt: nextRun(rep, now), attemptsMade: 0, timestamp: now, lockedUntil: undefined });
    }
    try {
      const ret = await this.processor(job, job.token);
      rec.returnvalue = ret; rec.state = "completed"; rec.finishedOn = Date.now(); rec.attemptsMade += 1;
      this.emit("completed", job, ret);
      const keep = rec.opts.removeOnComplete;
      if (keep === true || keep === 0) await this.store.remove(this.name, rec.id);
      else await this.store.update(this.name, rec);
    } catch (err) {
      if (err instanceof DelayedError) {
        this.emit("delayed", job);
        return;
      }
      rec.attemptsMade += 1;
      rec.failedReason = err instanceof Error ? err.message : String(err);
      if (!(err instanceof UnrecoverableError) && rec.attemptsMade < (rec.opts.attempts ?? 1)) {
        rec.state = "delayed"; rec.runAt = Date.now() + this.backoffMs(rec);
        await this.store.update(this.name, rec);
      } else {
        rec.state = "failed"; rec.finishedOn = Date.now();
        const keep = rec.opts.removeOnFail;
        if (keep === true || keep === 0) await this.store.remove(this.name, rec.id);
        else await this.store.update(this.name, rec);
      }
      this.emit("failed", job, err);
    } finally {
      this.active--;
    }
  }
  private allowed(now: number) {
    const l = this.opts.limiter;
    if (!l) return true;
    this.rateWindow = this.rateWindow.filter((t) => now - t < l.duration);
    return this.rateWindow.length < l.max;
  }
  private async run() {
    const conc = this.opts.concurrency ?? 1, poll = this.opts.pollMs ?? 50, lock = this.opts.lockDuration ?? 30_000;
    while (this.running) {
      const now = Date.now();
      await this.store.recoverStalled(this.name, now);
      if (this.active < conc && this.allowed(now)) {
        const rec = await this.store.claim(this.name, now, lock);
        if (rec) {
          this.active++; this.rateWindow.push(now);
          void this.handle(rec as JobRecord<T>);
          continue;
        }
      }
      await new Promise((r) => setTimeout(r, poll));
    }
  }
  async close() {
    this.running = false;
    await this.loop;
    while (this.active > 0) await new Promise((r) => setTimeout(r, 10));
  }
  async pause() {}
  async resume() {}
  isRunning() { return this.running; }
}
