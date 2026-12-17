import { randomUUID } from "node:crypto";
import type { JobRecord, JobsOptions, JobState, Store } from "./types.js";
import { MemoryStore } from "./memoryStore.js";

let defaultStore: Store = new MemoryStore();
/** Select the backend for every Queue/Worker created afterwards. */
export function setDefaultStore(s: Store) {
  defaultStore = s;
}

export interface QueueOptions {
  connection?: unknown; // accepted for BullMQ compatibility, ignored
  defaultJobOptions?: JobsOptions;
  store?: Store;
}

export class Job<T = any, R = any> {
  constructor(private store: Store, private queueName: string, public rec: JobRecord<T>) {}
  get id() { return this.rec.id; }
  get name() { return this.rec.name; }
  get data() { return this.rec.data; }
  get opts() { return this.rec.opts; }
  get timestamp() { return this.rec.timestamp; }
  get attemptsMade() { return this.rec.attemptsMade; }
  get attemptsStarted() { return this.rec.attemptsMade + (this.rec.state === "active" ? 1 : 0); }
  get stalledCounter() { return 0; }
  get failedReason() { return this.rec.failedReason; }
  get returnvalue() { return this.rec.returnvalue as R; }
  get processedOn() { return this.rec.processedOn; }
  get finishedOn() { return this.rec.finishedOn; }
  async getState(): Promise<JobState> {
    return (await this.store.get(this.queueName, this.id))?.state ?? ("completed" as JobState);
  }
  async remove() { await this.store.remove(this.queueName, this.id); }
}

export class Queue<T = any, R = any> {
  readonly store: Store;
  private paused = false;
  constructor(public readonly name: string, private opts: QueueOptions = {}) {
    this.store = opts.store ?? defaultStore;
  }
  async add(name: string, data: T, opts: JobsOptions = {}): Promise<Job<T, R>> {
    const o = { ...this.opts.defaultJobOptions, ...opts };
    const now = Date.now();
    const rec: JobRecord<T> = {
      id: o.jobId ?? randomUUID(), name, data, opts: o, timestamp: now,
      runAt: now + (o.delay ?? 0), state: o.delay ? "delayed" : "waiting", attemptsMade: 0,
    };
    return new Job(this.store, this.name, (await this.store.add(this.name, rec)) as JobRecord<T>);
  }
  async addBulk(jobs: { name: string; data: T; opts?: JobsOptions }[]) {
    return Promise.all(jobs.map((j) => this.add(j.name, j.data, j.opts)));
  }
  async getJob(id: string) {
    const r = await this.store.get(this.name, id);
    return r ? new Job<T, R>(this.store, this.name, r as JobRecord<T>) : undefined;
  }
  async getJobs(types: JobState[] | JobState, start = 0, end = -1) {
    const arr = (await this.store.list(this.name, Array.isArray(types) ? types : [types])).sort((a, b) => a.timestamp - b.timestamp);
    return arr.slice(start, end < 0 ? undefined : end + 1).map((r) => new Job<T, R>(this.store, this.name, r as JobRecord<T>));
  }
  getFailed(start = 0, end = -1) { return this.getJobs("failed", start, end); }
  async getJobCounts(...states: JobState[]) {
    const all: JobState[] = states.length ? states : ["waiting", "delayed", "active", "completed", "failed"];
    const out: Record<string, number> = {};
    for (const s of all) out[s] = (await this.store.list(this.name, [s])).length;
    return out;
  }
  async remove(id: string) { return (await this.store.remove(this.name, id)) ? 1 : 0; }
  async drain() { await this.store.clear(this.name, ["waiting", "delayed"]); }
  async obliterate(_o?: { force?: boolean }) { await this.store.clear(this.name); }
  async pause() { this.paused = true; }
  async resume() { this.paused = false; }
  get isPaused() { return this.paused; }
  async close() {}
}
