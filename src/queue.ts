import { randomUUID } from "node:crypto";
import { EventEmitter } from "node:events";
import { toStates, type JobRecord, type JobsOptions, type JobState, type JobType, type Store } from "./types.js";
import { MemoryStore } from "./memoryStore.js";
import { CronExpressionParser } from "cron-parser";

/** Throw from a processor to fail a job without further retries. */
export class UnrecoverableError extends Error {
  constructor(message?: string) { super(message); this.name = "UnrecoverableError"; }
}
/** Throw after `job.moveToDelayed()` so the worker leaves the job delayed. */
export class DelayedError extends Error {
  constructor(message?: string) { super(message); this.name = "DelayedError"; }
}

export interface RepeatOptions { pattern?: string; every?: number }
export const nextRun = (r: RepeatOptions, from: number): number =>
  r.every ? from + r.every : CronExpressionParser.parse(r.pattern!, { currentDate: new Date(from) }).next().getTime();
export const schedulerJobId = (id: string) => `repeat:${id}`;

let defaultStore: Store = new MemoryStore();
/** Select the backend for every Queue/Worker created afterwards. */
export function setDefaultStore(s: Store) {
  defaultStore = s;
}

/** Accepted for BullMQ compatibility; the connection, prefix and settings are ignored. */
export interface QueueBaseOptions {
  connection?: unknown;
  prefix?: string;
  skipVersionCheck?: boolean;
  settings?: Record<string, unknown>;
  [k: string]: unknown;
}
export interface QueueOptions extends QueueBaseOptions {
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
  progress: unknown = 0;
  async updateProgress(p: unknown) { this.progress = p; }
  async updateData(data: T) { this.rec.data = data; await this.store.update(this.queueName, this.rec); }
  async isCompleted() { return (await this.getState()) === "completed"; }
  async isFailed() { return (await this.getState()) === "failed"; }
  async isActive() { return (await this.getState()) === "active"; }
  async isWaiting() { return (await this.getState()) === "waiting"; }
  async isDelayed() { return (await this.getState()) === "delayed"; }
  async retry(_state?: "completed" | "failed", _opts?: unknown) {
    this.rec.state = "waiting"; this.rec.runAt = Date.now(); this.rec.failedReason = undefined; this.rec.finishedOn = undefined;
    await this.store.update(this.queueName, this.rec);
  }
  token = "modal-bullmq";
  async moveToDelayed(timestamp: number, _token?: string) {
    this.rec.state = "delayed"; this.rec.runAt = timestamp; this.rec.lockedUntil = undefined;
    await this.store.update(this.queueName, this.rec);
  }
}

export class Queue<T = any, R = any> extends EventEmitter {
  readonly store: Store;
  private paused = false;
  constructor(public readonly name: string, private opts: QueueOptions = {}) {
    super();
    this.store = opts.store ?? defaultStore;
  }
  private globalConcurrency?: number;
  async setGlobalConcurrency(n: number) { this.globalConcurrency = n; }
  async getGlobalConcurrency() { return this.globalConcurrency ?? null; }
  async add(name: string, data: T, opts: JobsOptions = {}): Promise<Job<T, R>> {
    const o = { ...this.opts.defaultJobOptions, ...opts };
    const now = Date.now();
    const rec: JobRecord<T> = {
      id: o.jobId ?? (o.deduplication ? `dedup:${o.deduplication.id}` : randomUUID()), name, data, opts: o, timestamp: now,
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
  async getJobs(types: JobType[] | JobType, start = 0, end = -1, asc = true) {
    const arr = (await this.store.list(this.name, toStates(types))).sort((a, b) => (asc ? a.timestamp - b.timestamp : b.timestamp - a.timestamp));
    return arr.slice(start, end < 0 ? undefined : end + 1).map((r) => new Job<T, R>(this.store, this.name, r as JobRecord<T>));
  }
  async getJobState(id: string): Promise<JobState | "unknown"> {
    return (await this.store.get(this.name, id))?.state ?? "unknown";
  }
  /** Remove jobs in `type` that finished more than `grace` ms ago; returns their ids. */
  async clean(grace: number, limit: number, type: JobType = "completed"): Promise<string[]> {
    const cutoff = Date.now() - grace;
    const old = (await this.store.list(this.name, toStates(type))).filter((j) => (j.finishedOn ?? j.timestamp) <= cutoff).slice(0, limit || undefined);
    for (const j of old) await this.store.remove(this.name, j.id);
    return old.map((j) => j.id);
  }
  async disconnect() {}
  getFailed(start = 0, end = -1) { return this.getJobs("failed", start, end); }
  async getJobCounts(...states: JobType[]) {
    const all: JobType[] = states.length ? states : ["waiting", "delayed", "active", "completed", "failed"];
    const out: Record<string, number> = {};
    for (const s of all) out[s] = (await this.store.list(this.name, toStates(s))).length;
    return out;
  }
  /** Job ids by state, oldest first (ascending) or newest first. */
  async getRanges(types: JobType[], start = 0, end = 1, asc = false): Promise<string[]> {
    const jobs = await this.getJobs(types, start, end, asc);
    return jobs.map((j) => j.id);
  }
  toKey(id: string) { return id; }
  /** Minimal stand-in for BullMQ's Redis client: only `hmget(jobKey, ...fields)` on job hashes. */
  get client(): Promise<{ hmget(key: string, ...fields: string[]): Promise<(string | null)[]>; hget(key: string, field: string): Promise<string | null> }> {
    const hmget = async (key: string, ...fields: string[]) => {
      const r = await this.store.get(this.name, key);
      return fields.map((f) => { const v = r ? (r as any)[f] : undefined; return v === undefined || v === null ? null : String(v); });
    };
    return Promise.resolve({ hmget, hget: async (key: string, field: string) => (await hmget(key, field))[0] });
  }
  /** Create or replace a recurring job; one delayed job per scheduler is kept queued. */
  async upsertJobScheduler(id: string, repeat: RepeatOptions, tpl: { name?: string; data?: T; opts?: JobsOptions } = {}) {
    await this.removeJobScheduler(id);
    const now = Date.now();
    const opts: JobsOptions = { ...tpl.opts, jobId: schedulerJobId(id), repeat: { ...repeat, schedulerId: id } };
    const rec: JobRecord<T> = {
      id: schedulerJobId(id), name: tpl.name ?? id, data: (tpl.data ?? {}) as T, opts, timestamp: now,
      runAt: nextRun(repeat, now), state: "delayed", attemptsMade: 0,
    };
    return new Job<T, R>(this.store, this.name, (await this.store.add(this.name, rec)) as JobRecord<T>);
  }
  async getJobSchedulers() {
    return (await this.store.list(this.name, ["delayed", "waiting", "active"]))
      .filter((j) => j.opts.repeat)
      .map((j) => ({ key: j.opts.repeat!.schedulerId, name: j.name, pattern: j.opts.repeat!.pattern ?? null, every: j.opts.repeat!.every ?? null, next: j.runAt }));
  }
  async removeJobScheduler(id: string) {
    const all = await this.store.list(this.name, ["delayed", "waiting"]);
    let n = 0;
    for (const j of all) if (j.opts.repeat?.schedulerId === id && (await this.store.remove(this.name, j.id))) n++;
    return n > 0 ? 1 : 0;
  }
  /** Legacy BullMQ API: only schedulers created here exist, so there are no legacy entries. */
  async getRepeatableJobs() { return (await this.getJobSchedulers()).map((s) => ({ ...s, id: null })); }
  async removeRepeatableByKey(key: string) { return this.removeJobScheduler(key).then((n) => n === 1); }
  async remove(id: string) { return (await this.store.remove(this.name, id)) ? 1 : 0; }
  async drain() { await this.store.clear(this.name, ["waiting", "delayed"]); }
  async obliterate(_o?: { force?: boolean }) { await this.store.clear(this.name); }
  async pause() { this.paused = true; }
  async resume() { this.paused = false; }
  get isPaused() { return this.paused; }
  async close() {}
}
