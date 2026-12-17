"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.Queue = exports.Job = exports.schedulerJobId = exports.nextRun = exports.DelayedError = exports.UnrecoverableError = void 0;
exports.setDefaultStore = setDefaultStore;
const node_crypto_1 = require("node:crypto");
const node_events_1 = require("node:events");
const types_js_1 = require("./types.js");
const memoryStore_js_1 = require("./memoryStore.js");
const cron_parser_1 = require("cron-parser");
/** Throw from a processor to fail a job without further retries. */
class UnrecoverableError extends Error {
    constructor(message) { super(message); this.name = "UnrecoverableError"; }
}
exports.UnrecoverableError = UnrecoverableError;
/** Throw after `job.moveToDelayed()` so the worker leaves the job delayed. */
class DelayedError extends Error {
    constructor(message) { super(message); this.name = "DelayedError"; }
}
exports.DelayedError = DelayedError;
const nextRun = (r, from) => r.every ? from + r.every : cron_parser_1.CronExpressionParser.parse(r.pattern, { currentDate: new Date(from) }).next().getTime();
exports.nextRun = nextRun;
const schedulerJobId = (id) => `repeat:${id}`;
exports.schedulerJobId = schedulerJobId;
let defaultStore = new memoryStore_js_1.MemoryStore();
/** Select the backend for every Queue/Worker created afterwards. */
function setDefaultStore(s) {
    defaultStore = s;
}
class Job {
    store;
    queueName;
    rec;
    constructor(store, queueName, rec) {
        this.store = store;
        this.queueName = queueName;
        this.rec = rec;
    }
    get id() { return this.rec.id; }
    get name() { return this.rec.name; }
    get data() { return this.rec.data; }
    get opts() { return this.rec.opts; }
    get timestamp() { return this.rec.timestamp; }
    get attemptsMade() { return this.rec.attemptsMade; }
    get attemptsStarted() { return this.rec.attemptsMade + (this.rec.state === "active" ? 1 : 0); }
    get stalledCounter() { return 0; }
    get failedReason() { return this.rec.failedReason; }
    get returnvalue() { return this.rec.returnvalue; }
    get processedOn() { return this.rec.processedOn; }
    get finishedOn() { return this.rec.finishedOn; }
    async getState() {
        return (await this.store.get(this.queueName, this.id))?.state ?? "completed";
    }
    async remove() { await this.store.remove(this.queueName, this.id); }
    progress = 0;
    async updateProgress(p) { this.progress = p; }
    async updateData(data) { this.rec.data = data; await this.store.update(this.queueName, this.rec); }
    async isCompleted() { return (await this.getState()) === "completed"; }
    async isFailed() { return (await this.getState()) === "failed"; }
    async isActive() { return (await this.getState()) === "active"; }
    async isWaiting() { return (await this.getState()) === "waiting"; }
    async isDelayed() { return (await this.getState()) === "delayed"; }
    async retry(_state, _opts) {
        this.rec.state = "waiting";
        this.rec.runAt = Date.now();
        this.rec.failedReason = undefined;
        this.rec.finishedOn = undefined;
        await this.store.update(this.queueName, this.rec);
    }
    token = "modal-bullmq";
    async moveToDelayed(timestamp, _token) {
        this.rec.state = "delayed";
        this.rec.runAt = timestamp;
        this.rec.lockedUntil = undefined;
        await this.store.update(this.queueName, this.rec);
    }
}
exports.Job = Job;
class Queue extends node_events_1.EventEmitter {
    name;
    opts;
    store;
    paused = false;
    constructor(name, opts = {}) {
        super();
        this.name = name;
        this.opts = opts;
        this.store = opts.store ?? defaultStore;
    }
    globalConcurrency;
    async setGlobalConcurrency(n) { this.globalConcurrency = n; }
    async getGlobalConcurrency() { return this.globalConcurrency ?? null; }
    async add(name, data, opts = {}) {
        const o = { ...this.opts.defaultJobOptions, ...opts };
        const now = Date.now();
        const rec = {
            id: o.jobId ?? (o.deduplication ? `dedup:${o.deduplication.id}` : (0, node_crypto_1.randomUUID)()), name, data, opts: o, timestamp: now,
            runAt: now + (o.delay ?? 0), state: o.delay ? "delayed" : "waiting", attemptsMade: 0,
        };
        return new Job(this.store, this.name, (await this.store.add(this.name, rec)));
    }
    async addBulk(jobs) {
        return Promise.all(jobs.map((j) => this.add(j.name, j.data, j.opts)));
    }
    async getJob(id) {
        const r = await this.store.get(this.name, id);
        return r ? new Job(this.store, this.name, r) : undefined;
    }
    async getJobs(types, start = 0, end = -1, asc = true) {
        const arr = (await this.store.list(this.name, (0, types_js_1.toStates)(types))).sort((a, b) => (asc ? a.timestamp - b.timestamp : b.timestamp - a.timestamp));
        return arr.slice(start, end < 0 ? undefined : end + 1).map((r) => new Job(this.store, this.name, r));
    }
    async getJobState(id) {
        return (await this.store.get(this.name, id))?.state ?? "unknown";
    }
    /** Remove jobs in `type` that finished more than `grace` ms ago; returns their ids. */
    async clean(grace, limit, type = "completed") {
        const cutoff = Date.now() - grace;
        const old = (await this.store.list(this.name, (0, types_js_1.toStates)(type))).filter((j) => (j.finishedOn ?? j.timestamp) <= cutoff).slice(0, limit || undefined);
        for (const j of old)
            await this.store.remove(this.name, j.id);
        return old.map((j) => j.id);
    }
    async disconnect() { }
    getFailed(start = 0, end = -1) { return this.getJobs("failed", start, end); }
    async getJobCounts(...states) {
        const all = states.length ? states : ["waiting", "delayed", "active", "completed", "failed"];
        const out = {};
        for (const s of all)
            out[s] = (await this.store.list(this.name, (0, types_js_1.toStates)(s))).length;
        return out;
    }
    /** Job ids by state, oldest first (ascending) or newest first. */
    async getRanges(types, start = 0, end = 1, asc = false) {
        const jobs = await this.getJobs(types, start, end, asc);
        return jobs.map((j) => j.id);
    }
    toKey(id) { return id; }
    /** Minimal stand-in for BullMQ's Redis client: only `hmget(jobKey, ...fields)` on job hashes. */
    get client() {
        const hmget = async (key, ...fields) => {
            const r = await this.store.get(this.name, key);
            return fields.map((f) => { const v = r ? r[f] : undefined; return v === undefined || v === null ? null : String(v); });
        };
        return Promise.resolve({ hmget, hget: async (key, field) => (await hmget(key, field))[0] });
    }
    /** Create or replace a recurring job; one delayed job per scheduler is kept queued. */
    async upsertJobScheduler(id, repeat, tpl = {}) {
        await this.removeJobScheduler(id);
        const now = Date.now();
        const opts = { ...tpl.opts, jobId: (0, exports.schedulerJobId)(id), repeat: { ...repeat, schedulerId: id } };
        const rec = {
            id: (0, exports.schedulerJobId)(id), name: tpl.name ?? id, data: (tpl.data ?? {}), opts, timestamp: now,
            runAt: (0, exports.nextRun)(repeat, now), state: "delayed", attemptsMade: 0,
        };
        return new Job(this.store, this.name, (await this.store.add(this.name, rec)));
    }
    async getJobSchedulers() {
        return (await this.store.list(this.name, ["delayed", "waiting", "active"]))
            .filter((j) => j.opts.repeat)
            .map((j) => ({ key: j.opts.repeat.schedulerId, name: j.name, pattern: j.opts.repeat.pattern ?? null, every: j.opts.repeat.every ?? null, next: j.runAt }));
    }
    async removeJobScheduler(id) {
        const all = await this.store.list(this.name, ["delayed", "waiting"]);
        let n = 0;
        for (const j of all)
            if (j.opts.repeat?.schedulerId === id && (await this.store.remove(this.name, j.id)))
                n++;
        return n > 0 ? 1 : 0;
    }
    /** Legacy BullMQ API: only schedulers created here exist, so there are no legacy entries. */
    async getRepeatableJobs() { return (await this.getJobSchedulers()).map((s) => ({ ...s, id: null })); }
    async removeRepeatableByKey(key) { return this.removeJobScheduler(key).then((n) => n === 1); }
    async remove(id) { return (await this.store.remove(this.name, id)) ? 1 : 0; }
    async drain() { await this.store.clear(this.name, ["waiting", "delayed"]); }
    async obliterate(_o) { await this.store.clear(this.name); }
    async pause() { this.paused = true; }
    async resume() { this.paused = false; }
    get isPaused() { return this.paused; }
    async close() { }
}
exports.Queue = Queue;
