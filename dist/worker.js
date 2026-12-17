"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
Object.defineProperty(exports, "__esModule", { value: true });
exports.Worker = void 0;
const node_events_1 = require("node:events");
const queue_js_1 = require("./queue.js");
const q = __importStar(require("./queue.js"));
class Worker extends node_events_1.EventEmitter {
    name;
    processor;
    opts;
    running = true;
    active = 0;
    store;
    loop;
    rateWindow = [];
    constructor(name, processor, opts = {}) {
        super();
        this.name = name;
        this.processor = processor;
        this.opts = opts;
        this.store = opts.store ?? new q.Queue(name).store;
        this.loop = this.run();
    }
    backoffMs(rec) {
        const b = rec.opts.backoff;
        if (!b)
            return 0;
        if (typeof b === "number")
            return b;
        return b.type === "exponential" ? b.delay * 2 ** (rec.attemptsMade - 1) : b.delay;
    }
    async handle(rec) {
        const job = new queue_js_1.Job(this.store, this.name, rec);
        const rep = rec.opts.repeat;
        if (rep) {
            // Queue the next occurrence first so a failing run never stops the schedule.
            const now = Date.now();
            const id = `repeat:${rep.schedulerId}:${now}`;
            await this.store.add(this.name, { ...structuredClone(rec), id, state: "delayed", runAt: (0, queue_js_1.nextRun)(rep, now), attemptsMade: 0, timestamp: now, lockedUntil: undefined });
        }
        try {
            const ret = await this.processor(job, job.token);
            rec.returnvalue = ret;
            rec.state = "completed";
            rec.finishedOn = Date.now();
            rec.attemptsMade += 1;
            this.emit("completed", job, ret);
            const keep = rec.opts.removeOnComplete;
            if (keep === true || keep === 0)
                await this.store.remove(this.name, rec.id);
            else
                await this.store.update(this.name, rec);
        }
        catch (err) {
            if (err instanceof queue_js_1.DelayedError) {
                this.emit("delayed", job);
                return;
            }
            rec.attemptsMade += 1;
            rec.failedReason = err instanceof Error ? err.message : String(err);
            if (!(err instanceof queue_js_1.UnrecoverableError) && rec.attemptsMade < (rec.opts.attempts ?? 1)) {
                rec.state = "delayed";
                rec.runAt = Date.now() + this.backoffMs(rec);
                await this.store.update(this.name, rec);
            }
            else {
                rec.state = "failed";
                rec.finishedOn = Date.now();
                const keep = rec.opts.removeOnFail;
                if (keep === true || keep === 0)
                    await this.store.remove(this.name, rec.id);
                else
                    await this.store.update(this.name, rec);
            }
            this.emit("failed", job, err);
        }
        finally {
            this.active--;
        }
    }
    allowed(now) {
        const l = this.opts.limiter;
        if (!l)
            return true;
        this.rateWindow = this.rateWindow.filter((t) => now - t < l.duration);
        return this.rateWindow.length < l.max;
    }
    async run() {
        const conc = this.opts.concurrency ?? 1, poll = this.opts.pollMs ?? 50, lock = this.opts.lockDuration ?? 30_000;
        while (this.running) {
            const now = Date.now();
            await this.store.recoverStalled(this.name, now);
            if (this.active < conc && this.allowed(now)) {
                const rec = await this.store.claim(this.name, now, lock);
                if (rec) {
                    this.active++;
                    this.rateWindow.push(now);
                    void this.handle(rec);
                    continue;
                }
            }
            await new Promise((r) => setTimeout(r, poll));
        }
    }
    async close() {
        this.running = false;
        await this.loop;
        while (this.active > 0)
            await new Promise((r) => setTimeout(r, 10));
    }
    async pause() { }
    async resume() { }
    isRunning() { return this.running; }
}
exports.Worker = Worker;
