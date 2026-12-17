import { EventEmitter } from "node:events";
import { DelayedError, Job, UnrecoverableError, nextRun } from "./queue.js";
import * as q from "./queue.js";
export class Worker extends EventEmitter {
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
        const job = new Job(this.store, this.name, rec);
        const rep = rec.opts.repeat;
        if (rep) {
            // Queue the next occurrence first so a failing run never stops the schedule.
            const now = Date.now();
            const id = `repeat:${rep.schedulerId}:${now}`;
            await this.store.add(this.name, { ...structuredClone(rec), id, state: "delayed", runAt: nextRun(rep, now), attemptsMade: 0, timestamp: now, lockedUntil: undefined });
        }
        try {
            const ret = await this.processor(job);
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
            if (err instanceof DelayedError) {
                this.emit("delayed", job);
                return;
            }
            rec.attemptsMade += 1;
            rec.failedReason = err instanceof Error ? err.message : String(err);
            if (!(err instanceof UnrecoverableError) && rec.attemptsMade < (rec.opts.attempts ?? 1)) {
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
