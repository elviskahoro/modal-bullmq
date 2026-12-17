"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.MemoryStore = void 0;
class MemoryStore {
    queues = new Map();
    q(name) {
        let m = this.queues.get(name);
        if (!m)
            this.queues.set(name, (m = new Map()));
        return m;
    }
    async add(queue, job) {
        const m = this.q(queue);
        const existing = m.get(job.id);
        if (existing)
            return existing;
        m.set(job.id, structuredClone(job));
        return job;
    }
    async claim(queue, now, lockMs) {
        let best = null;
        for (const j of this.q(queue).values()) {
            if ((j.state !== "waiting" && j.state !== "delayed") || j.runAt > now)
                continue;
            const p = j.opts.priority ?? 0;
            if (!best || p < (best.opts.priority ?? 0) || (p === (best.opts.priority ?? 0) && j.runAt < best.runAt))
                best = j;
        }
        if (!best)
            return null;
        best.state = "active";
        best.processedOn = now;
        best.lockedUntil = now + lockMs;
        best.attemptsMade ??= 0;
        return structuredClone(best);
    }
    async update(queue, job) {
        this.q(queue).set(job.id, structuredClone(job));
    }
    async get(queue, id) {
        const j = this.q(queue).get(id);
        return j ? structuredClone(j) : null;
    }
    async remove(queue, id) {
        return this.q(queue).delete(id);
    }
    async list(queue, states) {
        return [...this.q(queue).values()].filter((j) => states.includes(j.state)).map((j) => structuredClone(j));
    }
    async recoverStalled(queue, now) {
        let n = 0;
        for (const j of this.q(queue).values())
            if (j.state === "active" && (j.lockedUntil ?? 0) < now) {
                j.state = "waiting";
                j.runAt = now;
                n++;
            }
        return n;
    }
    /** Serialise all queues, for snapshots. */
    snapshot() {
        return Object.fromEntries([...this.queues].map(([n, m]) => [n, [...m.values()]]));
    }
    restore(snap) {
        this.queues = new Map(Object.entries(snap).map(([n, js]) => [n, new Map(js.map((j) => [j.id, j]))]));
    }
    async clear(queue, states) {
        const m = this.q(queue);
        for (const [id, j] of m)
            if (!states || states.includes(j.state))
                m.delete(id);
    }
}
exports.MemoryStore = MemoryStore;
