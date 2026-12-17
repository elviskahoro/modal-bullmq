import type { JobRecord, JobState, Store } from "./types.js";
export declare class MemoryStore implements Store {
    private queues;
    private q;
    add(queue: string, job: JobRecord): Promise<JobRecord<unknown>>;
    claim(queue: string, now: number, lockMs: number): Promise<JobRecord<unknown> | null>;
    update(queue: string, job: JobRecord): Promise<void>;
    get(queue: string, id: string): Promise<JobRecord<unknown> | null>;
    remove(queue: string, id: string): Promise<boolean>;
    list(queue: string, states: JobState[]): Promise<JobRecord<unknown>[]>;
    recoverStalled(queue: string, now: number): Promise<number>;
    /** Serialise all queues, for snapshots. */
    snapshot(): Record<string, JobRecord[]>;
    restore(snap: Record<string, JobRecord[]>): void;
    clear(queue: string, states?: JobState[]): Promise<void>;
}
