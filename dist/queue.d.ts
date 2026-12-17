import { EventEmitter } from "node:events";
import { type JobRecord, type JobsOptions, type JobState, type JobType, type Store } from "./types.js";
/** Throw from a processor to fail a job without further retries. */
export declare class UnrecoverableError extends Error {
    constructor(message?: string);
}
/** Throw after `job.moveToDelayed()` so the worker leaves the job delayed. */
export declare class DelayedError extends Error {
    constructor(message?: string);
}
export interface RepeatOptions {
    pattern?: string;
    every?: number;
}
export declare const nextRun: (r: RepeatOptions, from: number) => number;
export declare const schedulerJobId: (id: string) => string;
/** Select the backend for every Queue/Worker created afterwards. */
export declare function setDefaultStore(s: Store): void;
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
export declare class Job<T = any, R = any> {
    private store;
    private queueName;
    rec: JobRecord<T>;
    constructor(store: Store, queueName: string, rec: JobRecord<T>);
    get id(): string;
    get name(): string;
    get data(): T;
    get opts(): JobsOptions;
    get timestamp(): number;
    get attemptsMade(): number;
    get attemptsStarted(): number;
    get stalledCounter(): number;
    get failedReason(): string | undefined;
    get returnvalue(): R;
    get processedOn(): number | undefined;
    get finishedOn(): number | undefined;
    getState(): Promise<JobState>;
    remove(): Promise<void>;
    progress: unknown;
    updateProgress(p: unknown): Promise<void>;
    updateData(data: T): Promise<void>;
    isCompleted(): Promise<boolean>;
    isFailed(): Promise<boolean>;
    isActive(): Promise<boolean>;
    isWaiting(): Promise<boolean>;
    isDelayed(): Promise<boolean>;
    retry(_state?: "completed" | "failed", _opts?: unknown): Promise<void>;
    token: string;
    moveToDelayed(timestamp: number, _token?: string): Promise<void>;
}
export declare class Queue<T = any, R = any> extends EventEmitter {
    readonly name: string;
    private opts;
    readonly store: Store;
    private paused;
    constructor(name: string, opts?: QueueOptions);
    private globalConcurrency?;
    setGlobalConcurrency(n: number): Promise<void>;
    getGlobalConcurrency(): Promise<number | null>;
    add(name: string, data: T, opts?: JobsOptions): Promise<Job<T, R>>;
    addBulk(jobs: {
        name: string;
        data: T;
        opts?: JobsOptions;
    }[]): Promise<Job<T, R>[]>;
    getJob(id: string): Promise<Job<T, R> | undefined>;
    getJobs(types: JobType[] | JobType, start?: number, end?: number, asc?: boolean): Promise<Job<T, R>[]>;
    getJobState(id: string): Promise<JobState | "unknown">;
    /** Remove jobs in `type` that finished more than `grace` ms ago; returns their ids. */
    clean(grace: number, limit: number, type?: JobType): Promise<string[]>;
    disconnect(): Promise<void>;
    getFailed(start?: number, end?: number): Promise<Job<T, R>[]>;
    getJobCounts(...states: JobType[]): Promise<Record<string, number>>;
    /** Job ids by state, oldest first (ascending) or newest first. */
    getRanges(types: JobType[], start?: number, end?: number, asc?: boolean): Promise<string[]>;
    toKey(id: string): string;
    /** Minimal stand-in for BullMQ's Redis client: only `hmget(jobKey, ...fields)` on job hashes. */
    get client(): Promise<{
        hmget(key: string, ...fields: string[]): Promise<(string | null)[]>;
        hget(key: string, field: string): Promise<string | null>;
    }>;
    /** Create or replace a recurring job; one delayed job per scheduler is kept queued. */
    upsertJobScheduler(id: string, repeat: RepeatOptions, tpl?: {
        name?: string;
        data?: T;
        opts?: JobsOptions;
    }): Promise<Job<T, R>>;
    getJobSchedulers(): Promise<{
        key: string;
        name: string;
        pattern: string | null;
        every: number | null;
        next: number;
    }[]>;
    removeJobScheduler(id: string): Promise<0 | 1>;
    /** Legacy BullMQ API: only schedulers created here exist, so there are no legacy entries. */
    getRepeatableJobs(): Promise<{
        id: null;
        key: string;
        name: string;
        pattern: string | null;
        every: number | null;
        next: number;
    }[]>;
    removeRepeatableByKey(key: string): Promise<boolean>;
    remove(id: string): Promise<0 | 1>;
    drain(): Promise<void>;
    obliterate(_o?: {
        force?: boolean;
    }): Promise<void>;
    pause(): Promise<void>;
    resume(): Promise<void>;
    get isPaused(): boolean;
    close(): Promise<void>;
}
