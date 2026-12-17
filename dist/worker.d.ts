import { EventEmitter } from "node:events";
import { Job, type QueueOptions } from "./queue.js";
export type Processor<T = any, R = any> = (job: Job<T, R>, token?: string) => Promise<R>;
export interface WorkerOptions extends QueueOptions {
    concurrency?: number;
    lockDuration?: number;
    pollMs?: number;
    limiter?: {
        max: number;
        duration: number;
    };
}
export declare class Worker<T = any, R = any> extends EventEmitter {
    readonly name: string;
    private processor;
    private opts;
    private running;
    private active;
    private store;
    private loop;
    private rateWindow;
    constructor(name: string, processor: Processor<T, R>, opts?: WorkerOptions);
    private backoffMs;
    private handle;
    private allowed;
    private run;
    close(): Promise<void>;
    pause(): Promise<void>;
    resume(): Promise<void>;
    isRunning(): boolean;
}
