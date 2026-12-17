export { Queue, Job, setDefaultStore, UnrecoverableError, DelayedError } from "./queue.js";
export type { QueueOptions, QueueBaseOptions } from "./queue.js";
export { Worker } from "./worker.js";
export type { Processor, WorkerOptions } from "./worker.js";
export { MemoryStore } from "./memoryStore.js";
export type { Store, JobsOptions, JobRecord, JobState, JobType, Backoff } from "./types.js";
export { ModalStore, modalRpc } from "./modalStore.js";
export type { Rpc } from "./modalStore.js";

import { setDefaultStore as _set } from "./queue.js";
import { ModalStore as _Modal } from "./modalStore.js";
// Opt in without code changes: MODAL_BULLMQ=modal makes every Queue/Worker use the Modal coordinator.
if (process.env.MODAL_BULLMQ === "modal") _set(new _Modal());
