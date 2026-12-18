export { Queue, Job, setDefaultStore, UnrecoverableError, DelayedError } from "./queue.js";
export type { QueueOptions, QueueBaseOptions } from "./queue.js";
export { Worker } from "./worker.js";
export type { Processor, WorkerOptions } from "./worker.js";
export { MemoryStore } from "./memoryStore.js";
export type { Store, JobsOptions, JobRecord, JobState, JobType, Backoff } from "./types.js";
export { ModalStore, modalRpc } from "./modalStore.js";
export type { Rpc } from "./modalStore.js";
export { HttpStore, httpRpc } from "./httpStore.js";

import { setDefaultStore as _set } from "./queue.js";
import { ModalStore as _Modal } from "./modalStore.js";
import { HttpStore as _Http } from "./httpStore.js";
// Opt in without code changes: MODAL_BULLMQ=modal makes every Queue/Worker use the Modal coordinator.
if (process.env.MODAL_BULLMQ === "modal") _set(new _Modal());
// MODAL_BULLMQ=http with MODAL_BULLMQ_URL (and optional MODAL_BULLMQ_TOKEN) targets coordinator_server.py.
if (process.env.MODAL_BULLMQ === "http") _set(new _Http(process.env.MODAL_BULLMQ_URL ?? "http://127.0.0.1:8787", process.env.MODAL_BULLMQ_TOKEN));
