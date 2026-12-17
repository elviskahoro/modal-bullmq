# modal-bullmq

A drop-in, BullMQ-API-compatible `Queue` / `Worker` / `Job` for apps that use BullMQ but cannot (or should not) run Redis, built for running [Langfuse](https://github.com/elviskahoro/langfuse) on Modal and Hotdata. Alias `bullmq` to this package and the ~42 Langfuse queue classes work unchanged.

Status: **early.** Queue semantics, the coordinator logic (pytest) and `ModalStore` against a fake transport pass locally (5 vitest + 1 pytest). Deployed as app `modal-bullmq` in the elviskahoro Modal workspace; a real end-to-end run from the JS SDK (add, dedupe by jobId, worker, counts) passed.

## How it runs on Modal
One Modal `Cls` (`Store` in `modal_app.py`, `min_containers=1`, `max_containers=1`) owns all job state in memory (`coordinator.py`) and exposes one method, `rpc(op, args)`. Modal runs one input at a time per container, so every operation is atomic without Redis or Dict compare-and-swap. Node clients use `ModalStore`, which calls that method through the Modal JS SDK, authenticated with `MODAL_TOKEN_ID`/`MODAL_TOKEN_SECRET`: no public URL and no bearer token. State is flushed to a Modal Volume every 2s (with `volume.commit()`) and on exit, so a crash can lose ~2s of changes (at-least-once delivery).

```ts
import { ModalStore, setDefaultStore } from "modal-bullmq";
setDefaultStore(new ModalStore()); // `modal` is an optional peer dependency
```

## Supported (what Langfuse uses)
`Queue.add/addBulk/getJob/getJobs/getFailed/getJobCounts/remove/drain/obliterate/pause/resume`; job options `delay`, `priority`, `attempts`, `backoff` (fixed/exponential), `jobId` (dedupe), `removeOnComplete`, `removeOnFail`; `Worker` with `concurrency`, `lockDuration`, `limiter`, stalled-job recovery, `completed`/`failed` events.

## Also supported
`upsertJobScheduler` (cron `pattern` or `every`), `getJobSchedulers`, `removeJobScheduler`, legacy `getRepeatableJobs`/`removeRepeatableByKey`, `UnrecoverableError`, `DelayedError`, `job.moveToDelayed`.

## Not yet
- `FlowProducer` and `parent` jobs. A scan of Langfuse found **no real uses** (an earlier count of 147 was other code that happens to use the word `parent`).
- `deduplication` option (2 uses in Langfuse), sharded queues (`REDIS_CLUSTER_ENABLED`), `QueueEvents`, BullMQ metrics.
- Pause/resume are no-ops on workers; `Queue.pause` is local only.
- The coordinator is a single point of failure, and every queue operation is a Modal function call (slower than Redis).

## Use
```ts
import { Queue, Worker, setDefaultStore } from "modal-bullmq";
```
In a Langfuse checkout, point the `bullmq` import at this package (pnpm `overrides` or tsconfig `paths`).
