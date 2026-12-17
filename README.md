# modal-bullmq

A drop-in, BullMQ-API-compatible `Queue` / `Worker` / `Job` for apps that use BullMQ but cannot (or should not) run Redis, built for running [Langfuse](https://github.com/elviskahoro/langfuse) on Modal and Hotdata. Alias `bullmq` to this package and the ~42 Langfuse queue classes work unchanged.

Status: **early.** Queue semantics and the HTTP coordinator work locally (6 tests). The Modal deployment (`modal_app.py`) is written but **not deployed or tested**.

## How it runs on Modal
One always-on container (`max_containers=1`) runs the coordinator (`src/server.ts`), which owns all job state and exposes the `Store` operations over authenticated HTTP. Every operation runs to completion on a single Node event loop, so claims are atomic without Redis or Dict compare-and-swap. Workers and web servers use `HttpStore`. State is snapshotted to a Modal Volume every 2s and on SIGTERM, so a crash can lose up to ~2s of job changes (at-least-once: stalled jobs are retried). Modal Dicts are not used for job state because they have no atomic claim.

## Supported (what Langfuse uses)
`Queue.add/addBulk/getJob/getJobs/getFailed/getJobCounts/remove/drain/obliterate/pause/resume`; job options `delay`, `priority`, `attempts`, `backoff` (fixed/exponential), `jobId` (dedupe), `removeOnComplete`, `removeOnFail`; `Worker` with `concurrency`, `lockDuration`, `limiter`, stalled-job recovery, `completed`/`failed` events.

## Not yet (needed by Langfuse)
- `parent` (flows; 147 uses in option objects) and `FlowProducer`
- `upsertJobScheduler` / `repeat` (2 uses), `deduplication` (2 uses)
- Sharded queues (`REDIS_CLUSTER_ENABLED`), `QueueEvents`, Redis-backed metrics (`getMetrics`)
- **Volume durability:** the snapshot is written to a Modal Volume but `volume.commit()` is not called yet.
- **Throughput:** one coordinator is a single point of failure and an HTTP hop per operation.
- (Done: the coordinator replaces the earlier `ModalStore` plan.) The `Store` interface (`src/types.ts`) needs five atomic operations: add-if-absent, claim-best-ready, update, list, recover-stalled. Modal Dicts have no compare-and-swap, so options are (a) one coordinator container owning a Dict and serving `Store` over Modal's function calls, or (b) a Modal Queue per priority for ready jobs plus a Dict for records and a scheduler function that promotes delayed jobs. Decide before building.

## Use
```ts
import { Queue, Worker, setDefaultStore } from "modal-bullmq";
```
In a Langfuse checkout, point the `bullmq` import at this package (pnpm `overrides` or tsconfig `paths`).
