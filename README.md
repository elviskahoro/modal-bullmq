# modal-bullmq

A drop-in, BullMQ-API-compatible `Queue` / `Worker` / `Job` for apps that use BullMQ but cannot (or should not) run Redis, built for running [Langfuse](https://github.com/elviskahoro/langfuse) on Modal and Hotdata. Alias `bullmq` to this package and the ~42 Langfuse queue classes work unchanged.

Status: **early.** The queue semantics work against an in-memory store (4 tests). The Modal-backed store is not written yet.

## Supported (what Langfuse uses)
`Queue.add/addBulk/getJob/getJobs/getFailed/getJobCounts/remove/drain/obliterate/pause/resume`; job options `delay`, `priority`, `attempts`, `backoff` (fixed/exponential), `jobId` (dedupe), `removeOnComplete`, `removeOnFail`; `Worker` with `concurrency`, `lockDuration`, `limiter`, stalled-job recovery, `completed`/`failed` events.

## Not yet (needed by Langfuse)
- `parent` (flows; 147 uses in option objects) and `FlowProducer`
- `upsertJobScheduler` / `repeat` (2 uses), `deduplication` (2 uses)
- Sharded queues (`REDIS_CLUSTER_ENABLED`), `QueueEvents`, Redis-backed metrics (`getMetrics`)
- **A `ModalStore`.** The `Store` interface (`src/types.ts`) needs five atomic operations: add-if-absent, claim-best-ready, update, list, recover-stalled. Modal Dicts have no compare-and-swap, so options are (a) one coordinator container owning a Dict and serving `Store` over Modal's function calls, or (b) a Modal Queue per priority for ready jobs plus a Dict for records and a scheduler function that promotes delayed jobs. Decide before building.

## Use
```ts
import { Queue, Worker, setDefaultStore } from "modal-bullmq";
```
In a Langfuse checkout, point the `bullmq` import at this package (pnpm `overrides` or tsconfig `paths`).
