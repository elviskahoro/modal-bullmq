# modal-bullmq

A drop-in, BullMQ-API-compatible `Queue` / `Worker` / `Job` for apps that use BullMQ but cannot (or should not) run Redis, built for running [Langfuse](https://github.com/elviskahoro/langfuse) on Modal and Hotdata. Alias `bullmq` to this package and the ~42 Langfuse queue classes work unchanged.

Status: **early.** Queue semantics, the coordinator logic (pytest) and `ModalStore` against a fake transport pass locally (5 vitest + 1 pytest). `modal_app.py` is **not deployed**, and the real SDK call path (`cls.fromName(...).instance().method("rpc").remote`) is type-checked but not run.

## How it runs on Modal
One Modal `Cls` (`Store` in `modal_app.py`, `min_containers=1`, `max_containers=1`) owns all job state in memory (`coordinator.py`) and exposes one method, `rpc(op, args)`. Modal runs one input at a time per container, so every operation is atomic without Redis or Dict compare-and-swap. Node clients use `ModalStore`, which calls that method through the Modal JS SDK, authenticated with `MODAL_TOKEN_ID`/`MODAL_TOKEN_SECRET`: no public URL and no bearer token. State is flushed to a Modal Volume every 2s (with `volume.commit()`) and on exit, so a crash can lose ~2s of changes (at-least-once delivery).

```ts
import { ModalStore, setDefaultStore } from "modal-bullmq";
setDefaultStore(new ModalStore()); // `modal` is an optional peer dependency
```

## Supported (what Langfuse uses)
`Queue.add/addBulk/getJob/getJobs/getFailed/getJobCounts/remove/drain/obliterate/pause/resume`; job options `delay`, `priority`, `attempts`, `backoff` (fixed/exponential), `jobId` (dedupe), `removeOnComplete`, `removeOnFail`; `Worker` with `concurrency`, `lockDuration`, `limiter`, stalled-job recovery, `completed`/`failed` events.

## Not yet (needed by Langfuse)
- `parent` (flows; 147 uses in option objects) and `FlowProducer`
- `upsertJobScheduler` / `repeat` (2 uses), `deduplication` (2 uses)
- Sharded queues (`REDIS_CLUSTER_ENABLED`), `QueueEvents`, Redis-backed metrics (`getMetrics`)
- **Throughput:** one coordinator is a single point of failure and an HTTP hop per operation.
- (Done: the coordinator replaces the earlier `ModalStore` plan.) The `Store` interface (`src/types.ts`) needs five atomic operations: add-if-absent, claim-best-ready, update, list, recover-stalled. Modal Dicts have no compare-and-swap, so options are (a) one coordinator container owning a Dict and serving `Store` over Modal's function calls, or (b) a Modal Queue per priority for ready jobs plus a Dict for records and a scheduler function that promotes delayed jobs. Decide before building.

## Use
```ts
import { Queue, Worker, setDefaultStore } from "modal-bullmq";
```
In a Langfuse checkout, point the `bullmq` import at this package (pnpm `overrides` or tsconfig `paths`).
