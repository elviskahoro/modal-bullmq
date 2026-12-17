export type Backoff = number | { type: "fixed" | "exponential"; delay: number; jitter?: number };

/** The subset of BullMQ's JobsOptions that Langfuse uses. */
export interface JobsOptions {
  delay?: number;
  priority?: number; // lower number = higher priority, as in BullMQ
  attempts?: number;
  backoff?: Backoff;
  jobId?: string;
  /** Dedupe by id while a job with it exists (BullMQ simple mode; `ttl` is not honoured). */
  deduplication?: { id: string; ttl?: number; extend?: boolean; replace?: boolean };
  /** Set by upsertJobScheduler. */
  repeat?: { pattern?: string; every?: number; schedulerId: string };
  removeOnComplete?: boolean | number | { age?: number; count?: number };
  removeOnFail?: boolean | number | { age?: number; count?: number };
}

export type JobState = "waiting" | "delayed" | "active" | "completed" | "failed";

export interface JobRecord<T = unknown> {
  id: string;
  name: string;
  data: T;
  opts: JobsOptions;
  timestamp: number;
  /** Earliest time the job may run (ms epoch). */
  runAt: number;
  state: JobState;
  attemptsMade: number;
  failedReason?: string;
  returnvalue?: unknown;
  processedOn?: number;
  finishedOn?: number;
  lockedUntil?: number;
}

/** Storage and coordination backend. All methods must be atomic. */
export interface Store {
  /** Insert unless a job with this id already exists (BullMQ jobId dedupe). Returns the stored job. */
  add(queue: string, job: JobRecord): Promise<JobRecord>;
  /** Claim the best ready job (lowest priority number, then oldest runAt) and lock it. */
  claim(queue: string, now: number, lockMs: number): Promise<JobRecord | null>;
  update(queue: string, job: JobRecord): Promise<void>;
  get(queue: string, id: string): Promise<JobRecord | null>;
  remove(queue: string, id: string): Promise<boolean>;
  list(queue: string, states: JobState[]): Promise<JobRecord[]>;
  /** Return active jobs whose lock expired to waiting (stall recovery). */
  recoverStalled(queue: string, now: number): Promise<number>;
  clear(queue: string, states?: JobState[]): Promise<void>;
}

/** State names BullMQ accepts in queries; the extra ones are always empty here. */
export type JobType = JobState | "paused" | "prioritized" | "wait" | "waiting-children";
export const toStates = (t: JobType | JobType[]): JobState[] =>
  (Array.isArray(t) ? t : [t]).map((s) => (s === "wait" ? "waiting" : s)).filter((s): s is JobState => ["waiting", "delayed", "active", "completed", "failed"].includes(s));
