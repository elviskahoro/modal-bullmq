import type { JobRecord, JobState, Store } from "./types.js";
/** Calls one coordinator operation. The default implementation uses the Modal SDK. */
export type Rpc = (op: string, args: unknown[]) => Promise<unknown>;
/** Real Modal transport: calls the deployed `Store.rpc` Cls method. Needs MODAL_TOKEN_ID/SECRET. */
export declare function modalRpc(app?: string, cls?: string): Promise<Rpc>;
export declare class ModalStore implements Store {
    private rpcP;
    constructor(rpc?: Rpc | Promise<Rpc>);
    private call;
    add(q: string, j: JobRecord): Promise<JobRecord<unknown>>;
    claim(q: string, now: number, lockMs: number): Promise<JobRecord<unknown> | null>;
    update(q: string, j: JobRecord): Promise<void>;
    get(q: string, id: string): Promise<JobRecord<unknown> | null>;
    remove(q: string, id: string): Promise<boolean>;
    list(q: string, s: JobState[]): Promise<JobRecord<unknown>[]>;
    recoverStalled(q: string, now: number): Promise<number>;
    clear(q: string, s?: JobState[]): Promise<void>;
}
