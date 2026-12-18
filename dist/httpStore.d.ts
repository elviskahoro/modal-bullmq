import { ModalStore, type Rpc } from "./modalStore.js";
/** Rpc over HTTP to a coordinator_server.py. Used for local runs and CI, where there is no Modal. */
export declare function httpRpc(url: string, token?: string): Rpc;
export declare class HttpStore extends ModalStore {
    constructor(url: string, token?: string);
}
