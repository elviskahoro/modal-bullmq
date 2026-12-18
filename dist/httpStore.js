"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.HttpStore = void 0;
exports.httpRpc = httpRpc;
const modalStore_js_1 = require("./modalStore.js");
/** Rpc over HTTP to a coordinator_server.py. Used for local runs and CI, where there is no Modal. */
function httpRpc(url, token) {
    return async (op, args) => {
        const res = await fetch(`${url.replace(/\/$/, "")}/rpc`, {
            method: "POST",
            headers: { "content-type": "application/json", ...(token ? { authorization: `Bearer ${token}` } : {}) },
            body: JSON.stringify({ op, args }),
        });
        if (!res.ok)
            throw new Error(`coordinator ${op} failed: HTTP ${res.status}`);
        return (await res.json()).result;
    };
}
class HttpStore extends modalStore_js_1.ModalStore {
    constructor(url, token) {
        super(httpRpc(url, token));
    }
}
exports.HttpStore = HttpStore;
