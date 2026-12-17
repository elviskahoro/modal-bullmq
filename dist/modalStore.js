"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
Object.defineProperty(exports, "__esModule", { value: true });
exports.ModalStore = void 0;
exports.modalRpc = modalRpc;
/** Real Modal transport: calls the deployed `Store.rpc` Cls method. Needs MODAL_TOKEN_ID/SECRET. */
async function modalRpc(app = "modal-bullmq", cls = "Store") {
    const { ModalClient } = await Promise.resolve().then(() => __importStar(require("modal")));
    // Inside a Modal container MODAL_SERVER_URL points at the container socket; use the public API with the explicit token.
    if (process.env.MODAL_TOKEN_ID && process.env.MODAL_TOKEN_SECRET)
        process.env.MODAL_SERVER_URL = process.env.MODAL_BULLMQ_ENDPOINT ?? "https://api.modal.com:443";
    const modal = new ModalClient(process.env.MODAL_TOKEN_ID && process.env.MODAL_TOKEN_SECRET ? { tokenId: process.env.MODAL_TOKEN_ID, tokenSecret: process.env.MODAL_TOKEN_SECRET, endpoint: process.env.MODAL_BULLMQ_ENDPOINT ?? "https://api.modal.com:443" } : undefined);
    const c = await modal.cls.fromName(app, cls);
    const inst = await c.instance();
    const fn = inst.method("rpc");
    return (op, args) => fn.remote([op, args]);
}
class ModalStore {
    rpcP;
    constructor(rpc) {
        this.rpcP = Promise.resolve(rpc ?? modalRpc());
    }
    async call(op, ...args) {
        return (await (await this.rpcP)(op, args));
    }
    add(q, j) { return this.call("add", q, j); }
    claim(q, now, lockMs) { return this.call("claim", q, now, lockMs); }
    update(q, j) { return this.call("update", q, j); }
    get(q, id) { return this.call("get", q, id); }
    remove(q, id) { return this.call("remove", q, id); }
    list(q, s) { return this.call("list", q, s); }
    recoverStalled(q, now) { return this.call("recoverStalled", q, now); }
    clear(q, s) { return this.call("clear", q, s ?? null); }
}
exports.ModalStore = ModalStore;
