/** Real Modal transport: calls the deployed `Store.rpc` Cls method. Needs MODAL_TOKEN_ID/SECRET. */
export async function modalRpc(app = "modal-bullmq", cls = "Store") {
    const { ModalClient } = await import("modal");
    const modal = new ModalClient();
    const c = await modal.cls.fromName(app, cls);
    const inst = await c.instance();
    const fn = inst.method("rpc");
    return (op, args) => fn.remote([op, args]);
}
export class ModalStore {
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
