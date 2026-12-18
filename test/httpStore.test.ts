import { expect, it } from "vitest";
import { spawn } from "node:child_process";
import { HttpStore, Queue, Worker } from "../src/index.js";

it("runs a queue through coordinator_server.py", async () => {
  const p = spawn("python3", ["coordinator_server.py", "8798"], { stdio: "ignore" });
  try {
    await new Promise((r) => setTimeout(r, 800));
    const store = new HttpStore("http://127.0.0.1:8798");
    const q = new Queue("h", { store }); let got = 0;
    await q.add("j", 1, { jobId: "a" }); await q.add("j", 2, { jobId: "a" });
    const w = new Worker("h", async () => { got++; }, { store, pollMs: 10 });
    await new Promise((r) => setTimeout(r, 300)); await w.close();
    expect(got).toBe(1);
  } finally { p.kill(); }
});
