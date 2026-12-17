"""Deploy the coordinator: `modal deploy modal_app.py`.

JS/TS clients call `rpc` through the Modal SDK (`ModalStore`), authenticated by
MODAL_TOKEN_ID / MODAL_TOKEN_SECRET. No public URL, no bearer token.
"""
import threading
import time

import modal

app = modal.App("modal-bullmq")
vol = modal.Volume.from_name("modal-bullmq-data", create_if_missing=True)
image = modal.Image.debian_slim(python_version="3.12").add_local_python_source("coordinator")
STATE = "/data/state.json"


@app.cls(image=image, volumes={"/data": vol}, min_containers=1, max_containers=1, timeout=24 * 3600)
class Store:
    # One container and one input at a time (Modal's default), so every op is atomic.
    @modal.enter()
    def start(self):
        from coordinator import Coordinator

        self.c = Coordinator()
        vol.reload()
        self.c.load(STATE)
        self.dirty = False
        self._stop = False
        threading.Thread(target=self._flush, daemon=True).start()

    def _flush(self):
        while not self._stop:
            time.sleep(2)
            self.save()

    def save(self):
        if self.dirty:
            self.dirty = False
            self.c.save(STATE)
            vol.commit()

    @modal.exit()
    def stop(self):
        self._stop = True
        self.dirty = True
        self.save()

    @modal.method()
    def rpc(self, op: str, args: list):
        out = self.c.call(op, args)
        if op not in ("get", "list") and not (op == "claim" and out is None):
            self.dirty = True
        return out
