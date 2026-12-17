"""Job-store logic, mirroring src/memoryStore.ts. Runs inside one Modal container."""
from __future__ import annotations

import json
import os
import tempfile

Job = dict


class Coordinator:
    def __init__(self) -> None:
        self.queues: dict[str, dict[str, Job]] = {}

    def _q(self, name: str) -> dict[str, Job]:
        return self.queues.setdefault(name, {})

    def add(self, queue, job):
        q = self._q(queue)
        return q.setdefault(job["id"], job)

    def claim(self, queue, now, lock_ms):
        best = None
        for j in self._q(queue).values():
            if j["state"] not in ("waiting", "delayed") or j["runAt"] > now:
                continue
            p = j["opts"].get("priority", 0)
            if best is None or (p, j["runAt"]) < (best["opts"].get("priority", 0), best["runAt"]):
                best = j
        if best is None:
            return None
        best.update(state="active", processedOn=now, lockedUntil=now + lock_ms)
        return best

    def update(self, queue, job):
        self._q(queue)[job["id"]] = job

    def get(self, queue, id):
        return self._q(queue).get(id)

    def remove(self, queue, id):
        return self._q(queue).pop(id, None) is not None

    def list(self, queue, states):
        return [j for j in self._q(queue).values() if j["state"] in states]

    def recoverStalled(self, queue, now):
        n = 0
        for j in self._q(queue).values():
            if j["state"] == "active" and j.get("lockedUntil", 0) < now:
                j.update(state="waiting", runAt=now)
                n += 1
        return n

    def clear(self, queue, states=None):
        q = self._q(queue)
        for id in [i for i, j in q.items() if not states or j["state"] in states]:
            del q[id]

    def call(self, op, args):
        if op not in {"add", "claim", "update", "get", "remove", "list", "recoverStalled", "clear"}:
            raise ValueError(f"unknown op {op}")
        return getattr(self, op)(*args)

    def save(self, path):
        d = os.path.dirname(path)
        with tempfile.NamedTemporaryFile("w", dir=d, delete=False) as f:
            json.dump(self.queues, f)
        os.replace(f.name, path)

    def load(self, path):
        if os.path.exists(path):
            with open(path) as f:
                self.queues = json.load(f)
