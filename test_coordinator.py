from coordinator import Coordinator


def job(id, **kw):
    return {"id": id, "name": "j", "data": 1, "opts": kw, "timestamp": 0, "runAt": 0, "state": "waiting", "attemptsMade": 0}


def test_dedupe_priority_claim_and_stall(tmp_path):
    c = Coordinator()
    c.call("add", ["q", job("a", priority=5)])
    assert c.call("add", ["q", job("a")])["opts"] == {"priority": 5}
    c.call("add", ["q", job("b", priority=1)])
    assert c.call("claim", ["q", 10, 100])["id"] == "b"
    assert c.call("recoverStalled", ["q", 500]) == 1
    p = str(tmp_path / "s.json")
    c.save(p)
    d = Coordinator(); d.load(p)
    assert d.call("get", ["q", "a"])["id"] == "a"
