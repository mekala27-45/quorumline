"""Bounded offline check. Only completed calls and pending calls that might explain them matter."""
from functools import lru_cache


def witness(history):
    """Return one legal serialization of logical requests, or None if impossible."""
    if len(history) > 16:
        raise ValueError("split histories at quiescent points before checking over 16 calls")
    if any(h["end"] is not None and h["end"] < h["start"] for h in history):
        raise ValueError("response precedes invocation")
    required = sum(1 << i for i, h in enumerate(history) if h["end"] is not None)
    prior = [sum(1 << j for j, a in enumerate(history)
                 if a["end"] is not None and a["end"] < b["start"]) for b in history]

    @lru_cache(None)
    def visit(mask, state):
        if mask & required == required:
            return ()
        for i, call in enumerate(history):
            bit = 1 << i
            if mask & bit or prior[i] & ~mask:
                continue
            c = call["cmd"]
            data = dict(state)
            before = data.get(c.key)
            can_write = c.op != "cas" or c.expected == before
            if call["end"] is not None and (can_write, before) != call["result"]:
                continue
            if c.op == "put" or (c.op == "cas" and can_write):
                data[c.key] = c.value
            tail = visit(mask | bit, tuple(sorted(data.items())))
            if tail is not None:
                return (c.request, *tail)
        return None

    return visit(0, ())


class Monitor:
    def __init__(self):
        self.leaders = {}
        self.prefix = []
        self.checks = 0
        self.high = {}

    def check(self, nodes):
        self.checks += 1
        seen = {}
        for n in nodes:
            if not n:
                continue
            if n.role == "leader" and self.leaders.setdefault(n.term, n.i) != n.i:
                raise AssertionError("multiple leaders in one term")
            t, c = self.high.get(n.i, (0, 0))
            if n.term < t or n.commit < c or n.applied != n.commit:
                raise AssertionError("term or commit moved backwards, or apply lagged")
            self.high[n.i] = n.term, n.commit
            committed = n.log[:n.commit + 1]
            count = min(len(committed), len(self.prefix))
            if self.prefix[:count] != committed[:count]:
                raise AssertionError("different committed histories")
            if len(committed) > count:
                self.prefix = committed
            for i, entry in enumerate(n.log):
                peer = seen.setdefault((i, entry.term), n)
                if peer is not n and peer.log[:i + 1] != n.log[:i + 1]:
                    raise AssertionError("log matching failed")
