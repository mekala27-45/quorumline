"""Deterministic message transport. Every command, delivery and failure is observable."""
from pathlib import Path
from random import Random

from .check import Monitor, witness
from .node import Disk, Node


class Cluster:
    def __init__(self, root, size=3, seed=0, record=True):
        if size not in (3, 5):
            raise ValueError("choose 3 or 5 replicas")
        self.root, self.size = Path(root), size
        self.root.mkdir(parents=True, exist_ok=True)
        self.nodes = [self.load(i) for i in range(size)]
        self.rand, self.pending, self.groups = Random(seed), [], [0] * size
        self.history, self.frames, self.record = {}, [], record
        self.time, self.drops, self.monitor = 0, 0, Monitor()
        self.observe("Open replica stores")

    def load(self, i):
        return Node(i, self.size, Disk(self.root / f"replica-{i}.sqlite", i, self.size))

    def close(self):
        for n in self.nodes:
            if n:
                n.disk.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def live(self, i):
        if not 0 <= i < self.size or self.nodes[i] is None:
            raise ValueError("replica unavailable")
        return self.nodes[i]

    def observe(self, event):
        self.time += 1
        self.monitor.check(self.nodes)
        for n in self.nodes:
            if n and n.role == "leader":
                for key, h in self.history.items():
                    if h["end"] is None and key in n.done:
                        cmd, result = n.done[key]
                        if cmd != h["cmd"]:
                            raise AssertionError("different operations under one id")
                        h.update(end=self.time, result=result)
        if self.record:
            def view(n):
                if not n:
                    return None
                return dict(role=n.role, term=n.term, commit=n.commit, state=dict(n.values),
                            log=[(e.term, e.cmd.request if e.cmd else "barrier") for e in n.log[1:]])
            self.frames.append(dict(event=event, nodes=[view(n) for n in self.nodes],
                                    pending=len(self.pending), drops=self.drops,
                                    groups=self.groups[:], completed=sum(
                                        h["end"] is not None for h in self.history.values())))

    def partition(self, *groups):
        if len(groups) != self.size:
            raise ValueError("one network group per replica")
        self.groups = list(groups)
        self.observe("Heal links" if len(set(groups)) == 1 else "Partition network")

    def crash(self, i):
        self.live(i).disk.close()
        self.nodes[i] = None
        self.observe(f"Stop N{i}")

    def restart(self, i):
        if not 0 <= i < self.size or self.nodes[i]:
            raise ValueError("replica must be stopped")
        self.nodes[i] = self.load(i)
        self.observe(f"Recover N{i} from disk")

    def elect(self, i):
        self.pending.extend(self.live(i).campaign())
        self.observe(f"Election timeout at N{i}")

    def pulse(self, i):
        self.pending.extend(self.live(i).broadcast())
        self.observe(f"Heartbeat from N{i}")

    def submit(self, i, cmd):
        old = self.history.get(cmd.request)
        if old and old["cmd"] != cmd:
            raise ValueError("different payload for request id")
        self.pending.extend(self.live(i).propose(cmd))
        self.history.setdefault(cmd.request, dict(start=self.time + 1, end=None, cmd=cmd, result=None))
        self.observe(f"N{i} accepts {cmd.request} / {cmd.op} {cmd.key}")

    def step(self, index=0, drop=False, duplicate=False):
        m = self.pending.pop(index)
        if duplicate:
            self.pending.append(m)
        route = f"N{m.src} to N{m.dst} / {m.kind} / term {m.term}"
        if drop or not self.nodes[m.dst] or self.groups[m.src] != self.groups[m.dst]:
            self.drops += 1
            self.observe("Drop " + route)
        else:
            self.pending.extend(self.live(m.dst).receive(m))
            self.observe(("Duplicate " if duplicate else "Deliver ") + route)

    def drain(self, noisy=False):
        for _ in range(5000):
            if not self.pending:
                return
            if noisy:
                r = self.rand
                self.step(r.randrange(len(self.pending)), r.random() < .18, r.random() < .12)
            else:
                self.step()
        raise RuntimeError("message budget exceeded")

    def reconcile(self):
        self.partition(*([0] * self.size))
        for i, n in enumerate(self.nodes):
            if n is None:
                self.restart(i)
        self.drain()
        best = max(self.nodes, key=lambda n: (n.log[-1].term, len(n.log), n.term))
        # A disconnected candidate may have advanced the term without getting a vote.
        for _ in range(3):
            self.elect(best.i)
            self.drain()
            if best.role == "leader":
                break
        if best.role != "leader":
            raise AssertionError("no leader after network recovery")
        for call in self.history.values():
            if call["end"] is None:
                self.submit(best.i, call["cmd"])
                self.drain()
        self.pulse(best.i)
        self.drain()
        for n in self.nodes:
            if (n.log, n.commit, n.values) != (best.log, best.commit, best.values):
                raise AssertionError("replicas did not converge")
        if any(h["end"] is None for h in self.history.values()):
            raise AssertionError("request missing after retry")
        order = witness(list(self.history.values()))
        if order is None:
            raise AssertionError("history cannot be linearized")
        self.observe("Converged / legal client ordering found")
        return order
