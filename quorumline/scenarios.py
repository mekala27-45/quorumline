from dataclasses import asdict
from tempfile import TemporaryDirectory

from .cluster import Cluster
from .node import Command


def run(seed, mode="random", size=3, record=False):
    with TemporaryDirectory() as tmp, Cluster(tmp, size, seed, record) as c:
        c.elect(0)
        c.drain()
        c.submit(0, Command("initial", "put", "owner", "open"))
        c.drain()
        if mode in ("partition", "restart"):
            cmd = Command("west", "cas", "owner", "west", "open")
            if mode == "partition":
                c.partition(1, *([0] * (size - 1)))
                c.submit(0, cmd)
                c.drain()
                c.submit(0, Command("read-old", "get", "owner"))
                c.drain()
                if c.history["read-old"]["end"] is not None:
                    raise AssertionError("minority read acknowledged")
            else:
                c.submit(0, cmd)
                for _ in range(size // 2):
                    c.step()
                c.crash(0)
            c.elect(1)
            c.drain()
            c.submit(1, Command("east", "cas", "owner", "east", "open"))
            c.drain()
            c.submit(1, Command("read-new", "get", "owner"))
            c.drain()
        elif mode == "random":
            r = c.rand
            for t in range(22):
                i = r.randrange(size)
                n = c.nodes[i]
                x = r.random()
                if x < .14:
                    c.partition(*(r.randrange(2) for _ in c.nodes))
                elif x < .25 and n:
                    c.crash(i)
                elif not n:
                    c.restart(i)
                elif x < .5:
                    c.elect(i)
                elif c.pending and x < .7:
                    c.step(r.randrange(len(c.pending)), drop=x < .54, duplicate=x > .62)
                else:
                    leaders = [m.i for m in c.nodes if m and m.role == "leader"]
                    if leaders and len(c.history) < 9:
                        op = r.choice(["get", "put", "cas"])
                        c.submit(r.choice(leaders), Command(f"r{t}", op, "owner",
                                 None if op == "get" else f"v{t}", "open" if op == "cas" else None))
                    else:
                        c.elect(i)
                if r.random() < .45:
                    c.drain(noisy=True)
        else:
            raise ValueError("unknown scenario")
        order = c.reconcile()
        calls = [{**v, "cmd": asdict(v["cmd"])} for v in c.history.values()]
        return dict(size=size, seed=seed, events=c.time, dropped=c.drops,
                    calls=calls, witness=order, state=c.live(0).values, frames=c.frames)


def campaign(count):
    if count < 1:
        raise ValueError("at least one schedule required")
    metrics = dict(schedules=count, events=0, dropped=0, requests=0, converged=0,
                   linearizable=0, max_events=0)
    for i in range(count):
        row = run(i, size=3 if i % 2 == 0 else 5)
        metrics["events"] += row["events"]
        metrics["dropped"] += row["dropped"]
        metrics["requests"] += len(row["calls"])
        metrics["max_events"] = max(metrics["max_events"], row["events"])
        metrics["converged"] += 1
        metrics["linearizable"] += int(row["witness"] is not None)
    return metrics
