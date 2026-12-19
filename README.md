# Quorumline

I wanted to know what a client can infer when a write times out. I gave two clients the same lock, stopped the original leader at two different points, and replayed every message. The winner changes depending on whether the first write reached a majority.

![Replication timeline](evidence/preview.png)

## Reproduce the run

Python 3.12 and its standard library are enough. Run from the repository root.

```powershell
python -m unittest discover -s tests -v
python -m quorumline --schedules 128 --seed 7
Start-Process .\out\quorumline.html
```

For a quick check, use `--schedules 3`. Each replica opens a real SQLite file in a temporary directory and flushes changes before sending replies. Disk latency affects run time. The report works offline. The JSON record in `out/traces.json` includes requests, event frames and one valid serialization per displayed trace.

## Two failures, one key

| Fault | What survives | Result |
| --- | --- | --- |
| N0 is isolated before replication | Only N0 has the west claim. A read sent to N0 cannot finish. | The majority elects N1. East wins. The west retry sees the changed value. |
| N0 stops after replicating to a majority, before seeing the replies | N1 has the west claim. Its term barrier commits that prefix. | West wins. The east comparison fails. |

The replay plots one lane per node, with dropped messages in orange. Select an event, scrub the timeline or play it at 1×, 2× or 6×. Open **End state** to inspect the client order. Use **Next fault** to jump between network splits, stops and recovery events. A request entering the leader log is still pending until committed.

## Design

- `node.py` implements elections, log freshness, suffix reconciliation and current-term majority commits in a fixed three- or five-node Raft group. Each SQLite transaction stores the term, vote, commit index and complete log together. The key/value map and request results are rebuilt by replay.
- `cluster.py` controls message delivery independently from the nodes. A node restart discards volatile state and reopens the same file. Election timeouts and heartbeats are explicit inputs.
- `check.py` checks leader uniqueness per term, log matching, committed-prefix agreement and monotonic progress after every event. A separate search uses invocation and response times to find a sequential history that explains each get, put and compare-and-set. It permits overlapping operations and pending writes. It rejects histories above 16 logical requests.
- `scenarios.py` generates dropped, duplicated and out-of-order messages, competing terms, partitions, stops and restarts. Recovery restores the links, selects a fresh candidate, retries pending commands by their original IDs and verifies identical logs, commit indexes and values.

## Experiment

The recorded [campaign](benchmark.json) covers seeds 0 through 127. Even seeds use three replicas and odd seeds use five. The CLI seed controls the separate interactive mixed-fault trace.

| Metric | Observed |
| --- | ---: |
| Scheduled events | 27,239 |
| Dropped messages | 4,842 |
| Logical requests | 757 |
| Converged after recovery | 128 / 128 |
| Histories with a legal ordering | 128 / 128 |

The tests also inject a stale read and a divergent committed prefix to check that the monitors reject them.

## Limits

The transport is a deterministic in-process scheduler. The driver supplies timeouts, retries and favorable recovery conditions. It observes committed responses on live leaders, with no separate client reply channel. Reads take a log entry. A request ID identifies a single logical operation throughout the experiment. Each run starts with fresh stores. There is no network listener, membership change, snapshot compaction or simulation of torn disk writes. The bounded campaign supports claims about these cases only.
