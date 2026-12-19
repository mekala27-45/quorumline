"""One replica. Transport, timing and crash scheduling are external to this module."""
from __future__ import annotations

import json
import sqlite3
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass(frozen=True)
class Command:
    request: str
    op: str
    key: str
    value: str | None = None
    expected: str | None = None

    def __post_init__(self):
        if not all(isinstance(v, str) and 0 < len(v) <= 100 for v in (self.request, self.key)):
            raise ValueError("request and key require 1 to 100 characters")
        if self.op not in ("put", "get", "cas"):
            raise ValueError("unknown operation")
        if self.op == "get" and self.value is not None:
            raise ValueError("a read has no value argument")
        if self.op != "get" and not isinstance(self.value, str):
            raise ValueError("a write requires a string")
        if self.expected is not None and (self.op != "cas" or not isinstance(self.expected, str)):
            raise ValueError("only cas accepts a string expectation")


@dataclass(frozen=True)
class Entry:
    term: int
    cmd: Command | None = None


@dataclass(frozen=True)
class Message:
    src: int
    dst: int
    term: int
    kind: str
    args: tuple


class Disk:
    """Replace a small log and its hard state atomically before any reply."""

    def __init__(self, path: Path, node: int, size: int):
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE IF NOT EXISTS state(id INTEGER PRIMARY KEY, body TEXT)")
        self.identity = [node, size]

    def read(self):
        row = self.db.execute("SELECT body FROM state WHERE id=1").fetchone()
        if not row:
            return 0, None, 0, [Entry(0)]
        identity, term, vote, index, rows = json.loads(row[0])
        if identity != self.identity:
            raise ValueError("replica or cluster size mismatch")
        log = [Entry(t, Command(**c) if c else None) for t, c in rows]
        if not log or log[0] != Entry(0) or not (0 <= index < len(log)):
            raise ValueError("invalid durable prefix")
        return term, vote, index, log

    def save(self, node):
        rows = [(e.term, asdict(e.cmd) if e.cmd else None) for e in node.log]
        body = json.dumps([self.identity, node.term, node.vote, node.commit, rows])
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO state VALUES(1, ?)", (body,))

    def close(self):
        self.db.close()


class Node:
    def __init__(self, i, size, disk):
        self.i, self.size, self.disk = i, size, disk
        self.term, self.vote, self.commit, self.log = disk.read()
        self.role, self.votes = "follower", set()
        self.match, self.next = {}, {}
        self.peers = [j for j in range(size) if j != i]
        self.values, self.done = {}, {}
        self.applied = 0
        self.apply()

    def apply(self):
        while self.applied < self.commit:
            self.applied += 1
            cmd = self.log[self.applied].cmd
            if cmd is None or cmd.request in self.done:
                continue
            old = self.values.get(cmd.key)
            ok = cmd.op != "cas" or old == cmd.expected
            if ok and cmd.op != "get":
                self.values[cmd.key] = cmd.value
            self.done[cmd.request] = (cmd, (ok, old))

    def message(self, dst, kind, *args):
        return Message(self.i, dst, self.term, kind, args)

    def campaign(self):
        self.term += 1
        self.role, self.vote, self.votes = "candidate", self.i, {self.i}
        self.disk.save(self)
        return [self.message(j, "vote?", self.log[-1].term, len(self.log)) for j in self.peers]

    def append(self, peer):
        prev = self.next[peer] - 1
        return self.message(peer, "append", prev, self.log[prev].term,
                            tuple(self.log[prev + 1:]), self.commit)

    def broadcast(self):
        return [self.append(j) for j in self.peers] if self.role == "leader" else []

    def propose(self, cmd):
        if self.role != "leader":
            raise ValueError("replica is not a leader")
        if any(e.cmd and e.cmd.request == cmd.request and e.cmd != cmd for e in self.log):
            raise ValueError("request id already used for another command")
        if not any(e.cmd == cmd for e in self.log):
            self.log.append(Entry(self.term, cmd))
            self.disk.save(self)
        return self.broadcast()

    def receive(self, msg):
        if msg.dst != self.i or msg.src not in self.peers:
            raise ValueError("invalid destination or sender")
        if msg.term > self.term:
            self.term, self.vote, self.role = msg.term, None, "follower"
            self.disk.save(self)
        j = msg.src
        if msg.kind == "vote?":
            fresh = msg.args >= (self.log[-1].term, len(self.log))
            ok = msg.term == self.term and self.vote in (None, j) and fresh
            if ok and self.vote is None:
                self.vote = j
                self.disk.save(self)
            return [self.message(j, "vote", ok)]
        if msg.kind == "append":
            prev, term, entries, committed = msg.args
            current = msg.term == self.term
            if current:
                self.role = "follower"
            if not current or prev >= len(self.log) or self.log[prev].term != term:
                return [self.message(j, "ack", False, prev)]
            end = prev + len(entries)
            changed = False
            for k, entry in enumerate(entries, prev + 1):
                if k < len(self.log) and self.log[k] != entry:
                    if k <= self.commit:
                        raise AssertionError("committed entry overwritten")
                    del self.log[k:]
                if k == len(self.log):
                    self.log.append(entry)
                    changed = True
            # An old heartbeat cannot commit a longer, unverified tail.
            limit = min(committed, end)
            if limit > self.commit:
                self.commit = limit
                changed = True
            if changed:
                self.disk.save(self)
                self.apply()
            return [self.message(j, "ack", True, end)]
        if msg.term != self.term:
            return []
        if msg.kind == "vote" and self.role == "candidate" and msg.args[0]:
            self.votes.add(j)
            if len(self.votes) > self.size // 2:
                self.role = "leader"
                self.next = {k: len(self.log) for k in self.peers}
                self.match = {k: 0 for k in self.peers}
                # A current-term barrier allows the old prefix to commit safely.
                self.log.append(Entry(self.term))
                self.disk.save(self)
                return self.broadcast()
        if msg.kind == "ack" and self.role == "leader":
            ok, last = msg.args
            if not ok:
                if last == self.next[j] - 1 and self.next[j] > self.match[j] + 1:
                    self.next[j] -= 1
                    return [self.append(j)]
                return []
            self.match[j] = max(self.match[j], last)
            self.next[j] = max(self.next[j], last + 1)
            offsets = sorted([len(self.log) - 1, *self.match.values()], reverse=True)
            index = offsets[self.size // 2]
            if index > self.commit and self.log[index].term == self.term:
                self.commit = index
                self.disk.save(self)
                self.apply()
                return self.broadcast()
        return []
