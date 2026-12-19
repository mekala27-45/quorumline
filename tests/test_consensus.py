import tempfile
import unittest

from quorumline.check import Monitor, witness
from quorumline.cluster import Cluster
from quorumline.node import Command, Entry, Message
from quorumline.scenarios import campaign, run


class Replication(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.c = Cluster(tmp.name)
        self.addCleanup(self.c.close)
        self.c.elect(0)
        self.c.drain()

    def test_duplicate_request_survives_full_restart(self):
        c = self.c
        cmd = Command("add", "cas", "x", "first")
        c.submit(0, cmd)
        c.drain()
        for i in range(3):
            c.crash(i)
        for i in range(3):
            c.restart(i)
        c.elect(1)
        c.drain()
        c.submit(1, cmd)
        c.drain()
        self.assertEqual(c.live(1).done["add"][1], (True, None))
        self.assertEqual(sum(e.cmd == cmd for e in c.live(1).log), 1)
        with self.assertRaises(ValueError):
            c.submit(1, Command("add", "get", "x"))

    def test_no_reply_for_minority_read_or_write(self):
        c = self.c
        c.partition(0, 1, 1)
        c.submit(0, Command("a", "put", "x", "unsafe"))
        c.submit(0, Command("b", "get", "x"))
        c.drain()
        self.assertTrue(all(x["end"] is None for x in c.history.values()))
        self.assertEqual(c.live(0).values, {})

    def test_term_and_vote_survive_restart(self):
        c = self.c
        n = c.live(2)
        term = n.term + 1
        args = (n.log[-1].term, len(n.log))
        self.assertTrue(n.receive(Message(0, 2, term, "vote?", args))[0].args[0])
        c.crash(2)
        c.restart(2)
        self.assertFalse(c.live(2).receive(Message(1, 2, term, "vote?", args))[0].args[0])

    def test_outdated_candidate_denied(self):
        n = self.c.live(1)
        self.assertFalse(n.receive(Message(2, 1, n.term+1, "vote?", (0, 1)))[0].args[0])

    def test_stale_ack_does_not_commit(self):
        c = self.c
        c.submit(0, Command("x", "put", "k", "a"))
        n = c.live(0)
        n.receive(Message(1, 0, n.term-1, "ack", (True, 2)))
        self.assertEqual(n.commit, 1)

    def test_duplicate_votes_cannot_make_five_node_majority(self):
        with tempfile.TemporaryDirectory() as tmp, Cluster(tmp, 5) as c:
            c.elect(0)
            c.step()
            c.step(-1, duplicate=True)
            c.step(-1)
            self.assertEqual(c.live(0).role, "candidate")

    def test_short_append_does_not_commit_unverified_suffix(self):
        n = self.c.live(2)
        n.log.append(Entry(n.term, Command("a", "put", "x", "old")))
        n.receive(Message(1, 2, n.term + 1, "append", (1, n.log[1].term, (), 2)))
        self.assertEqual(n.commit, 1)
        self.assertNotIn("x", n.values)

    def test_divergence_alarm(self):
        c = self.c
        c.live(1).log[1] = Entry(1, Command("bad", "get", "x"))
        with self.assertRaises(AssertionError):
            Monitor().check(c.nodes)

    def test_no_proposal_to_follower(self):
        with self.assertRaises(ValueError):
            self.c.submit(2, Command("r", "get", "k"))

    def test_competing_claimants(self):
        for mode, winner in (("partition", "east"), ("restart", "west")):
            for size in (3, 5):
                row = run(1, mode, size)
                self.assertEqual(row["state"]["owner"], winner)
                self.assertEqual(sum(h["result"][0] for h in row["calls"]
                                     if h["cmd"]["op"] == "cas"), 1)


class IndependentCheck(unittest.TestCase):
    def test_stale_read_rejected_unless_overlapping(self):
        a = dict(start=1, end=3, cmd=Command("a", "put", "k", "v"), result=(True, None))
        b = dict(start=4, end=5, cmd=Command("b", "get", "k"), result=(True, None))
        self.assertIsNone(witness([a, b]))
        b["start"] = 2
        self.assertEqual(witness([a, b]), ("b", "a"))

    def test_pending_write_may_explain_read(self):
        a = dict(start=1, end=None, cmd=Command("a", "put", "k", "v"))
        b = dict(start=4, end=5, cmd=Command("b", "get", "k"), result=(True, "v"))
        self.assertEqual(witness([a, b]), ("a", "b"))
        self.assertIsNone(witness([b]))

    def test_invalid_workload(self):
        with self.assertRaises(ValueError):
            Command("", "put", "x", "y")
        with self.assertRaises(ValueError):
            campaign(0)
        with self.assertRaises(ValueError):
            witness([{}] * 17)

    def test_seeded_reproduction(self):
        self.assertEqual(run(17), run(17))
        self.assertEqual(campaign(3)["linearizable"], 3)
