import json
import tempfile
import unittest
from pathlib import Path

from quorumline.__main__ import render


class Timeline(unittest.TestCase):
    def test_trace_events_and_client_history_agree(self):
        with tempfile.TemporaryDirectory() as root:
            out = Path(root)
            render(dict(schedules=1, events=1, dropped=0, linearizable=1), 7, out)
            page = (out / "quorumline.html").read_text(encoding="utf-8")
            data, _ = json.JSONDecoder().raw_decode(page.split("const data=", 1)[1])
            self.assertEqual(data, json.loads((out / "traces.json").read_text()))
            for key in ("restart", "partition", "random"):
                tr = data["traces"][key]
                self.assertEqual(tr["events"], len(tr["frames"]))
                self.assertEqual(tr["frames"][-1]["completed"], len(tr["calls"]))
                for call in tr["calls"]:
                    self.assertLessEqual(call["start"], call["end"])
                    self.assertLessEqual(call["end"], tr["events"])
