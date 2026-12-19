import argparse
import json
from pathlib import Path

from .scenarios import campaign, run


def main():
    p = argparse.ArgumentParser(description="Exercise a fixed Raft cluster under scheduled faults.")
    p.add_argument("--schedules", type=int, default=10)
    p.add_argument("--seed", type=int, default=7, help="seed for the interactive trace")
    p.add_argument("--out", type=Path, default=Path("out"))
    a = p.parse_args()
    if not 1 <= a.schedules <= 10000:
        p.error("schedules must be in [1, 10000]")
    render(campaign(a.schedules), a.seed, a.out)


def render(stats, seed, out):
    traces = {mode: run(seed, mode, 5 if mode == "random" else 3, True)
              for mode in ("partition", "restart", "random")}
    out.mkdir(parents=True, exist_ok=True)
    payload = dict(stats=stats, traces=traces)
    data = json.dumps(payload, separators=(",", ":"))
    (out / "traces.json").write_text(data + "\n", encoding="utf-8")
    template = Path(__file__).with_name("report.html").read_text(encoding="utf-8")
    html = template.replace("__DATA__", data.replace("<", "\\u003c"))
    (out / "quorumline.html").write_text(html, encoding="utf-8")
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
