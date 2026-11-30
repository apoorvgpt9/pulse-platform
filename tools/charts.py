#!/usr/bin/env python3
"""Build every chart in docs/_generated/charts/ from captured run outputs (PLAN.md rule 6).

tools/charts.py            # all charts whose inputs exist
tools/charts.py generator  # one chart
"""

from __future__ import annotations

import json
import sys
from collections.abc import Callable
from pathlib import Path

from pulse.observability import charts as c

GEN = Path(__file__).resolve().parent.parent / "docs" / "_generated"


def generator() -> Path | None:
    rep = GEN / "generator" / "kafka-dev-10x-peak.json"
    rates = GEN / "generator" / "rates-dev.json"
    if not rep.exists() or not rates.exists():
        return None
    r = json.loads(rep.read_text())
    target = json.loads(rates.read_text())
    tl = r["timeline_per_second"][:-1]  # the last second is partial
    xs = list(range(len(tl)))
    goal = target["preauth_per_s"]["10x_peak"] + target["stay_events_per_s"]["10x_peak"]
    mean = sum(tl) / len(tl)
    fig, ax = c.figure(
        f"Generator output at 10x the dev peak: {mean:,.0f} msg/s ({mean / goal:.1%} of nominal)",
        f"messages handed to Kafka per second; {r['minutes']:.0f}-minute live run, dev profile, seed {r['seed']}; "
        f"producer p99 behind schedule {r['behind_schedule_p99_ms']} ms",
    )
    c.line(ax, xs, tl, slot=0, label="sent per second")
    ax.set_ylim(0, max(*tl, goal) * 1.25)
    c.reference(ax, goal, f"nominal 10x peak: {goal:,.0f} msg/s (pre-auth + stay events)")
    c.legend(ax)
    ax.set_xlabel("seconds since start")
    ax.set_ylabel("messages per second")
    return c.save(fig, "generator-10x-dev-peak")


CHARTS: dict[str, Callable[[], Path | None]] = {"generator": generator}


def main() -> None:
    names = sys.argv[1:] or list(CHARTS)
    for n in names:
        out = CHARTS[n]()
        print(f"{n}: {out if out else 'inputs missing, skipped'}")


if __name__ == "__main__":
    main()
