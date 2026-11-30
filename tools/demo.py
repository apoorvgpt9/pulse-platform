#!/usr/bin/env python3
"""The acceptance demos as resumable stages (PLAN.md Phase 16): `make demo-fast` and `make demo`.

Each stage runs one acceptance test (B1-B7) with its own settings, captures its output, and records PASS or FAIL,
the duration and the git commit in docs/_generated/demo/summary.json (and summary.md). A stage's own evidence
(JSON, charts) is moved to docs/_generated/demo/<stage>/: the canonical evidence the documentation cites (for
example the 30-day B4) is restored afterwards, so a reduced demo run never overwrites it.

    tools/demo.py fast              # B3, B4 (2 days), B5, B7 at Tier A (< 15 min)
    tools/demo.py prepare           # train the bootstrap model if there is none (`make setup` runs it)
    tools/demo.py full              # every stage, each <= 90 minutes; resumable: PASS stages at this commit are skipped
    tools/demo.py full --stage b4   # one stage (always re-run)
    tools/demo.py list
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
GEN = ROOT / "docs" / "_generated"
OUT = GEN / "demo"
PY = sys.executable


@dataclass
class Stage:
    name: str
    title: str
    tier: str  # "A", "B" or "-" (a recorded cut)
    target: str = ""
    env: dict[str, str] = field(default_factory=dict)
    budget_min: int = 90
    processes: tuple[str, ...] = ()  # optional Tier A processes (disabled by default) the stage needs


STAGES = {
    s.name: s
    for s in [
        Stage("b1", "B1: fast decisions under load (10x dev peak, 10 min)", "A",
              "tests/acceptance/test_b1_load.py", budget_min=40, processes=("tempo",)),
        Stage("b3", "B3: windows equal batch recomputation", "A",
              "tests/integration/test_features.py::test_window_features_equal_batch_recomputation", budget_min=20),
        Stage("b4", "B4: online = offline, 30 days, Kappa backfill", "A", "tests/acceptance/test_b4_online_offline.py",
              {"PULSE_B4_DAYS": "30"}, budget_min=90),
        Stage("b5", "B5: schema evolution with no downtime (Tier A)", "A",
              "tests/acceptance/test_b5_schema_evolution.py", budget_min=20),
        Stage("b7", "B7: explain any decision + exact analytics", "A",
              "tests/acceptance/test_b7_explain.py", budget_min=30, processes=("clickhouse",)),
        Stage("b2", "B2: exactly once under chaos (kind)", "B", "tests/kind/test_b2_chaos.py", budget_min=60),
        Stage("b5-kind", "B5 at Tier B (kind)", "B", "tests/kind/test_b5_schema_evolution_kind.py", budget_min=30),
        Stage("b6", "B6: two-region failover", "-"),
    ]
}  # fmt: skip
# demo-fast: reduced settings, < 15 minutes at Tier A
FAST = [("b3", {}), ("b4", {"PULSE_B4_DAYS": "2"}), ("b5", {}), ("b7", {})]
FAST_KIND = [("b2", {"PULSE_B2_SPEED": "720"}), ("b5-kind", {})]
FULL = ["b1", "b3", "b4", "b5", "b7", "b2", "b5-kind", "b6"]


def git_head() -> str:
    r = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=False)
    return r.stdout.strip() or "unknown"


def tier_a_up() -> bool:
    r = subprocess.run([str(ROOT / "tools" / "local" / "wait-healthy.sh"), "5"], capture_output=True, check=False)
    return r.returncode == 0


def kind_up() -> bool:
    env_file = ROOT / ".data" / "kind" / "env"
    kubectl = ROOT / ".tools" / "kubectl" / "kubectl"
    if not env_file.exists() or not kubectl.exists():
        return False
    r = subprocess.run([str(kubectl), "get", "--raw", "/readyz"], capture_output=True, check=False, timeout=20,
                       env={**os.environ, "KUBECONFIG": str(ROOT / ".data" / "kubeconfig")})  # fmt: skip
    return r.returncode == 0


def ensure_model() -> None:
    """A fresh checkout has no model: train the deterministic bootstrap model (`pulse ml bootstrap`) first, as
    the decision service's `auto` source falls back to it when the MLflow registry has no champion."""
    check = ("from pulse.decision.model import ModelStore; from pulse.ml.config import model_config; "
             "import sys; sys.exit(0 if ModelStore().champion(str(model_config()['name'])) else 1)")  # fmt: skip
    if subprocess.run([PY, "-c", check], cwd=ROOT, check=False).returncode != 0:
        print("== no champion model yet: `pulse ml bootstrap` (deterministic training, a few minutes)", flush=True)
        subprocess.run([PY, "-m", "pulse.cli", "ml", "bootstrap"], cwd=ROOT, check=True)


# the canonical evidence of each demo (the full runs the documentation quotes)
EVIDENCE = [
    ("B1", "fast decisions under load", "A", ["b1/b1-latency.json"]),
    ("B2", "exactly once under chaos", "B", ["b2/b2-chaos.json"]),
    ("B3", "windows equal batch", "A", ["phase4/b3-windows-vs-batch.json"]),
    ("B4", "online = offline, 30 days", "A", ["b4/b4-online-offline.json"]),
    ("B5", "schema evolution, no downtime", "A, B",
     ["b5/b5-schema-evolution.json", "b5/b5-schema-evolution-kind.json"]),
    ("B6", "two-region failover", "cut", ["dr/validate.txt"]),
    ("B7", "explain any decision", "A", ["b7/b7-explain.json"]),
    ("stress", "the knee (Phase 13)", "A", ["stress/stress-knee.json"]),
    ("KEDA", "autoscaling on lag (Phase 13)", "B", ["kind/keda-autoscaling.json"]),
]  # fmt: skip


def write_index() -> None:
    """docs/_generated/demo/index.md: every demo's verdict, read from its evidence, and where the evidence is."""
    rows = ["# The demos and their evidence", "",
            "Generated by `tools/demo.py index` from the evidence files themselves (PLAN.md §13).", "",
            "| Demo | What | Tier | Result | Evidence |", "|---|---|---|---|---|"]  # fmt: skip
    for key, what, tier, files in EVIDENCE:
        results = []
        for rel in files:
            f = GEN / rel
            if not f.exists():
                results.append("not run")
            elif f.suffix == ".json":
                data = json.loads(f.read_text())
                results.append(str(data.get("result", "?")) if isinstance(data, dict) else "?")
            else:
                results.append("validated (dry run)" if "server dry run" in f.read_text() else "?")
        links = ", ".join(f"[`{rel}`](../{rel})" for rel in files)
        rows.append(f"| {key} | {what} | {tier} | {' / '.join(results)} | {links} |")
    rows += ["", "Demo runs (`make demo-fast`, `make demo`): [summary.md](summary.md); each stage's own evidence "
             "is in `docs/_generated/demo/<stage>/`."]  # fmt: skip
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "index.md").write_text("\n".join(rows) + "\n")


def load_summary() -> dict[str, dict[str, object]]:
    f = OUT / "summary.json"
    return json.loads(f.read_text()) if f.exists() else {}


def save_summary(summary: dict[str, dict[str, object]]) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    lines = ["# Demo runs (tools/demo.py)", "", "| Stage | Result | Minutes | Commit | Settings | Evidence |",
             "|---|---|---|---|---|---|"]  # fmt: skip
    lines.extend(f"| {r['title']} | **{r['result']}** | {r['minutes']} | {r['commit']} | {r['settings']} | "
                 f"`{r['evidence']}` |" for r in summary.values())  # fmt: skip
    (OUT / "summary.md").write_text("\n".join(lines) + "\n")


def _snapshot() -> Path:
    tmp = Path(tempfile.mkdtemp(prefix="pulse-demo-"))
    shutil.copytree(GEN, tmp / "gen", ignore=shutil.ignore_patterns("demo"))
    return tmp


def _collect_and_restore(snapshot: Path, stage: str) -> list[str]:
    """Move what the stage wrote into demo/<stage>/ and put the canonical evidence back."""
    dest = OUT / stage
    if dest.exists():
        shutil.rmtree(dest)
    moved = []
    for f in GEN.rglob("*"):
        if f.is_dir() or OUT in f.parents:
            continue
        rel = f.relative_to(GEN)
        before = snapshot / "gen" / rel
        if not before.exists() or before.read_bytes() != f.read_bytes():
            (dest / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(f, dest / rel)
            moved.append(str(rel))
            if before.exists():
                shutil.copy2(before, f)
            else:
                f.unlink()
    shutil.rmtree(snapshot)
    return moved


def run_stage(name: str, extra_env: dict[str, str], mode: str) -> dict[str, object]:
    st = STAGES[name]
    started = time.time()
    if st.tier == "-":
        result = {"title": st.title, "result": "CUT", "minutes": 0, "commit": git_head(), "settings": "-",
                  "evidence": "docs/STATUS.md (Cuts), infra/dr/, docs/_generated/dr/validate.txt"}  # fmt: skip
        print(f"== {st.title}: a recorded cut (docs/STATUS.md); design validated by `make dr-validate`")
        return result
    pc = ROOT / ".tools" / "process-compose" / "process-compose"
    for proc in st.processes:  # start what the stage needs, then wait until every started process is ready
        subprocess.run([str(pc), "process", "start", proc], cwd=ROOT, capture_output=True, check=False)
    if st.processes:
        subprocess.run([str(ROOT / "tools" / "local" / "wait-healthy.sh"), "300"], cwd=ROOT, check=False)
    env = {**os.environ, **st.env, **extra_env, "PYTHONFAULTHANDLER": "1"}
    settings = ", ".join(f"{k}={v}" for k, v in {**st.env, **extra_env}.items()) or "default"
    print(f"== {st.title} [{mode}; {settings}]", flush=True)
    snap = _snapshot()
    log = OUT / f"{name}.log"
    OUT.mkdir(parents=True, exist_ok=True)
    with log.open("w") as fh:
        cmd = [PY, "-m", "pytest", "-q", st.target, "-p", "no:cacheprovider"]
        rc = subprocess.run(cmd, cwd=ROOT, env=env, stdout=fh, stderr=subprocess.STDOUT, check=False,
                            timeout=st.budget_min * 60 + 600).returncode  # fmt: skip
    moved = _collect_and_restore(snap, name)
    minutes = round((time.time() - started) / 60, 1)
    tail = log.read_text().splitlines()[-1:] if log.exists() else [""]
    skipped = " skipped" in tail[0] or "no tests ran" in tail[0]
    # a skipped test is not a pass: B7 skips without ClickHouse, which would otherwise look green
    verdict = "SKIPPED" if rc == 0 and skipped else ("PASS" if rc == 0 else "FAIL")
    result = {"title": st.title, "result": verdict, "minutes": minutes, "commit": git_head(),
              "settings": settings, "mode": mode, "evidence": f"docs/_generated/demo/{name}/",
              "files": moved, "log": f"docs/_generated/demo/{name}.log"}  # fmt: skip
    print(f"   {result['result']} in {minutes} min; evidence in docs/_generated/demo/{name}/", flush=True)
    return result


def simple_mode(mode: str) -> int:
    """The modes that run no stage: list the stages, prepare a fresh checkout, or rewrite the evidence index."""
    if mode == "list":
        for s in STAGES.values():
            print(f"{s.name:8s} tier {s.tier}  <= {s.budget_min} min  {s.title}")
    elif mode == "prepare":
        ensure_model()
    else:
        write_index()
        print(f"wrote {OUT / 'index.md'}")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["fast", "full", "list", "index", "prepare"])
    ap.add_argument("--stage", action="append", help="run only these stages (full mode)")
    args = ap.parse_args()
    if args.mode in ("list", "prepare", "index"):
        return simple_mode(args.mode)
    summary = load_summary()
    a_up, b_up = tier_a_up(), kind_up()
    if args.mode == "fast":
        plan = list(FAST) if a_up else []
        if not a_up:
            print("Tier A is not running: `make local-up` first (demo-fast's Tier A stages need it)")
            return 2
        if b_up:
            print("kind is up as well: Tier A and Tier B do not fit in memory together (ADR 0006); "
                  "the Tier B stages run in `make demo` when only kind is up")  # fmt: skip
        t0 = time.time()
        ensure_model()
        for name, env in plan:
            summary[f"fast:{name}"] = run_stage(name, env, "fast")
            save_summary(summary)
        total = round((time.time() - t0) / 60, 1)
        write_index()
        print(f"demo-fast: {total} min")
        return 0 if all(summary[f"fast:{n}"]["result"] == "PASS" for n, _e in plan) else 1  # SKIPPED fails too
    names = args.stage or FULL
    failed = False
    for name in names:
        st = STAGES[name]
        prev = summary.get(name)
        if not args.stage and prev and prev["result"] in ("PASS", "CUT") and prev["commit"] == git_head():
            print(f"== {st.title}: PASS at {prev['commit']} already (resume)")
            continue
        if st.tier == "A" and not a_up:
            print(f"== {st.title}: skipped, Tier A is not running")
            continue
        if st.tier == "B" and not b_up:
            print(f"== {st.title}: skipped, the kind cluster is not up")
            continue
        if st.tier == "A":
            ensure_model()
        summary[name] = run_stage(name, {}, "full")
        save_summary(summary)
        failed |= summary[name]["result"] in ("FAIL", "SKIPPED")
    write_index()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
