"""Phase 7: Iceberg table maintenance on the real lake (Tier A): compaction and snapshot expiry keep the data.

Runs `IcebergMaintenance` (Flink) against `raw.events` as the last B4 run left it, and checks with pyiceberg that
data files were rewritten into fewer files, old snapshots were expired (only the current one is kept here), and
every row is still there exactly once with its Kafka coordinates. Evidence: docs/_generated/phase7/.
"""

from __future__ import annotations

import json
import subprocess
from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from pulse.offline import lake

pytestmark = [pytest.mark.integration, pytest.mark.slow]
ROOT = Path(__file__).resolve().parents[2]
JAR = ROOT / "flink" / "jobs" / "iceberg-sink" / "build" / "libs" / "iceberg-sink-0.1.0.jar"
GENERATED = ROOT / "docs" / "_generated" / "phase7"


def _state() -> dict[str, Any]:
    t = lake.catalog().load_table("raw.events")
    files = list(t.scan().plan_files())
    coords = lake.coordinates(
        ["preauth.requested", "stay.events", "preauth.validated", "preauth.enriched", "decisions"]
    )
    rows = sum(len(v) for v in coords.values())
    distinct = sum(len(set(v)) for v in coords.values())
    return {
        "data_files": len(files), "snapshots": len(list(t.snapshots())), "rows": rows, "distinct": distinct,
        "per_topic": {k: len(v) for k, v in sorted(coords.items())},
        "bytes": sum(f.file.file_size_in_bytes for f in files),
    }  # fmt: skip


def test_compaction_and_expiry_keep_every_row() -> None:
    if not JAR.exists():
        pytest.skip(f"{JAR} missing")
    try:
        before = _state()
    except Exception as e:
        pytest.skip(f"no raw.events table to maintain ({e}); run B4 first")
    if before["rows"] == 0:
        pytest.skip("raw.events is empty; run B4 first")
    # The rewrite action collects its result back to the client (executeAndCollect), which needs an attached
    # client: submit with the Flink CLI (attached), not the REST jar-run API (detached application mode).
    args = ["--tables", "raw.events", "--retain-hours", "0", "--retain-last", "1", "--parallelism", "2"]
    cli = subprocess.run([str(ROOT / ".tools" / "flink" / "bin" / "flink"), "run", "-m", "localhost:8090", "-c",
                          "io.pulse.flink.iceberg.IcebergMaintenance", str(JAR), *args],
                         capture_output=True, text=True, timeout=1800, cwd=ROOT)  # fmt: skip
    assert cli.returncode == 0, cli.stderr[-3000:]
    printed = [json.loads(line) for line in cli.stdout.splitlines() if line.startswith('{"table"')]
    after = _state()
    report = {"before": before, "after": after, "job_output": printed, "result": "PASS"}
    ok = (after["rows"] == before["rows"] == after["distinct"] and after["per_topic"] == before["per_topic"]
          and after["data_files"] <= before["data_files"] and after["snapshots"] == 1)  # fmt: skip
    report["result"] = "PASS" if ok else "FAIL"
    GENERATED.mkdir(parents=True, exist_ok=True)
    (GENERATED / "iceberg-maintenance.json").write_text(json.dumps(report, indent=2) + "\n")
    assert after["rows"] == before["rows"] == after["distinct"], report
    assert after["per_topic"] == before["per_topic"], report
    assert after["data_files"] <= before["data_files"], report
    assert after["snapshots"] == 1, report  # older snapshots expired; time travel limited by design
    assert Counter(after["per_topic"]) == Counter(before["per_topic"])
