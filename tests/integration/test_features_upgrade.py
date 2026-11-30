"""Phase 4 DoD: the savepoint -> upgrade -> restore path of the window-features job (PLAN.md §8 rule 3).

v1 jar: bundles a feature set with two window features. It consumes the first half of the stay events, then
stops with a savepoint. v2 jar: a new artifact whose bundled definitions add a third window feature (what a
feature rollout looks like: config/features changes, a new jar is built). v2 starts from v1's savepoint and
consumes the second half. Passing means:
- the two carried-over windows equal a batch recomputation over ALL events: their keyed window, router and
  corrector state and the Kafka source offsets were restored (lost state or re-read offsets would show);
- the new window equals a batch recomputation over the events after the savepoint (it starts empty);
- the upgraded job's operator UIDs map v1 state without --allowNonRestoredState.
"""

from __future__ import annotations

import json
import shutil
import time
import uuid
import zipfile
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from pulse.common import topics
from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.features import definitions, windows
from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.sinks import generate_files
from pulse.generator.world import World
from pulse.replay import harness
from pulse.replay.files import replay
from tests.conftest import ANCHOR_MS

pytestmark = [pytest.mark.integration, pytest.mark.slow]
ROOT = Path(__file__).resolve().parents[2]
GENERATED = ROOT / "docs" / "_generated" / "phase4"
JAR = ROOT / "flink" / "jobs" / "features" / "build" / "libs" / "features-0.1.0.jar"
KEPT = ["hospital_interim_billed_1h", "admission_stay_session"]
NEW = {"name": "hospital_stay_events_1h", "version": 1, "source": "stay.events", "key": ["hospital_id"],
       "window": {"kind": "tumbling", "size": "1h"}, "value": "count", "allowed_lateness": "15m"}  # fmt: skip


def _jar(dst: Path, feature_yaml: str) -> Path:
    """A copy of the job jar whose bundled features/upgrade.yaml is ``feature_yaml``."""
    with zipfile.ZipFile(JAR) as src, zipfile.ZipFile(dst, "w", zipfile.ZIP_DEFLATED) as out:
        for item in src.infolist():
            if item.filename != "features/upgrade.yaml":
                out.writestr(item, src.read(item.filename))
        out.writestr("features/upgrade.yaml", feature_yaml)
    return dst


def _wait_consumed(group: str, topic: str, timeout_s: float = 300) -> None:
    t0 = time.monotonic()
    while harness.group_lag(group, topic) > 0:
        assert time.monotonic() - t0 < timeout_s, f"{group} did not consume {topic}"
        time.sleep(2)


def test_savepoint_upgrade_restore(tmp_path: Path) -> None:
    if not JAR.exists():
        pytest.skip(f"{JAR} missing (cd flink && ./gradlew :jobs:features:shadowJar)")
    data = tmp_path / "gen"
    p = load_profile("fast")
    p = p.model_copy(update={"messiness": p.messiness.model_copy(update={"outage_probability_per_hospital_day": 0.12})})
    generate_files(Engine(World(p, p.seed_default + 7, ANCHOR_MS), Window(0, 2, warm_days=3)), data)
    stays = pq.read_table(data / "stay.events.parquet")
    rows = stays.to_pylist()
    cut = sorted(r["_deliver_at"] for r in rows)[len(rows) // 2]
    halves = []
    for name, part in (("part1", [r for r in rows if r["_deliver_at"] < cut]),
                       ("part2", [r for r in rows if r["_deliver_at"] >= cut])):  # fmt: skip
        d = tmp_path / name
        d.mkdir()
        pq.write_table(pa.Table.from_pylist(part, schema=stays.schema), d / "stay.events.parquet")
        halves.append(d)

    core = yaml.safe_load((definitions.FEATURES_DIR / "core.yaml").read_text())
    # The run ends with stop-with-savepoint --drain (a final watermark fires every window). Flink drops that
    # watermark from a source output that idleness has marked idle (RecordWriterOutput.emitWatermark returns
    # while idle), so this test's definitions disable idleness for its two-minute run.
    core["watermarks"]["event"]["idle_after"] = "1h"
    v1 = dict(core, windows=[w for w in core["windows"] if w["name"] in KEPT])
    v2 = dict(core, windows=[*v1["windows"], NEW])
    jar1 = _jar(tmp_path / "features-upgrade-v1.jar", yaml.safe_dump(v1, sort_keys=False))
    jar2 = _jar(tmp_path / "features-upgrade-v2.jar", yaml.safe_dump(v2, sort_keys=False))

    cfg = profile()
    topics.apply(cfg["kafka"]["bootstrap"], replication=1)
    flink = harness.Flink()
    flink.cancel_all()
    harness.reset_topics(["stay.events", "features.updates", "stay.events.dlq"])
    rid = uuid.uuid4().hex[:6]
    group = f"flink-wf-upgrade-{rid}"
    args = ["--start-from", "earliest", "--checkpoint-ms", "2000", "--parallelism", "2", "--group", group,
            "--tx-prefix", f"wfu-{rid}", "--features-resource", "upgrade.yaml", "--valkey", "none"]  # fmt: skip
    entry = "io.pulse.flink.features.WindowFeaturesJob"

    job1 = flink.run(flink.upload(jar1), entry, [*args, "--windows", ",".join(KEPT)])
    flink.wait_running(job1)
    sent1 = replay(halves[0], streams=("stay.events",))
    _wait_consumed(group, "stay.events")
    harness.wait_quiet(["features.updates"], idle_s=10)
    part1_end = harness.partition_end_offsets("stay.events")
    savepoint = flink.savepoint(job1, f"file://{ROOT}/.data/flink/savepoints/upgrade-{rid}", cancel=True)

    job2 = flink.run(flink.upload(jar2), entry, [*args, "--windows", ",".join([*KEPT, NEW["name"]])], savepoint)
    flink.wait_running(job2)
    sent2 = replay(halves[1], streams=("stay.events",))
    _wait_consumed(group, "stay.events")
    harness.wait_quiet(["features.updates"], idle_s=10)
    final = flink.savepoint(job2, f"file://{ROOT}/.data/flink/savepoints/upgrade-{rid}-final", cancel=True,
                            drain=True)  # fmt: skip
    restored = flink.http.get(f"{flink.rest}/jobs/{job2}/checkpoints").json().get("latest", {}).get("restored", {})

    reg = RegistryClient(cfg["registry"]["url"])
    all_stays = harness.read_all("stay.events", AvroSerde(reg, "stay.events", load_schema("stay.events")).deserialize)
    upd = AvroSerde(reg, "features.updates", load_schema("features.updates"))
    updates = harness.read_all("features.updates", upd.deserialize)
    fs1 = definitions.load()
    fs2 = definitions.FeatureSet(**{**fs1.__dict__, "windows": (*fs1.windows, _windef(NEW))})
    after = [r for r in all_stays if r["_offset"] >= part1_end.get(r["_partition"], 0)]
    latest = windows.latest(updates)
    report: dict[str, Any] = {}
    for name, events in [(n, all_stays) for n in KEPT] + [(NEW["name"], after)]:
        w = fs2.window(name)
        expected = windows.batch(w, fs2, events)
        got = {k: (int(u["count"]), int(u["sum"])) for k, u in latest.items() if u["feature"] == name}
        report[name] = {"windows_batch": len(expected), "windows_flink": len(got),
                        "equal": expected == got,
                        "differences": len(set(expected.items()) ^ set(got.items()))}  # fmt: skip
    result = {
        "result": "PASS" if all(r["equal"] for r in report.values()) else "FAIL",
        "v1_jar": jar1.name, "v2_jar": jar2.name, "savepoint": savepoint, "final_savepoint": final,
        "restored_from": restored.get("external_path"), "events_part1": sent1["sent"], "events_part2": sent2["sent"],
        "windows": report,
    }  # fmt: skip
    GENERATED.mkdir(parents=True, exist_ok=True)
    (GENERATED / "savepoint-upgrade-restore.json").write_text(json.dumps(result, indent=2, default=str) + "\n")
    shutil.rmtree(tmp_path / "gen", ignore_errors=True)
    assert result["result"] == "PASS", json.dumps(report, indent=1)


def _windef(n: dict[str, Any]) -> definitions.WindowDef:
    return definitions.WindowDef(
        name=n["name"], version=n["version"], source=n["source"], key=tuple(n["key"]), kind=n["window"]["kind"],
        value=n["value"], allowed_lateness_ms=definitions.millis(n["allowed_lateness"]),
        size_ms=definitions.millis(n["window"]["size"]),
    )  # fmt: skip
