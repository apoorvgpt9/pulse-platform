"""Run the Tier A streaming pipeline over a generated dataset, up to the topics a test or demo needs.

generated files -> Postgres (policy seed) + Debezium -> Kafka; requests, network status and stay events
replayed (paced) -> Flink temporal-policy job -> preauth.validated -> Flink request-features job (and
optionally the window-features job) -> preauth.enriched. Used by integration tests and the demos.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from pulse.common import topics
from pulse.common.config import profile
from pulse.replay import harness
from pulse.replay.files import load_policy_seed, replay

ROOT = Path(__file__).resolve().parents[3]
PIPELINE_TOPICS = ["preauth.requested", "provider.status", "policy.changes", "stay.events", "decisions",
                   "preauth.validated", "policy.corrections", "preauth.enriched", "features.updates",
                   "preauth.requested.dlq", "stay.events.dlq", "preauth.enriched.dlq", "reviewer.actions",
                   "sla.actions"]  # fmt: skip


def run_until_enriched(data: Path, *, speed: float | None = 1200.0, window_job: bool = False, cancel: bool = True,
                       streams: tuple[str, ...] = ("preauth.requested", "provider.status", "policy.changes",
                                                   "stay.events"),
                       before_replay: Callable[[str], None] | None = None,
                       job_args: tuple[str, ...] = (),
                       produce: Callable[[], dict[str, Any]] | None = None) -> dict[str, Any]:  # fmt: skip
    """``before_replay(run_id)`` runs once the jobs are up (e.g. start the decision service alongside);
    ``job_args`` are appended to every Flink job's arguments (e.g. ``--otlp-endpoint``); ``produce`` replaces the
    file replay with another source of traffic (a live generator window, `pulse.replay.live`). ``data`` must then
    hold the policy seed of that traffic's world."""
    cfg = profile()
    topics.apply(cfg["kafka"]["bootstrap"], replication=1)
    flink = harness.Flink()
    flink.cancel_all()
    rid = uuid.uuid4().hex[:6]
    harness.debezium_remove_all("policy-admin-cdc", "pulse_policy_slot")
    harness.reset_topics(PIPELINE_TOPICS)
    seed = load_policy_seed(data, cfg["postgres"]["policy_admin_dsn"])
    harness.debezium_register(ROOT / "infra" / "local" / "connect" / "debezium-policy.json",
                              name=f"policy-admin-cdc-{rid}", slot=f"pulse_policy_slot_{rid}")  # fmt: skip
    t0 = time.monotonic()
    while harness.end_offsets("policy.changes") < sum(seed.values()):
        if time.monotonic() - t0 > 600:
            raise TimeoutError("Debezium snapshot did not complete")
        time.sleep(2)
    common = ["--start-from", "earliest", "--checkpoint-ms", "5000", "--parallelism", "2", *job_args]
    jobs = {
        "temporal-policy": flink.submit("temporal-policy", "io.pulse.flink.policy.TemporalPolicyJob",
                                        [*common, "--group", f"flink-temporal-{rid}", "--tx-prefix", f"tp-{rid}",
                                         "--policy-wait-seconds", "20"]),
        "request-features": flink.submit("features", "io.pulse.flink.features.RequestFeaturesJob",
                                         [*common, "--group", f"flink-rf-{rid}"]),
    }  # fmt: skip
    if window_job:
        wf_args = [*common, "--group", f"flink-wf-{rid}", "--tx-prefix", f"wf-{rid}"]
        jobs["window-features"] = flink.submit("features", "io.pulse.flink.features.WindowFeaturesJob", wf_args)
    for j in jobs.values():
        flink.wait_running(j)
    while harness.group_lag(f"flink-temporal-{rid}", "policy.changes") > 0:
        if time.monotonic() - t0 > 900:
            raise TimeoutError("Flink did not absorb the policy snapshot")
        time.sleep(2)
    if before_replay is not None:
        before_replay(rid)
    t1 = time.monotonic()
    stats = produce() if produce is not None else replay(data, speed=speed, streams=streams)
    harness.wait_quiet(["preauth.validated", "preauth.enriched"], idle_s=15)
    out = {"rid": rid, "jobs": jobs, "replay": stats, "replay_seconds": round(time.monotonic() - t1, 1)}
    if cancel:
        flink.cancel_all()
    return out
