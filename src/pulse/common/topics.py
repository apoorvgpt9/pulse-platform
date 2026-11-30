"""Declarative topic management (config/topics.yaml)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from confluent_kafka.admin import AdminClient, ConfigResource, NewPartitions, NewTopic

TOPICS_FILE = Path(__file__).resolve().parents[3] / "config" / "topics.yaml"


def desired(replication: int | None = None) -> dict[str, dict[str, Any]]:
    spec = yaml.safe_load(TOPICS_FILE.read_text())
    d = spec["defaults"]
    out: dict[str, dict[str, Any]] = {}
    for name, t in spec["topics"].items():
        cfg = {str(k): str(v) for k, v in d["config"].items()}
        cfg["retention.ms"] = str(int(t["retention_hours"]) * 3_600_000) if int(t["retention_hours"]) >= 0 else "-1"
        cfg["cleanup.policy"] = str(t.get("cleanup", "delete"))
        rf = replication or int(d["replication"])
        cfg["min.insync.replicas"] = str(min(int(d["min_insync"]), max(rf - 1, 1)) if rf > 1 else 1)
        out[name] = {"partitions": int(t["partitions"]), "replication": rf, "config": cfg}
    return out


def apply(bootstrap: str, replication: int, extra: dict[str, Any] | None = None) -> dict[str, str]:
    admin = AdminClient({"bootstrap.servers": bootstrap, **(extra or {})})
    want = desired(replication)
    have = admin.list_topics(timeout=10).topics
    result: dict[str, str] = {}
    new = [NewTopic(n, num_partitions=s["partitions"], replication_factor=s["replication"], config=s["config"])
           for n, s in want.items() if n not in have]  # fmt: skip
    if new:
        for n, f in admin.create_topics(new).items():
            f.result()
            result[n] = "created"
    grow = [
        NewPartitions(n, s["partitions"])
        for n, s in want.items()
        if n in have and len(have[n].partitions) < s["partitions"]
    ]
    if grow:
        for n, f in admin.create_partitions(grow).items():
            f.result()
            result[n] = "partitions increased"
    for n, s in want.items():
        if n in have and n not in result:
            res = ConfigResource(ConfigResource.Type.TOPIC, n, set_config=s["config"])
            for f in admin.alter_configs([res]).values():  # full replacement of the managed keys
                f.result()
            result[n] = "configs aligned"
    return result
