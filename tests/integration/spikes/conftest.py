"""Shared helpers for the Phase 0 spikes. Each spike records its measured result in docs/_generated/spikes/."""

from __future__ import annotations

import json
import os
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka.admin import AdminClient, NewTopic

ROOT = Path(__file__).resolve().parents[3]
GENERATED = ROOT / "docs" / "_generated" / "spikes"
BOOTSTRAP = os.environ.get("PULSE_KAFKA_BOOTSTRAP", "localhost:9092")


@pytest.fixture
def bootstrap() -> str:
    return BOOTSTRAP


@pytest.fixture
def admin() -> AdminClient:
    a = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        a.list_topics(timeout=5)
    except Exception as exc:  # pragma: no cover - environment dependent
        pytest.skip(f"Kafka not reachable at {BOOTSTRAP}: {exc}")
    return a


@pytest.fixture
def fresh_topic(admin: AdminClient) -> Iterator[Callable[[str, int], str]]:
    created: list[str] = []

    def make(prefix: str, partitions: int = 3) -> str:
        name = f"{prefix}.{int(time.time() * 1000)}"
        admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])[name].result()
        created.append(name)
        return name

    yield make
    if created:
        for f in admin.delete_topics(created).values():
            f.result()


def record(spike: str, result: dict[str, Any]) -> None:
    """Write a spike's measured result (rule 6: no hand-written numbers in docs)."""
    GENERATED.mkdir(parents=True, exist_ok=True)
    result = {"spike": spike, "recorded_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **result}
    (GENERATED / f"{spike}.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
