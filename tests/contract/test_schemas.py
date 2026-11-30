"""Stream contracts (PLAN.md Phase 2): schemas, topics and producers agree; no personal data in schemas."""

from __future__ import annotations

import json
import re
from pathlib import Path

import fastavro
import pytest
import yaml

from pulse.generator.engine import Engine, Window
from pulse.generator.world import World
from tests.conftest import ANCHOR_MS, tiny_profile

ROOT = Path(__file__).resolve().parents[2]
SCHEMAS = ROOT / "schemas" / "avro"
TOPICS = yaml.safe_load((ROOT / "config" / "topics.yaml").read_text())["topics"]
# Non-Avro topics declare their format in config/topics.yaml: Debezium's JSON envelope (ADR 0017),
# Kafka Connect's internal topics, and dead-letter topics (the original bytes plus reason headers).
NOT_AVRO = {t for t, spec in TOPICS.items() if spec.get("format", "avro") != "avro"}
PII_WORDS = re.compile(r"(^|_)(phone|mobile|email|e_mail|name|address|aadhaar|aadhar|pan|dob|birth)(_|$)")
# (record, field) pairs that match the PII pattern but are not personal data
NOT_PII = {("FeatureValue", "name"), ("LoggedFeature", "name"), ("Decision", "model_name")}


def _schema_topics() -> set[str]:
    return {p.name for p in SCHEMAS.iterdir() if p.is_dir()}


def _fields(schema: dict[str, object]) -> list[tuple[str, object]]:
    return [(name, typ) for _rec, name, typ in _fields_with_record(schema)]


def _fields_with_record(schema: dict[str, object]) -> list[tuple[str, str, object]]:
    out: list[tuple[str, str, object]] = []

    def walk(t: object) -> None:
        if isinstance(t, dict):
            if t.get("type") == "record":
                for f in t["fields"]:  # type: ignore[union-attr]
                    out.append((str(t["name"]), f["name"], f["type"]))
                    walk(f["type"])
            elif t.get("type") == "array":
                walk(t["items"])
        elif isinstance(t, list):
            for x in t:
                walk(x)

    walk(schema)
    return out


def test_every_avro_topic_has_a_schema_and_vice_versa() -> None:
    avro_topics = {t for t in TOPICS if t not in NOT_AVRO}
    assert avro_topics == _schema_topics()
    assert all(t in NOT_AVRO for t in TOPICS if t.endswith(".dlq")), "DLQs carry original bytes"


@pytest.mark.parametrize("topic", sorted(_schema_topics()))
def test_schema_is_valid_documented_and_contiguous(topic: str) -> None:
    files = sorted((SCHEMAS / topic).glob("v*.avsc"), key=lambda p: int(p.stem[1:]))
    assert [int(f.stem[1:]) for f in files] == list(range(1, len(files) + 1))
    for f in files:
        schema = json.loads(f.read_text())
        fastavro.parse_schema(schema)
        assert schema.get("doc"), f"{f} needs a record-level doc"
        for name, _ in _fields(schema):
            assert re.fullmatch(r"[a-z][a-z0-9_]*", name), f"{topic}: field {name} is not snake_case"


@pytest.mark.parametrize("topic", sorted(_schema_topics()))
def test_no_plaintext_personal_data_in_any_schema(topic: str) -> None:
    """ADR 0001 C2: only tokens cross the producer boundary. A PII-shaped field must be a *_token."""
    for f in (SCHEMAS / topic).glob("v*.avsc"):
        for record, name, _ in _fields_with_record(json.loads(f.read_text())):
            if PII_WORDS.search(name) and (record, name) not in NOT_PII:
                assert name.endswith("_token"), f"{topic}: {record}.{name} looks like personal data"


@pytest.mark.parametrize("topic", sorted(t for t in _schema_topics() if TOPICS[t].get("key") == "member_token"))
def test_member_keyed_topics_carry_the_key(topic: str) -> None:
    names = {n for n, _ in _fields(json.loads((SCHEMAS / topic / "v1.avsc").read_text()))}
    assert "member_token" in names


def test_generator_output_matches_the_source_schemas() -> None:
    """The producer side of the contract: every generated message validates against its topic's schema."""
    e = Engine(World(tiny_profile(), 5, ANCHOR_MS), Window(0, 1, warm_days=3))
    parsed = {t: fastavro.parse_schema(json.loads((SCHEMAS / t / "v1.avsc").read_text())) for t in _schema_topics()}
    seen: set[str] = set()
    for m in e.messages():
        if m.stream in NOT_AVRO:
            continue
        fastavro.validation.validate(m.value, parsed[m.stream], raise_errors=True, strict=True)
        seen.add(m.stream)
    assert {"preauth.requested", "stay.events"} <= seen
