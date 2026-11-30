"""The decision service: preauth.enriched -> rules + model -> decisions, effectively once (ADR 0008).

One batch is one unit of work:

1. poll a batch of enriched requests (read_committed);
2. in ONE Postgres transaction, for each request: if this input offset already has a stored decision
   (the batch is being re-processed after a crash), take the stored bytes; if the request already has a
   decision from a different offset (an at-least-once duplicate upstream), emit nothing; otherwise decide,
   and insert the decision, its explanation and its outbox row (idempotent keys);
3. in ONE Kafka transaction: produce the decisions and commit the input offsets
   (``send_offsets_to_transaction``);
4. mark the decisions published.

A crash before 2 commits redoes everything; between 2 and 3 the batch is re-read and the stored decisions are
re-emitted byte for byte (their first transaction never committed, because the offsets would have committed
with it); after 3 the offsets are committed and the batch is never re-read. A deliberate replay (offsets
reset) finds the decisions published and emits nothing. Crash points can be injected for tests through
``PULSE_CRASH_AT=<point>:<n>`` (exit on the n-th time the point is reached).
"""

from __future__ import annotations

import os
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

import structlog
from confluent_kafka import Consumer, KafkaException, Message, Producer, TopicPartition

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.common.kafka import consumer_config, producer_config
from pulse.decision import rules as rules_mod
from pulse.decision.model import SCORER_VERSION, ModelStore, Scorer
from pulse.decision.store import DecisionStore

log = structlog.get_logger("pulse.decision")
INPUT = "preauth.enriched"
OUTPUT = "decisions"
SLA_MS = {"INITIAL": 60 * 60_000, "ENHANCEMENT": 60 * 60_000, "DISCHARGE": 180 * 60_000}  # PLAN.md §4.2


class CrashPlan:
    """Test hook: ``PULSE_CRASH_AT=after_pg_commit:3`` exits the process the 3rd time that point is reached."""

    def __init__(self, spec: str | None) -> None:
        self.point, self.left = None, 0
        if spec:
            p, _, n = spec.partition(":")
            self.point, self.left = p, int(n or 1)

    def hit(self, point: str) -> None:
        if point == self.point:
            self.left -= 1
            if self.left <= 0:
                log.warning("crash injected", point=point)
                os._exit(137)


@dataclass
class Stats:
    batches: int = 0
    decided: int = 0
    reemitted: int = 0
    duplicates_skipped: int = 0
    replay_skipped: int = 0
    reconciled: int = 0
    outcomes: dict[str, int] = field(default_factory=dict)


class DecisionService:
    def __init__(self, instance: str = "0", group: str = "decision-service", crash: CrashPlan | None = None,
                 model_source: str = "auto") -> None:  # fmt: skip
        cfg = profile()
        reg = RegistryClient(cfg["registry"]["url"])
        self.enriched = AvroSerde(reg, INPUT, load_schema(INPUT))
        self.validated = AvroSerde(reg, "preauth.validated", load_schema("preauth.validated"))
        self.out = AvroSerde(reg, OUTPUT, load_schema(OUTPUT))
        self.rules = rules_mod.load()
        self.scorer, self.challenger = load_models(model_source)
        self.db = DecisionStore(cfg["postgres"]["pulse_dsn"])
        # static membership: a restarted instance takes over its partitions at once instead of waiting for
        # the crashed member's session to expire (KIP-345)
        self.consumer = Consumer(
            consumer_config(
                group,
                f"decision-service-{instance}",
                **{"max.poll.interval.ms": 60_000, "session.timeout.ms": 10_000,
                   "group.instance.id": f"decision-service-{instance}"},
            )
        )  # fmt: skip
        self.producer = Producer(producer_config(f"decision-service-{instance}", f"decision-service-{instance}",
                                                 **{"transaction.timeout.ms": 10_000, "linger.ms": 1}))  # fmt: skip
        self.crash = crash or CrashPlan(os.environ.get("PULSE_CRASH_AT"))
        self.stats = Stats()

    # ------------------------------------------------------------------ the decision itself
    def decide(self, rec: dict[str, Any], msg: Message) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        v = self.validated.deserialize(rec["validated"])
        ro = rules_mod.evaluate(self.rules, v)
        vector = {f["name"]: f["value"] for f in rec["features"]}
        score: float | None = None
        challenger_score: float | None = None
        top: list[tuple[str, float]] = []
        reasons: list[str]
        if ro.eligibility != "ELIGIBLE":
            outcome, reasons, decided_by = "REJECT", [ro.eligibility], "RULES"  # rules alone may reject
        else:
            score, top = self.scorer.score(vector)
            if self.challenger is not None:  # shadow: logged for comparison, never decides
                challenger_score, _ = self.challenger.score(vector)
            decided_by = "RULES_AND_MODEL"
            reasons = list(ro.pend_reasons)
            if score >= self.rules.pend_at_or_above:
                reasons.append("ML_HIGH_RISK")  # the model can only send a case to a human (ADR 0028)
            outcome = "PEND" if reasons else "APPROVE"
            if outcome == "APPROVE":
                reasons = ["AUTO_APPROVED"]
        now = int(time.time() * 1000)
        request_ingest = int(v["ingest_time"])
        rid = str(rec["request_id"])
        d: dict[str, Any] = {
            "decision_id": f"D-{rid}-0", "request_id": rid, "decision_version": 0,
            "member_token": rec["member_token"], "hospital_id": rec["hospital_id"], "policy_id": v["policy_id"],
            "request_type": v["request_type"], "outcome": outcome, "is_final": outcome != "PEND",
            "approved_amount_paise": ro.approved_amount_paise if outcome == "APPROVE" else None,
            "reason_codes": reasons, "decided_by": decided_by, "rules_fired": ro.results,
            "fraud_score": score, "model_name": self.scorer.meta.name if score is not None else None,
            "model_version": self.scorer.meta.version if score is not None else None,
            "model_sha256": self.scorer.meta.sha256 if score is not None else None,
            "scorer_version": SCORER_VERSION if score is not None else None,
            "feature_set": rec["feature_set"],
            "features": [{"name": f["name"], "version": f["version"], "value": f["value"]} for f in rec["features"]],
            "shap_top": [{"feature": n, "contribution": c} for n, c in top],
            "challenger_score": challenger_score,
            "challenger_version": self.challenger.meta.version if challenger_score is not None and self.challenger
            else None, "flags": [],
            "input_topic": msg.topic(), "input_partition": msg.partition(), "input_offset": msg.offset(),
            "request_event_time": int(rec["event_time"]), "request_ingest_time": request_ingest, "decided_at": now,
            "sla_deadline": request_ingest + SLA_MS.get(str(v["request_type"]), SLA_MS["INITIAL"]),
            "trace_id": rec["trace_id"],
        }  # fmt: skip
        explanation = {
            "request_id": rid, "trace_id": rec["trace_id"], "rules_version": self.rules.id,
            "feature_set": rec["feature_set"], "features": d["features"], "rules_fired": ro.results,
            "fraud_score": score, "model": None if score is None else
            {"name": d["model_name"], "version": d["model_version"], "sha256": d["model_sha256"]},
            "shap_top": d["shap_top"], "late_visibility_exceptions": rec["late_visibility_exceptions"],
            "input": {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset()},
            "validated": {"topic_partition": v["source_partition"], "source_offset": v["source_offset"],
                          "revision": v["revision"]},
        }  # fmt: skip
        outbox = {
            "notification_id": f"N-{rid}-0", "request_id": rid, "hospital_id": rec["hospital_id"],
            "outcome": outcome, "approved_amount_paise": d["approved_amount_paise"], "reason_codes": reasons,
            "decided_at": now,
        }  # fmt: skip
        return d, explanation, outbox

    # ------------------------------------------------------------------ one batch, effectively once
    def process(self, msgs: list[Message]) -> None:
        good = [m for m in msgs if m.error() is None and m.value() is not None]
        if not good:
            return
        self.producer.begin_transaction()
        out: list[tuple[bytes, bytes, str]] = []  # (key, value, decision id)
        with self.db.transaction():
            for m in good:
                stored = self.db.by_input(str(m.topic()), int(m.partition() or 0), int(m.offset() or 0))
                if stored is not None:
                    if stored.published:
                        self.stats.replay_skipped += 1  # a deliberate replay: already in the decisions topic
                    else:
                        out.append((m.key() or b"", stored.record, stored.decision_id))
                        self.stats.reemitted += 1
                    continue
                rec = self.enriched.deserialize(m.value() or b"")
                if self.db.has_decision(str(rec["request_id"])):
                    self.stats.duplicates_skipped += 1  # an upstream duplicate at another offset
                    continue
                d, explanation, outbox = self.decide(rec, m)
                value = self.out.serialize(d)
                if self.db.insert(d, value, explanation, outbox):
                    out.append((str(d["member_token"]).encode(), value, d["decision_id"]))
                    self.stats.decided += 1
                    self.stats.outcomes[d["outcome"]] = self.stats.outcomes.get(d["outcome"], 0) + 1
        self.crash.hit("after_pg_commit")
        for key, value, _id in out:
            self.producer.produce(OUTPUT, key=key, value=value)
        self.crash.hit("after_produce")
        last: dict[tuple[str, int], int] = {}
        for m in good:
            k = (str(m.topic()), int(m.partition() or 0))
            last[k] = max(last.get(k, -1), int(m.offset() or 0))
        offsets = [TopicPartition(t, p, o + 1) for (t, p), o in last.items()]
        self.producer.send_offsets_to_transaction(offsets, self.consumer.consumer_group_metadata())
        self.producer.commit_transaction()
        self.crash.hit("after_kafka_commit")
        self.db.mark_published([i for _k, _v, i in out])
        self.stats.batches += 1

    def reconcile(self) -> int:
        """Mark decisions published whose input offset is below the group's committed offset.

        A crash after the Kafka commit but before the published flag leaves such rows. Offsets and decisions
        commit in one Kafka transaction, so an input below the committed offset had its decision committed
        (first time or re-emitted); its row only lacks the flag."""
        md = self.consumer.list_topics(INPUT, timeout=10).topics[INPUT]
        committed = self.consumer.committed([TopicPartition(INPUT, p) for p in md.partitions], timeout=10)
        fixed = 0
        with self.db.transaction():
            for tp in committed:
                if tp.offset >= 0:
                    fixed += self.db.conn.execute(
                        "UPDATE decisions SET published = true WHERE NOT published AND input_topic = %s"
                        " AND input_partition = %s AND input_offset < %s",
                        (INPUT, tp.partition, tp.offset),
                    ).rowcount
        return fixed

    def run(self, idle_exit_s: float | None = None, max_batch: int = 200) -> Stats:
        self.producer.init_transactions()  # fences a crashed predecessor with the same transactional.id
        self.stats.reconciled = self.reconcile()
        self.consumer.subscribe([INPUT])
        idle_since = time.monotonic()
        started = time.monotonic()
        try:
            while True:
                msgs = self.consumer.consume(num_messages=max_batch, timeout=0.05)
                if not msgs:
                    # idle time counts only once partitions are assigned (joining the group can take seconds)
                    if not self.consumer.assignment() and time.monotonic() - started < 120:
                        idle_since = time.monotonic()
                    if idle_exit_s is not None and time.monotonic() - idle_since > idle_exit_s:
                        return self.stats
                    continue
                idle_since = time.monotonic()
                try:
                    self.process(msgs)
                except KafkaException as e:
                    # abortable transaction errors: abort and re-read from the last committed offsets
                    log.warning("transaction failed; aborting and rewinding", error=str(e))
                    self.producer.abort_transaction()
                    self._rewind()
        finally:
            self.consumer.close()
            self.db.close()

    def _rewind(self) -> None:
        assigned = self.consumer.assignment()
        committed = self.consumer.committed(assigned, timeout=10)
        for tp in committed:
            self.consumer.seek(TopicPartition(tp.topic, tp.partition, max(tp.offset, 0)))


def load_models(source: str = "auto") -> tuple[Scorer, Scorer | None]:
    """The champion (decides) and the challenger (shadow) from the MLflow registry; ``auto`` falls back to the
    Phase 5 bootstrap model in the local store when the registry has no champion or cannot be reached."""
    from pulse.ml import bootstrap  # noqa: PLC0415 (MLflow is heavy to import; only when needed)

    cfg = bootstrap.model_config()
    store = ModelStore()
    if source in ("auto", "mlflow"):
        try:
            from pulse.ml.registry import Registry  # noqa: PLC0415

            reg = Registry()
            name = str(cfg["governed_name"])
            champ = reg.alias(name, "champion")
            if champ is not None:
                reg.fetch(name, champ, store)
                chal = reg.alias(name, "challenger")
                challenger = None
                if chal is not None and chal != champ:
                    reg.fetch(name, chal, store)
                    challenger = Scorer(store, name, chal)
                return Scorer(store, name, champ), challenger
            if source == "mlflow":
                raise RuntimeError(f"no champion alias for {name} in the registry")  # noqa: TRY301
        except RuntimeError:
            raise
        except Exception as e:  # registry unreachable
            if source == "mlflow":
                raise
            log.warning("model registry unavailable; using the bootstrap model", error=str(e))
    name = str(cfg["name"])
    version = store.champion(name)
    if version is None:
        raise RuntimeError(f"no champion model for {name} (pulse ml bootstrap)")
    return Scorer(store, name, version), None


def new_instance_id() -> str:
    return uuid.uuid4().hex[:8]
