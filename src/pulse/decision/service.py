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

The same batch also carries the review queue's inputs (Phase 8, ADR 0023): ``reviewer.actions`` (an action the
review API already applied with its optimistic version check) and ``sla.actions`` (an SLA timer firing, applied
here only while the case is undecided). A deciding action produces the request's final decision, version 1; a
PEND decision opens the request's review case in the same Postgres transaction.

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
from prometheus_client import Counter, Histogram

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.common.kafka import consumer_config, producer_config
from pulse.decision import rules as rules_mod
from pulse.decision.model import SCORER_VERSION, ModelStore, Scorer
from pulse.decision.store import DecisionStore
from pulse.observability.tracing import HEADER, Tracing
from pulse.review import store as review_store

log = structlog.get_logger("pulse.decision")
INPUT = "preauth.enriched"
REVIEWER = "reviewer.actions"
SLA = "sla.actions"
INPUTS = (INPUT, REVIEWER, SLA)
OUTPUT = "decisions"


# Prometheus metrics (Phase 10; config/slo/decision-path.yaml). Served by `pulse decide run --metrics-port`.
REQUESTS = Counter("pulse_requests_consumed", "Requests consumed from preauth.enriched")
DECISIONS = Counter("pulse_decisions", "Decisions made", ["decision_version", "outcome", "decided_by"])
FINALS = Counter("pulse_final_decisions", "Final decisions, by maker and SLA breach", ["decided_by", "sla_breached"])
LATENCY = Histogram(
    "pulse_decision_latency_seconds",
    "Request ingest (LogAppendTime) to decision",
    ["decision_version"],
    buckets=(0.05, 0.1, 0.25, 0.5, 0.75, 1.0, 1.5, 2.0, 5.0, 10.0, 60.0),
)
BATCH = Histogram("pulse_decision_batch_seconds", "One batch: Postgres + Kafka transactions",
                  buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0))  # fmt: skip
TX_FAILURES = Counter("pulse_decision_transaction_failures", "Aborted Kafka transactions (batch re-read)")


def _observe(d: dict[str, Any]) -> None:
    version = str(d["decision_version"])
    DECISIONS.labels(version, str(d["outcome"]), str(d["decided_by"])).inc()
    if d["decision_version"] == 0:
        LATENCY.labels(version).observe(max(int(d["decided_at"]) - int(d["request_ingest_time"]), 0) / 1000.0)
    if d["is_final"]:
        breached = d["sla_deadline"] is not None and int(d["decided_at"]) > int(d["sla_deadline"])
        FINALS.labels(str(d["decided_by"]), "true" if breached else "false").inc()


@dataclass
class Out:
    """A decision record to produce in this batch's transaction, with its trace context."""

    key: bytes
    value: bytes
    decision_id: str
    traceparent: str | None
    span: Any


def _header(m: Message, name: str) -> str | None:
    for item in m.headers() or []:
        k, v = item[0], item[1]
        if k == name and v is not None:
            return v.decode() if isinstance(v, bytes) else str(v)
    return None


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
    cases_opened: int = 0
    final_by_reviewer: int = 0
    final_by_sla: int = 0
    sla_applied: int = 0
    sla_lost: int = 0
    review_ignored: int = 0
    outcomes: dict[str, int] = field(default_factory=dict)


class DecisionService:
    def __init__(self, instance: str = "0", group: str = "decision-service", crash: CrashPlan | None = None,
                 model_source: str = "auto") -> None:  # fmt: skip
        cfg = profile()
        reg = RegistryClient(cfg["registry"]["url"])
        self.enriched = AvroSerde(reg, INPUT, load_schema(INPUT))
        self.validated = AvroSerde(reg, "preauth.validated", load_schema("preauth.validated"))
        self.out = AvroSerde(reg, OUTPUT, load_schema(OUTPUT))
        self.reviewer = AvroSerde(reg, REVIEWER, load_schema(REVIEWER))
        self.sla = AvroSerde(reg, SLA, load_schema(SLA))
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
        self.tracing = Tracing("pulse-decision-service")
        self.stats = Stats()

    # ------------------------------------------------------------------ the decision itself
    def decide(self, rec: dict[str, Any], msg: Message) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any],
                                                                 dict[str, Any] | None]:  # fmt: skip
        """The automated decision (version 0), its explanation, its notification, and for a PEND the facts its
        review case needs."""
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
            "sla_deadline": self.rules.sla_deadline_ms(str(v["request_type"]), request_ingest),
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
        case = None
        if outcome == "PEND":
            case = {
                "estimated_cost_paise": int(v["estimated_cost_paise"]),
                "approvable_amount_paise": ro.approved_amount_paise,
                # never auto-approve what the model flagged (ADR 0028); the SLA timer job applies the same rule
                "high_risk": "ML_HIGH_RISK" in reasons
                or (score is not None and score >= self.rules.auto_approve_max_score),
            }
        return d, explanation, outbox, case

    def final(self, v0: dict[str, Any], msg: Message, *, outcome: str, amount: int | None, decided_by: str,
              reason: str, flags: list[str], resolution: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any],
                                                                                   dict[str, Any]]:  # fmt: skip
        """The final decision (version 1) that resolves a PEND decision ``v0``: the logged features, score and
        model of v0 are kept (they informed the human or the timer), and the input is the action record."""
        now = int(time.time() * 1000)
        rid = str(v0["request_id"])
        flags = list(flags)
        if v0["sla_deadline"] is not None and now > int(v0["sla_deadline"]):
            flags.append("SLA_BREACHED")
        d = dict(v0)
        d.update({
            "decision_id": f"D-{rid}-1", "decision_version": 1, "outcome": outcome, "is_final": True,
            "approved_amount_paise": amount if outcome == "APPROVE" else None,
            "reason_codes": [reason, *v0["reason_codes"]], "decided_by": decided_by, "flags": flags,
            "input_topic": msg.topic(), "input_partition": msg.partition(), "input_offset": msg.offset(),
            "decided_at": now,
        })  # fmt: skip
        explanation = {
            "request_id": rid, "trace_id": v0["trace_id"], "resolves": v0["decision_id"],
            "decided_by": decided_by, "reason": reason, "flags": flags, "resolution": resolution,
            "input": {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset()},
        }  # fmt: skip
        outbox = {
            "notification_id": f"N-{rid}-1", "request_id": rid, "hospital_id": v0["hospital_id"],
            "outcome": outcome, "approved_amount_paise": d["approved_amount_paise"], "reason_codes": d["reason_codes"],
            "decided_at": now,
        }  # fmt: skip
        return d, explanation, outbox

    def _insert(self, d: dict[str, Any], explanation: dict[str, Any], outbox: dict[str, Any], out: list[Out], *,
                m: Message, span_name: str = "decide") -> bool:  # fmt: skip
        value = self.out.serialize(d)
        if not self.db.insert(d, value, explanation, outbox):
            return False
        # one span from the input's broker time to the Kafka commit of this batch (ended in process())
        parent = _header(m, HEADER)
        ts = m.timestamp()[1]
        span = self.tracing.start(span_name, parent, int(ts) * 1_000_000, {
            "pulse.request_id": str(d["request_id"]), "pulse.decision_version": int(d["decision_version"]),
            "pulse.outcome": str(d["outcome"]), "pulse.decided_by": str(d["decided_by"]),
            "messaging.source": str(m.topic()), "messaging.kafka.partition": int(m.partition() or 0),
            "messaging.kafka.offset": int(m.offset() or 0)})  # fmt: skip
        out.append(Out(str(d["member_token"]).encode(), value, d["decision_id"], self.tracing.header_of(span, parent),
                       span))  # fmt: skip
        _observe(d)
        self.stats.decided += 1
        self.stats.outcomes[d["outcome"]] = self.stats.outcomes.get(d["outcome"], 0) + 1
        return True

    def _request(self, m: Message, out: list[Out]) -> None:
        rec = self.enriched.deserialize(m.value() or b"")
        if self.db.has_decision(str(rec["request_id"])):
            self.stats.duplicates_skipped += 1  # an upstream duplicate at another offset
            return
        d, explanation, outbox, case = self.decide(rec, m)
        if self._insert(d, explanation, outbox, out, m=m) and case is not None:
            review_store.open_case(self.db.conn, d, **case)
            self.stats.cases_opened += 1

    def _reviewer_action(self, m: Message, out: list[Out]) -> None:
        a = self.reviewer.deserialize(m.value() or b"")
        rid = str(a["request_id"])
        if a["action"] not in review_store.FINAL_ACTIONS:  # ESCALATE: the API already moved the case
            self.stats.review_ignored += 1
            return
        if self.db.has_decision(rid, 1):
            self.stats.duplicates_skipped += 1  # the relay published it again (at least once)
            return
        if review_store.winning_action(self.db.conn, rid) != a["action_id"]:
            # defence in depth: the API publishes only actions that won; anything else changes nothing
            log.warning("reviewer action is not the case's winning action; ignored", request_id=rid,
                        action_id=a["action_id"])  # fmt: skip
            self.stats.review_ignored += 1
            return
        v0 = self._pending(rid)
        if v0 is None:
            self.stats.review_ignored += 1
            return
        d, explanation, outbox = self.final(
            v0, m, outcome=str(a["action"]), amount=a["approved_amount_paise"], decided_by="REVIEWER",
            reason=f"REVIEWER_{'APPROVED' if a['action'] == 'APPROVE' else 'REJECTED'}", flags=[],
            resolution={"action_id": a["action_id"], "reviewer_id": a["reviewer_id"],
                        "expected_version": a["expected_version"], "acted_at": a["event_time"]},
        )  # fmt: skip
        if self._insert(d, explanation, outbox, out, m=m, span_name="decide.review"):
            self.stats.final_by_reviewer += 1

    def _sla_action(self, m: Message, out: list[Out]) -> None:
        a = self.sla.deserialize(m.value() or b"")
        rid = str(a["request_id"])
        res = review_store.apply_sla_action(self.db.conn, a, int(time.time() * 1000))
        if not isinstance(res, review_store.Applied):
            self.stats.sla_lost += 1  # a reviewer acted first (or the request has no case): nothing to do
            return
        self.stats.sla_applied += 1
        if res.status != "DECIDED":
            return  # ESCALATE (priority) or SUPERVISOR (hand-off): the case stays undecided
        c = review_store.case(self.db.conn, rid)
        v0 = self._pending(rid)
        if c is None or v0 is None:
            return
        d, explanation, outbox = self.final(
            v0, m, outcome="APPROVE", amount=c["final_amount_paise"], decided_by="SLA_TIMER",
            reason="SLA_AUTO_APPROVED", flags=["SLA_AUTO_APPROVED"],
            resolution={"action_id": a["action_id"], "kind": a["kind"], "deadline": a["deadline"],
                        "fired_at": a["fired_at"]},
        )  # fmt: skip
        if self._insert(d, explanation, outbox, out, m=m, span_name="decide.sla"):
            self.stats.final_by_sla += 1

    def _pending(self, request_id: str) -> dict[str, Any] | None:
        raw = self.db.record(request_id, 0)
        return None if raw is None else self.out.deserialize(raw)

    # ------------------------------------------------------------------ one batch, effectively once
    def process(self, msgs: list[Message]) -> None:
        good = [m for m in msgs if m.error() is None and m.value() is not None]
        if not good:
            return
        self.producer.begin_transaction()
        out: list[Out] = []
        with self.db.transaction():
            for m in good:
                stored = self.db.by_input(str(m.topic()), int(m.partition() or 0), int(m.offset() or 0))
                if stored is not None:
                    if stored.published:
                        self.stats.replay_skipped += 1  # a deliberate replay: already in the decisions topic
                    else:
                        out.append(Out(m.key() or b"", stored.record, stored.decision_id, _header(m, HEADER), None))
                        self.stats.reemitted += 1
                    continue
                topic = m.topic()
                if topic == INPUT:
                    REQUESTS.inc()
                    self._request(m, out)
                elif topic == REVIEWER:
                    self._reviewer_action(m, out)
                elif topic == SLA:
                    self._sla_action(m, out)
        self.crash.hit("after_pg_commit")
        for o in out:
            self.producer.produce(OUTPUT, key=o.key, value=o.value,
                                  headers=[(HEADER, o.traceparent.encode())] if o.traceparent else None)  # fmt: skip
        self.crash.hit("after_produce")
        last: dict[tuple[str, int], int] = {}
        for m in good:
            k = (str(m.topic()), int(m.partition() or 0))
            last[k] = max(last.get(k, -1), int(m.offset() or 0))
        offsets = [TopicPartition(t, p, o + 1) for (t, p), o in last.items()]
        self.producer.send_offsets_to_transaction(offsets, self.consumer.consumer_group_metadata())
        self.producer.commit_transaction()
        for o in out:  # the decision is visible to read_committed consumers now
            if o.span is not None:
                o.span.end()
        self.crash.hit("after_kafka_commit")
        self.db.mark_published([o.decision_id for o in out])
        self.stats.batches += 1

    def reconcile(self) -> int:
        """Mark decisions published whose input offset is below the group's committed offset.

        A crash after the Kafka commit but before the published flag leaves such rows. Offsets and decisions
        commit in one Kafka transaction, so an input below the committed offset had its decision committed
        (first time or re-emitted); its row only lacks the flag."""
        tps = []
        for topic in INPUTS:
            md = self.consumer.list_topics(topic, timeout=10).topics[topic]
            tps += [TopicPartition(topic, p) for p in md.partitions]
        committed = self.consumer.committed(tps, timeout=10)
        fixed = 0
        with self.db.transaction():
            for tp in committed:
                if tp.offset >= 0:
                    fixed += self.db.conn.execute(
                        "UPDATE decisions SET published = true WHERE NOT published AND input_topic = %s"
                        " AND input_partition = %s AND input_offset < %s",
                        (tp.topic, tp.partition, tp.offset),
                    ).rowcount
        return fixed

    def run(self, idle_exit_s: float | None = None, max_batch: int = 200) -> Stats:
        self.producer.init_transactions()  # fences a crashed predecessor with the same transactional.id
        self.stats.reconciled = self.reconcile()
        self.consumer.subscribe(list(INPUTS))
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
                    with BATCH.time():
                        self.process(msgs)
                except KafkaException as e:
                    # abortable transaction errors: abort and re-read from the last committed offsets
                    TX_FAILURES.inc()
                    log.warning("transaction failed; aborting and rewinding", error=str(e))
                    self.producer.abort_transaction()
                    self._rewind()
        finally:
            self.consumer.close()
            self.db.close()
            self.tracing.shutdown()  # flush the last spans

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
