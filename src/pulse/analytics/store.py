"""ClickHouse analytics (Phase 9, ADR 0016): schema bootstrap and the operational queries.

ClickHouse reads ``decisions`` and ``stay.events`` from Kafka itself (Kafka engine + materialised views,
``clickhouse.sql``); this module applies the DDL, resets it for tests, and answers the questions the dashboards
and the docs ask: turnaround against the SLA, approval and fraud-flag rates, and hospital scorecards. Exact
answers read with ``FINAL`` (the tables are ReplacingMergeTree, so a redelivered record collapses).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx

from pulse.common.config import profile

DDL = Path(__file__).with_name("clickhouse.sql")


class ClickHouse:
    """A thin client over ClickHouse's HTTP interface (JSON in, JSON out)."""

    def __init__(self, url: str | None = None, user: str = "pulse", password: str | None = None) -> None:
        cfg = profile().get("clickhouse", {})
        self.url = url or str(cfg.get("url", "http://127.0.0.1:8123"))
        self.auth = (str(cfg.get("user", user)), str(cfg.get("password", password or "pulse-local")))
        self.http = httpx.Client(timeout=120)

    def execute(self, sql: str, **settings: Any) -> str:
        r = self.http.post(self.url, params=settings, content=sql.encode(), auth=self.auth)
        if r.status_code != 200:
            raise RuntimeError(f"ClickHouse {r.status_code}: {r.text[:500]}")
        return r.text

    def rows(self, sql: str, **settings: Any) -> list[dict[str, Any]]:
        r = self.http.post(self.url, params={"default_format": "JSON", **settings}, content=sql.encode(),
                           auth=self.auth)  # fmt: skip
        if r.status_code != 200:
            raise RuntimeError(f"ClickHouse {r.status_code}: {r.text[:500]}")
        return list(r.json()["data"])

    def close(self) -> None:
        self.http.close()


def statements(group_prefix: str = "clickhouse-") -> list[str]:
    cfg = profile()
    text = DDL.read_text()
    text = text.replace("{bootstrap}", str(cfg["kafka"]["bootstrap"])).replace(
        "{registry}", str(cfg["registry"]["url"])
    )
    text = text.replace("{group_prefix}", group_prefix)
    body = "\n".join(line for line in text.splitlines() if not line.startswith("--"))
    return [s.strip() for s in body.split("\n;;") if s.strip()]


def init(ch: ClickHouse, group_prefix: str = "clickhouse-") -> None:
    for s in statements(group_prefix):
        ch.execute(s)


def reset(ch: ClickHouse) -> None:
    """Drop the analytics database (tests and demos; the Kafka consumer groups are named per run)."""
    ch.execute("DROP DATABASE IF EXISTS pulse SYNC")


# ------------------------------------------------------------------ the questions
TURNAROUND = """
WITH r AS (
    SELECT request_id, any(request_type) AS request_type, any(hospital_id) AS hospital_id,
           min(request_ingest_time) AS ingested, any(sla_deadline) AS deadline,
           minIf(decided_at, decision_version = 0) AS automated_at,
           anyIf(outcome, decision_version = 0) AS automated_outcome,
           minIf(decided_at, is_final) AS final_at, anyIf(decided_by, is_final) AS final_by,
           anyIf(outcome, is_final) AS final_outcome
    FROM pulse.decisions FINAL GROUP BY request_id
)
SELECT request_type,
       count() AS requests,
       countIf(final_at > toDateTime64(0, 3)) AS decided,
       round(quantileExact(0.50)(dateDiff('millisecond', ingested, automated_at)), 1) AS automated_p50_ms,
       round(quantileExact(0.99)(dateDiff('millisecond', ingested, automated_at)), 1) AS automated_p99_ms,
       countIf(automated_outcome = 'PEND') AS pended,
       countIf(automated_outcome = 'PEND' AND final_at > toDateTime64(0, 3)) AS pended_decided,
       round(quantileExactIf(0.50)(dateDiff('second', ingested, final_at), automated_outcome = 'PEND'
                                   AND final_at > toDateTime64(0, 3)) / 60, 2) AS pended_p50_minutes,
       countIf(final_at > toDateTime64(0, 3) AND final_at <= deadline) AS within_sla,
       countIf(final_at > deadline) AS breached
FROM r GROUP BY request_type ORDER BY request_type
"""

RATES = """
SELECT toDate(request_ingest_time) AS day,
       countIf(decision_version = 0) AS requests,
       round(countIf(decision_version = 0 AND outcome = 'APPROVE') / requests, 4) AS auto_approve_rate,
       round(countIf(decision_version = 0 AND outcome = 'PEND') / requests, 4) AS pend_rate,
       round(countIf(decision_version = 0 AND outcome = 'REJECT') / requests, 4) AS reject_rate,
       round(countIf(decision_version = 0 AND has(reason_codes, 'ML_HIGH_RISK')) / requests, 4) AS fraud_flag_rate,
       countIf(decision_version = 1 AND decided_by = 'SLA_TIMER') AS sla_auto_approved
FROM pulse.decisions FINAL GROUP BY day ORDER BY day
"""

SCORECARD = """
WITH d AS (
    SELECT hospital_id,
           countIf(decision_version = 0) AS requests,
           countIf(decision_version = 0 AND outcome = 'APPROVE') AS approved,
           countIf(decision_version = 0 AND outcome = 'PEND') AS pended,
           countIf(decision_version = 0 AND outcome = 'REJECT') AS rejected,
           countIf(decision_version = 0 AND has(reason_codes, 'ML_HIGH_RISK')) AS flagged,
           round(avgIf(fraud_score, decision_version = 0 AND fraud_score IS NOT NULL), 4) AS mean_score,
           sumIf(approved_amount_paise, is_final AND outcome = 'APPROVE') AS approved_paise
    FROM pulse.decisions FINAL GROUP BY hospital_id
), s AS (
    SELECT hospital_id, uniqExact(admission_id) AS admissions,
           countIf(event_type = 'DISCHARGE_INTENT') AS discharge_intents,
           sumIf(amount_paise, event_type = 'INTERIM_BILL') AS interim_billed_paise
    FROM pulse.stay_events FINAL GROUP BY hospital_id
)
SELECT d.hospital_id AS hospital_id, requests, approved, pended, rejected, flagged,
       round(approved / requests, 4) AS approval_rate, round(flagged / requests, 4) AS flag_rate, mean_score,
       intDiv(approved_paise, 100) AS approved_inr, s.admissions AS admissions,
       s.discharge_intents AS discharge_intents,
       intDiv(s.interim_billed_paise, 100) AS interim_billed_inr
FROM d LEFT JOIN s USING (hospital_id)
ORDER BY requests DESC
"""


def turnaround(ch: ClickHouse) -> list[dict[str, Any]]:
    return ch.rows(TURNAROUND)


def rates(ch: ClickHouse) -> list[dict[str, Any]]:
    return ch.rows(RATES)


def scorecards(ch: ClickHouse, limit: int = 20) -> list[dict[str, Any]]:
    return ch.rows(SCORECARD + f" LIMIT {int(limit)}")
