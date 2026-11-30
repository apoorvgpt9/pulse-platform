"""The label policy: what a model trained at time T is allowed to know (ADR 0026).

Investigation outcomes arrive 30-90 days after the admission (``labels.delay_days`` in the rate profile), and
most cases are never investigated. Training on today's ground truth for recent requests would leak the future:
the model would learn from verdicts nobody had yet. At training cut-off ``T``:

- **positive**: the admission's verdict FRAUD_CONFIRMED was available by ``T``;
- **negative**: verdict NOT_FRAUD available by ``T``, or no verdict by ``T`` *and* the request is mature
  (``event_time <= T - maturity``, maturity = the longest label delay): an old case nobody flagged is assumed
  clean, the way insurers treat it; uninvestigated frauds therefore become label noise, as in reality;
- **excluded**: INCONCLUSIVE verdicts, and immature requests without a verdict.

Only mature requests are kept at all (also those with early positive verdicts): keeping early positives but
not their immature negatives would over-represent fraud in recent weeks.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq

DAY_MS = 86_400_000


@dataclass(frozen=True)
class Label:
    value: int | None  # 1 fraud, 0 clean, None excluded
    reason: str


def label_at(verdict: str | None, label_available_at: int | None, event_time: int, cutoff: int,
             maturity_ms: int) -> Label:  # fmt: skip
    if event_time > cutoff - maturity_ms:
        return Label(None, "immature")
    known = verdict is not None and label_available_at is not None and label_available_at <= cutoff
    if known and verdict == "FRAUD_CONFIRMED":
        return Label(1, "fraud_confirmed")
    if known and verdict == "NOT_FRAUD":
        return Label(0, "investigated_clean")
    if known and verdict == "INCONCLUSIVE":
        return Label(None, "inconclusive")
    return Label(0, "assumed_clean_mature")


def labels_for(dataset: Path, cutoff: int, maturity_ms: int) -> dict[str, Label]:
    """request_id -> Label for every request of a generated dataset (labels are per admission)."""
    adm = {a["admission_id"]: a for a in pq.read_table(dataset / "ground_truth_admissions.parquet").to_pylist()}
    out: dict[str, Label] = {}
    for r in pq.read_table(dataset / "ground_truth_requests.parquet").to_pylist():
        a = adm.get(r["admission_id"])
        if a is None:
            out[r["request_id"]] = Label(None, "no_admission_record")
            continue
        out[r["request_id"]] = label_at(a["verdict"], a["label_available_at"], int(r["event_time"]), cutoff,
                                        maturity_ms)  # fmt: skip
    return out
