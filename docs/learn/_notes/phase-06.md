# Phase 6 notes: ML lifecycle and responsible AI

## What was built
- MLflow at Tier A (`tools/local/mlflow.sh`, process-compose `mlflow`): Postgres backend (psycopg 3 driver),
  local artifacts served by the tracking server.
- `src/pulse/ml/labels.py`: the label policy (ADR 0026): verdicts known at the cut-off, mature requests only.
- `src/pulse/ml/train.py`: governed training set (110 simulated days, `config/models/fraud.yaml`),
  out-of-time validation, deterministic LightGBM, evaluation (ROC/PR, precision and lift at the review
  queue's capacity, Brier, ECE, reliability bins), fairness (FPR gaps at two operating points), model card,
  the approval gate, the drift baseline.
- `src/pulse/ml/registry.py`: MLflow runs + model versions tagged with SHA-256 and gate result; aliases
  `champion`/`challenger` refused for failed versions; verified local cache for the decision service.
- `src/pulse/ml/lifecycle.py`: train -> evaluate -> gate -> register -> promote, and the planted unfair
  control (a gender proxy input plus 12 % of women's clean training cases labelled fraud).
- `src/pulse/ml/drift.py` (PSI), `performance.py` (delayed-label tracking); decision service scores the
  challenger in shadow (`challenger_score`, `challenger_version` in every scored decision).
- Charts: ROC, precision-recall, calibration, FPR by group, delayed-label coverage, feature drift.

## Lessons worth teaching
- **Leakage hides in time** (ch. 10): the Phase 5 bootstrap model trained on the generator's truth; the
  governed one only on what was known at the cut-off. 183,666 of 222,000 requests were too young to label.
- **Pick gate thresholds from measurements, not hopes** (ch. 10): a precision floor of 0.20 at an 8 % queue
  is near the ceiling (0.35) when fraud is 2.8 %; lift over random says what the queue gains.
- **Measure fairness where decisions happen** (ch. 10): at the 0.5 PEND threshold almost nobody is flagged,
  so a biased model looked fair (gap 0.1 pp); at the review queue's operating point its gender gap was
  13.8 pp. Gate both operating points.
- **Reproducibility is engineered** (ch. 10): one thread, `deterministic=true`, seeded, the same data ->
  byte-identical model text across a full recomputation (SHA-256 56c8e79c...).
- **Drift you expect still counts** (ch. 11): a 1-day Tier A run has tiny history counts; PSI flags them,
  which is the point; the explanation belongs next to the number.
- **Delayed labels** (ch. 10): on decision day no outcome is known; with the maturity rule, usable labels
  appear only after 90 days, then 62 % of decisions become measurable.
