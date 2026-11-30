# Demo runs (tools/demo.py)

| Stage | Result | Minutes | Commit | Settings | Evidence |
|---|---|---|---|---|---|
| B3: windows equal batch recomputation | **PASS** | 4.3 | 109048f | default | `docs/_generated/demo/b3/` |
| B4: online = offline, 30 days, Kappa backfill | **PASS** | 4.0 | 109048f | PULSE_B4_DAYS=3 | `docs/_generated/demo/b4/` |
| B5: schema evolution with no downtime (Tier A) | **FAIL** | 2.2 | 109048f | default | `docs/_generated/demo/b5/` |
| B7: explain any decision + exact analytics | **PASS** | 4.2 | 109048f | default | `docs/_generated/demo/b7/` |
