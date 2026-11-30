# Verification from a fresh clone

> **In one sentence:** the commands PLAN.md §13 names, run from a fresh clone of commit `95e4f48` on 2026-11-30 by `tools/verify_fresh_clone.sh`, with their real exit status, duration and the end of their output.

Machine: 4 vCPU, 15 GB RAM (Linux 6.18.44-fc-v880). Pinned binaries were hard-linked from the working checkout and checked against their SHA-256 markers by `make setup`; Python and Gradle dependencies came from local caches.

| Step | Command | Exit | Seconds |
|---|---|---|---|
| setup | `make setup` | 0 | 108 |
| lint | `make lint` | 0 | 8 |
| typecheck | `make typecheck` | 0 | 38 |
| test | `make test` | 0 | 47 |
| local-up | `make local-up` | 0 | 44 |
| demo-fast | `make demo-fast` | 0 | 819 |
| docs-check | `make docs-check` | 0 | 10 |
| local-down | `make local-down` | 0 | 47 |

## setup: `make setup` (exit 0, 108 s)

```text
 + yarl==1.25.1
 + zipp==4.1.2
 + zstandard==0.25.0
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python tools/fetch.py
ok      kafka 4.3.2 (already unpacked)
ok      flink 2.3.0 (already unpacked)
ok      debezium-postgres 3.7.1.Final (already unpacked)
ok      apicurio-registry 3.3.6 (already unpacked)
ok      polaris 1.9.1 (already unpacked)
ok      lakekeeper 0.15.1 (already unpacked)
ok      rustfs 1.0.7 (already unpacked)
ok      clickhouse 26.8.51.4 (already unpacked)
ok      process-compose 1.124.0 (already unpacked)
ok      hadoop-client-api 3.4.3 (already unpacked)
ok      hadoop-client-runtime 3.4.3 (already unpacked)
ok      gitleaks 8.30.1 (already unpacked)
ok      actionlint 1.7.12 (already unpacked)
ok      tempo 2.10.10 (already unpacked)
ok      prometheus 3.16.0 (already unpacked)
ok      grafana 13.3.2 (already unpacked)
tools/local/install-flink-lib.sh >/dev/null
cd flink && ./gradlew --no-daemon -q build -x test
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python tools/demo.py prepare   # the deterministic bootstrap model, if this checkout has none
== no champion model yet: `pulse ml bootstrap` (deterministic training, a few minutes)
{"name": "pulse-fraud-bootstrap", "version": "1", "sha256": "785ab82481419219d5e603f03e4c9ecd7bcdc2459e922d29da06a07ea0e07c5f", "rows_train": 21270, "rows_holdout": 7090, "fraud_rate_train": 0.03540197461212976, "roc_auc_holdout": 0.8394960434763179, "pr_auc_holdout": 0.5202030493802948, "holdout_from_event_time": 1794454480997}
```

## lint: `make lint` (exit 0, 8 s)

```text
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python -m ruff check src tests tools
All checks passed!
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python -m ruff format --check src tests tools
132 files already formatted
cd flink && ./gradlew --no-daemon -q spotlessCheck
```

## typecheck: `make typecheck` (exit 0, 38 s)

```text
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python -m mypy
Success: no issues found in 78 source files
cd flink && ./gradlew --no-daemon -q compileJava compileTestJava
```

## test: `make test` (exit 0, 47 s)

```text
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python -m pytest -q tests/unit tests/property tests/contract -m "not integration and not kind"
.......................................................................  [100%]
71 passed, 2 deselected in 38.55s
cd flink && ./gradlew --no-daemon -q test
```

## local-up: `make local-up` (exit 0, 44 s)

```text
tools/guard_memory.sh 3000
memory ok: 14957 MiB available (need 3000)
mkdir -p .data/logs
/home/user/pulse-platform/.data/fresh/pulse-platform/.tools/process-compose/process-compose up -D --tui=false -f process-compose.yaml
{"level":"debug","error":"could not locate `process-compose` in any of the following paths: [/root/.config /etc/xdg]","time":"2026-11-30T15:00:18Z","message":"Path not found for process compose config home"}
{"level":"debug","error":"could not locate `process-compose` in any of the following paths: [/root/.config /etc/xdg]","time":"2026-11-30T15:00:18Z","message":"Path not found for process compose config home"}
Starting Process Compose in detached mode. Use 'process-compose attach' to connect to it or 'process-compose down' to stop it
tools/local/wait-healthy.sh
all Tier A processes healthy
```

## demo-fast: `make demo-fast` (exit 0, 819 s)

```text
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python tools/demo.py fast
== B3: windows equal batch recomputation [fast; default]
   PASS in 4.1 min; evidence in docs/_generated/demo/b3/
== B4: online = offline, 30 days, Kappa backfill [fast; PULSE_B4_DAYS=2]
   PASS in 3.2 min; evidence in docs/_generated/demo/b4/
== B5: schema evolution with no downtime (Tier A) [fast; default]
   PASS in 2.2 min; evidence in docs/_generated/demo/b5/
all Tier A processes healthy
== B7: explain any decision + exact analytics [fast; default]
   PASS in 4.1 min; evidence in docs/_generated/demo/b7/
demo-fast: 13.7 min
```

## docs-check: `make docs-check` (exit 0, 10 s)

```text
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python tools/fetch.py mermaid
ok      mermaid 12.4.0 (already unpacked)
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python tools/docs_check.py
mermaid 81 rendered, chapters 23, ADRs 30, charts 17, 86 files link-checked
NO_MKDOCS_2_WARNING=1 /home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python -m mkdocs build --strict --quiet
```

## local-down: `make local-down` (exit 0, 47 s)

```text
/home/user/pulse-platform/.data/fresh/pulse-platform/.tools/process-compose/process-compose down
{"level":"debug","error":"could not locate `process-compose` in any of the following paths: [/root/.config /etc/xdg]","time":"2026-11-30T15:14:51Z","message":"Path not found for process compose config home"}
{"level":"debug","error":"could not locate `process-compose` in any of the following paths: [/root/.config /etc/xdg]","time":"2026-11-30T15:14:51Z","message":"Path not found for process compose config home"}
```

## demo-fast stages (docs/_generated/demo/summary.md of the clone)

| Stage | Result | Minutes | Commit | Settings | Evidence |
|---|---|---|---|---|---|
| B3: windows equal batch recomputation | **PASS** | 4.1 | 95e4f48 | default | `docs/_generated/demo/b3/` |
| B4: online = offline, 30 days, Kappa backfill | **PASS** | 3.2 | 95e4f48 | PULSE_B4_DAYS=2 | `docs/_generated/demo/b4/` |
| B5: schema evolution with no downtime (Tier A) | **PASS** | 2.2 | 95e4f48 | default | `docs/_generated/demo/b5/` |
| B7: explain any decision + exact analytics | **PASS** | 4.1 | 95e4f48 | default | `docs/_generated/demo/b7/` |

## What the earlier fresh-clone runs found

This is the third run of `tools/verify_fresh_clone.sh`. The first two failed, and each failure was a real bug that the long-lived working checkout had hidden. Both are fixed in Git:

1. **Run 1 (commit 21f1e49): `make local-up` timed out.** Lakekeeper and MLflow could not log in to Postgres: nothing applied `infra/local/postgres/bootstrap.sql`, which the working checkout had received once by hand early in the build. Fix: a one-shot `postgres-bootstrap` process that the seven Postgres clients wait for (commit 109048f).
2. **Run 2 (commit 109048f): B5 failed, because the registry accepted the breaking v3.** The registry keeps its state in a Kafka topic, and the global BACKWARD_TRANSITIVE rule had been set by hand in Phase 2, so a fresh clone had none. Fix: a one-shot `schemas-bootstrap` process (`pulse schemas register`). The CI gate rejected v3 in both runs. Run 2 also took 16.4 minutes for demo-fast; model training moved into `make setup`, and demo-fast's B4 now covers 2 days (commit 95e4f48).
