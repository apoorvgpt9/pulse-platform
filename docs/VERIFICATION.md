# Verification from a fresh clone

> **In one sentence:** the commands PLAN.md §13 names, run from a fresh clone of commit `21f1e49` on 2026-11-30 by `tools/verify_fresh_clone.sh`, with their real exit status, duration and the end of their output.

Machine: 4 vCPU, 15 GB RAM (Linux 6.18.44-fc-v880). Pinned binaries were hard-linked from the working checkout and checked against their SHA-256 markers by `make setup`; Python and Gradle dependencies came from local caches.

| Step | Command | Exit | Seconds |
|---|---|---|---|
| setup | `make setup` | 0 | 55 |
| lint | `make lint` | 0 | 10 |
| typecheck | `make typecheck` | 0 | 43 |
| test | `make test` | 0 | 71 |
| local-up | `make local-up` | 2 | 300 |
| demo-fast | `make demo-fast` | 2 | 7 |
| docs-check | `make docs-check` | 0 | 9 |
| local-down | `make local-down` | 0 | 32 |

## setup: `make setup` (exit 0, 55 s)

```text
 + websockets==17.4
 + werkzeug==3.1.9
 + wrapt==2.5.2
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
```

## lint: `make lint` (exit 0, 10 s)

```text
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python -m ruff check src tests tools
All checks passed!
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python -m ruff format --check src tests tools
132 files already formatted
cd flink && ./gradlew --no-daemon -q spotlessCheck
```

## typecheck: `make typecheck` (exit 0, 43 s)

```text
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python -m mypy
Success: no issues found in 78 source files
cd flink && ./gradlew --no-daemon -q compileJava compileTestJava
```

## test: `make test` (exit 0, 71 s)

```text
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python -m pytest -q tests/unit tests/property tests/contract -m "not integration and not kind"
.......................................................................  [100%]
71 passed, 2 deselected in 47.95s
cd flink && ./gradlew --no-daemon -q test
```

## local-up: `make local-up` (exit 2, 300 s)

```text
tools/guard_memory.sh 3000
memory ok: 14853 MiB available (need 3000)
mkdir -p .data/logs
/home/user/pulse-platform/.data/fresh/pulse-platform/.tools/process-compose/process-compose up -D --tui=false -f process-compose.yaml
{"level":"debug","error":"could not locate `process-compose` in any of the following paths: [/root/.config /etc/xdg]","time":"2026-11-30T14:27:31Z","message":"Path not found for process compose config home"}
{"level":"debug","error":"could not locate `process-compose` in any of the following paths: [/root/.config /etc/xdg]","time":"2026-11-30T14:27:31Z","message":"Path not found for process compose config home"}
Starting Process Compose in detached mode. Use 'process-compose attach' to connect to it or 'process-compose down' to stop it
tools/local/wait-healthy.sh
timed out waiting for: lakekeeper mlflow
make: *** [Makefile:92: local-up] Error 1
```

## demo-fast: `make demo-fast` (exit 2, 7 s)

```text
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python tools/demo.py fast
Tier A is not running: `make local-up` first (demo-fast's Tier A stages need it)
make: *** [Makefile:166: demo-fast] Error 2
```

## docs-check: `make docs-check` (exit 0, 9 s)

```text
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python tools/fetch.py mermaid
ok      mermaid 12.4.0 (already unpacked)
/home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python tools/docs_check.py
mermaid 81 rendered, chapters 23, ADRs 30, charts 17, 86 files link-checked
NO_MKDOCS_2_WARNING=1 /home/user/pulse-platform/.data/fresh/pulse-platform/.venv/bin/python -m mkdocs build --strict --quiet
```

## local-down: `make local-down` (exit 0, 32 s)

```text
/home/user/pulse-platform/.data/fresh/pulse-platform/.tools/process-compose/process-compose down
{"level":"debug","error":"could not locate `process-compose` in any of the following paths: [/root/.config /etc/xdg]","time":"2026-11-30T14:32:47Z","message":"Path not found for process compose config home"}
{"level":"debug","error":"could not locate `process-compose` in any of the following paths: [/root/.config /etc/xdg]","time":"2026-11-30T14:32:47Z","message":"Path not found for process compose config home"}
```

