# PULSE Makefile. Targets from PLAN.md §10, plus a few helpers. `make help` lists them.
# Targets that a later phase implements fail loudly with the phase number (never a silent no-op).

SHELL := /bin/bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

ROOT       := $(abspath .)
PY         := $(ROOT)/.venv/bin/python
UV         := uv
PC         := $(ROOT)/.tools/process-compose/process-compose
GRADLE     := cd flink && ./gradlew --no-daemon -q
KUBECTL    := $(ROOT)/.tools/kubectl/kubectl
export PULSE_PROFILE ?= local
export UV_SYSTEM_CERTS := 1
export KUBECONFIG := $(ROOT)/.data/kubeconfig

define todo
	@echo "make $@: implemented in Phase $(1) (see PROGRESS.md)"; exit 2
endef

## ---------------------------------------------------------------- setup and quality
.PHONY: help
help: ## List targets
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | sort | awk 'BEGIN{FS=":.*?## "}{printf "  %-16s %s\n", $$1, $$2}'

.PHONY: setup
setup: ## Install Python deps (uv, Python 3.12), fetch pinned binaries, build the Flink jars
	$(UV) sync --locked --python /usr/bin/python3.12 --extra feast --group docs
	$(PY) tools/fetch.py
	tools/local/install-flink-lib.sh >/dev/null
	$(GRADLE) build -x test
	$(PY) tools/demo.py prepare   # the deterministic bootstrap model, if this checkout has none

.PHONY: lint
lint: ## ruff (lint + format check), Spotless (Java format), actionlint, gitleaks
	$(PY) -m ruff check src tests tools
	$(PY) -m ruff format --check src tests tools
	$(GRADLE) spotlessCheck
	@if [ -x .tools/actionlint/actionlint ] && ls .github/workflows/*.yml >/dev/null 2>&1; then .tools/actionlint/actionlint; fi
	@# gitleaks: committed history, then uncommitted changes (`dir` mode would read gitignored .tools/.venv)
	@if [ -x .tools/gitleaks/gitleaks ]; then .tools/gitleaks/gitleaks git . --no-banner --redact --log-level warn && .tools/gitleaks/gitleaks git . --pre-commit --no-banner --redact --log-level warn; fi

.PHONY: format
format: ## Apply ruff and Spotless formatting
	$(PY) -m ruff format src tests tools
	$(PY) -m ruff check --fix src tests tools
	$(GRADLE) spotlessApply

.PHONY: typecheck
typecheck: ## mypy --strict (Python) and javac + Error Prone (Java)
	$(PY) -m mypy
	$(GRADLE) compileJava compileTestJava

.PHONY: test
test: ## Unit, property and contract tests (no services needed), Python and Java
	$(PY) -m pytest -q tests/unit tests/property tests/contract -m "not integration and not kind"
	$(GRADLE) test

.PHONY: slo-check
slo-check: ## Regenerate SLO rules + dashboards from config/slo and validate them with promtool (Phase 10)
	$(PY) tools/gen_slo_rules.py
	$(PY) tools/gen_dashboards.py
	@if [ -x .tools/prometheus/promtool ]; then .tools/prometheus/promtool check rules infra/local/prometheus/rules/slo.yaml && .tools/prometheus/promtool check config infra/local/prometheus/prometheus.yml; else echo "promtool missing: tools/fetch.py prometheus"; fi
	git diff --exit-code -- infra/local/prometheus/rules infra/local/grafana/dashboards

.PHONY: test-property
test-property: ## Property-based tests only (hypothesis + jqwik-style Java tests)
	$(PY) -m pytest -q tests/property

.PHONY: test-contract
test-contract: ## Stream contract tests (schemas, topic config)
	$(PY) -m pytest -q tests/contract

.PHONY: test-integration
test-integration: ## Integration tests against Tier A (make local-up first)
	$(PY) -m pytest -q tests/integration -m "integration and not spike"

.PHONY: spikes
spikes: ## Phase 0 spikes (Tier A up; spikes 3, 6, 7 also need the kind cluster)
	$(PY) -m pytest -q tests/integration/spikes

.PHONY: test-chaos
test-chaos: ## In-process chaos tests (decision service killed at each point of a batch) at Tier A
	$(PY) -m pytest -q tests/integration/test_decisions.py -m integration -k "killed_mid_batch"

## ---------------------------------------------------------------- Tier A
.PHONY: local-up
local-up: ## Start every Tier A service under process-compose (detached)
	tools/guard_memory.sh 3000
	mkdir -p .data/logs
	$(PC) up -D --tui=false -f process-compose.yaml
	tools/local/wait-healthy.sh

.PHONY: local-down
local-down: ## Stop Tier A
	-$(PC) down

PROFILE ?= fast
DAYS ?= 1
.PHONY: generate
generate: ## Generate synthetic days to Parquet files (PROFILE=fast|dev DAYS=n SEED=n)
	$(ROOT)/.venv/bin/pulse generate files --profile $(PROFILE) --days $(DAYS) $(if $(SEED),--seed $(SEED)) --out .data/generated/$(PROFILE)-$(DAYS)d

.PHONY: topics
topics: ## Create/align Kafka topics from config/topics.yaml (Tier A: replication 1)
	$(ROOT)/.venv/bin/pulse topics apply --replication 1

.PHONY: build-flink
build-flink: ## Build the Flink job jars
	$(GRADLE) build -x test

## ---------------------------------------------------------------- Tier B / C
.PHONY: cluster-up
cluster-up: ## Create the kind cluster and install the platform through Argo CD
	tools/guard_memory.sh 9000
	tools/kind/cluster-up.sh

.PHONY: cluster-down
cluster-down: ## Delete the kind cluster (mirror caches are kept)
	-$(ROOT)/.tools/kind/kind-linux-amd64 delete cluster --name pulse

.PHONY: e2e-b-smoke
e2e-b-smoke: ## Small end-to-end smoke test on kind (after cluster-up; host access through the TLS node port)
	tools/kind/host-access.sh
	$(PY) -m pytest -q tests/kind/test_e2e_smoke.py -m kind

.PHONY: b5-kind
b5-kind: ## B5 at Tier B: rolling schema upgrade under load on kind (after cluster-up)
	tools/kind/host-access.sh
	$(PY) -m pytest -q tests/kind/test_b5_schema_evolution_kind.py -m kind

.PHONY: autoscale-kind
autoscale-kind: ## KEDA scaling the decision service on lag, charted (Tier B; after cluster-up)
	tools/kind/host-access.sh
	$(PY) -m pytest -q tests/kind/test_keda_autoscaling.py -m kind

.PHONY: load
load: ## B1 load: 10x dev peak at Tier A (needs ~5 GiB free and the machine to itself; rule 16)
	$(PY) -m pytest -q tests/acceptance/test_b1_load.py -m load

.PHONY: stress
stress: ## Ramp 10x -> 80x the dev peak at Tier A until the knee (latency budget or input rate breaks)
	$(PY) -m pytest -q tests/load/test_stress_knee.py -m load

.PHONY: chaos
chaos: ## Chaos Mesh experiments under load (B2): broker, TaskManager and decision-service kills, network delay
	tools/kind/host-access.sh
	PYTHONFAULTHANDLER=1 $(PY) -m pytest -q tests/kind/test_b2_chaos.py -m kind

.PHONY: dr-up
dr-up: ## Second region + MirrorMaker 2 (B6: a recorded cut on this machine; see dr-validate)
	@echo "make dr-up: B6 is a recorded cut (PLAN.md §12 cut 3; docs/STATUS.md): two Kafka clusters plus MirrorMaker 2"
	@echo "need ~2 GiB more than Tier B's budget. The design is validated instead: make dr-validate"; exit 2

.PHONY: dr-failover
dr-failover: ## Kill region A and fail over (B6: a recorded cut; procedure in docs/runbooks/regional-failover.md)
	@echo "make dr-failover: B6 is a recorded cut (docs/STATUS.md); the procedure is docs/runbooks/regional-failover.md"; exit 2

.PHONY: dr-validate
dr-validate: ## Validate the B6 manifests (infra/dr) against the live API server and Strimzi CRDs (dry run)
	tools/kind/dr-validate.sh

## ---------------------------------------------------------------- acceptance
.PHONY: demo-fast
demo-fast: ## B3, B4 (2 days), B5, B7 at Tier A (< 15 min); needs `make local-up`; writes docs/_generated/demo/
	$(PY) tools/demo.py fast

.PHONY: demo
demo: ## Every demo in resumable stages of <= 90 min (Tier A stages if it is up, Tier B stages if kind is up)
	$(PY) tools/demo.py full

REGISTRY_URL ?= http://localhost:8081/apis/ccompat/v7
.PHONY: schemas-check
schemas-check: ## Every schema version vs all earlier ones, BACKWARD_ and FULL_TRANSITIVE, in a registry (B5 gate)
	$(PY) tools/schemas_check.py --registry $(REGISTRY_URL) --json docs/_generated/schemas-check.json

## ---------------------------------------------------------------- docs and IaC
.PHONY: docs-snippets
docs-snippets: ## Re-capture probes and benchmark summaries into docs/_generated
	tools/probe_env.sh > docs/_generated/environment-probe.txt
	tools/check_images.sh > /dev/null || true

.PHONY: docs-check
docs-check: ## Render every Mermaid block (Chromium), check every link and the plan's minimums, mkdocs build --strict
	$(PY) tools/fetch.py mermaid
	$(PY) tools/docs_check.py
	NO_MKDOCS_2_WARNING=1 $(PY) -m mkdocs build --strict --quiet

.PHONY: docs-serve
docs-serve: ## Serve the docs locally
	NO_MKDOCS_2_WARNING=1 $(PY) -m mkdocs serve

.PHONY: iac-validate
iac-validate: ## Terraform fmt + validate, TFLint, Trivy misconfiguration scan (Tier C is validated only)
	$(PY) tools/fetch.py terraform tflint trivy
	cd infra/terraform/aws && export TF_PLUGIN_CACHE_DIR=$(ROOT)/.tools/terraform-plugins \
	  TF_DATA_DIR=$(ROOT)/.data/terraform/aws TF_IN_AUTOMATION=1 && mkdir -p $$TF_PLUGIN_CACHE_DIR && \
	  $(ROOT)/.tools/terraform/terraform fmt -check -recursive && \
	  $(ROOT)/.tools/terraform/terraform init -backend=false -input=false -lockfile=readonly >/dev/null && \
	  $(ROOT)/.tools/terraform/terraform validate && \
	  $(ROOT)/.tools/tflint/tflint --init >/dev/null && $(ROOT)/.tools/tflint/tflint --recursive
	.tools/trivy/trivy config --cache-dir .data/trivy-cache --severity MEDIUM,HIGH,CRITICAL --exit-code 1 \
	  --quiet infra/terraform/aws
	@echo "iac-validate: fmt, validate, tflint and trivy (MEDIUM+) clean"

.PHONY: clean
clean: ## Remove build outputs and Tier A data (keeps downloaded tools)
	-$(PC) down 2>/dev/null
	rm -rf .data flink/build flink/*/build flink/jobs/*/build site .pytest_cache .mypy_cache .ruff_cache
