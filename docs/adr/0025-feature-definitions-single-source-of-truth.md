# 0025: Feature definitions as a single source of truth

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 4

## Context

PLAN.md §4.3: "The feature definitions live in one place and generate both the Flink (online) code and the point-in-time-correct offline backfill, or are verified equal by B4." Skew between online and offline feature code is the classic feature-store failure: the same feature written twice drifts apart.

## Decision

- **One YAML file per feature set**, `config/features/core.yaml` (set `core`, version 1). It defines every request-time feature (name, version, entity, aggregation, source topic, `where` filter, window, field, scale, exactness, sketch parameters), every materialised window (kind, size, slide, gap, key, salt, lateness), the visibility rules (ADR 0029), the watermarks and the correction horizon.
- Both engines **interpret** the YAML; neither has a hand-written copy of a feature. The Flink jobs load it through `FeatureSet` (bundled into the job jar at build time, so a definitions change produces a new jar version; `--features-file` overrides it for experiments). The Python reference loads it through `pulse.features.definitions`. The arithmetic of each aggregation exists once per engine (`PitFeatures.java`, `offline.py`), written operation for operation so IEEE-754 results are identical.
- **Versioning:** every feature has its own `version`; the set has a version, and `preauth.enriched` carries `feature_set` (`core@1`) and each value's name and version. Changing a feature's meaning means a new version (and, for windows, new operator UIDs, so old state is never reinterpreted).
- **Verification, not trust:** `tests/integration/test_features.py` compares every online vector with the offline reference computed from the same Kafka records (exact features bit for bit, the sketch median within its rank-error tolerance). B4 repeats this over 30 days of history (Phase 7).

## Alternatives considered

| Option | Why not |
|---|---|
| Generate Java and Python code from the YAML | More moving parts (a code generator and its tests) for the same guarantee; interpretation keeps the definitions inspectable at runtime |
| Feast feature views as the source of truth | Feast describes *serving* (entities, sources, TTLs), not streaming aggregations with event-time windows and visibility rules; it stays a consumer of these definitions (ADR 0012) |
| Flink SQL for the online side and SQL offline | Point-in-time visibility by ingest order with per-topic lags, sketches and corrections do not map cleanly to SQL; two SQL dialects would still drift |

## Consequences

- Adding a feature with a new aggregation type touches three places: the YAML, `PitFeatures.java` and `offline.py`. The parity test fails until all three agree.
- The aggregation vocabulary (count, sum, mean, ratio, open stays, distinct others, median, days since, field, code, room over cap, sum-insured ratio, ratio of, deviation) is checked by `FeatureDefinitionsTest`.

## What would change this

Many more aggregation types, which would make a code generator cheaper than three hand-kept interpreters.
