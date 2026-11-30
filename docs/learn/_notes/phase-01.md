# Phase 1 notes: requirement conflicts, domain, generator

## What was built
- ADR 0001: 16 requirement conflicts, each with its resolution mechanism and the test that proves it.
- `src/pulse/generator/`: catalog (synthetic ICD-10-like diagnoses, procedures, cities), world (hospitals,
  doctors, policies, members as numpy arrays), scenario (organic admissions, fraud campaigns, policy and
  provider changes, outages), policy_admin (bitemporal versions), engine (heap merge by delivery time),
  sinks (Parquet files; Kafka at a target rate with asyncio pacing and emission-time rebasing), CLI.
- Tests: determinism (same seed, identical multiset and order), hypothesis properties (ordering, causality,
  skew bounds, retry identity, truth completeness, stays within admission), bitemporal restatement.

## Lessons worth teaching
- **Two clocks are not optional for policy data** (ch. 06): a backdated endorsement recorded after a
  later one breaks single-row CDC; versions with valid time and transaction time fix it, and a backdated
  change must *restate* the later versions. Test: `tests/unit/generator/test_policy_admin.py`.
- **Randomness per entity** (ch. 03): one RNG per (seed, purpose, entity) makes output independent of
  generation order; skipping work (warm-up) can then never change other entities.
- **Steady state needs a warm-up census** (ch. 19): at 10x peak about 1.06 M patients are in hospital;
  stay events come from them, so a 5-minute live window must first build them.
- **Memory surprises** (ch. 19): the first 10x run hit 3 GB of RSS because warm-up admissions built
  messages and truth rows that could never be emitted; filtering *before* building cut it below 1 GB.
- **Calibrate on the base rate** (ch. 03): scaling intensity must scale the census, not thin each
  patient's events (a bug found by comparing achieved vs expected rate: 1.6/s vs 30/s).
- **Start the clock when you are ready** (ch. 19): a live window planned for "now" was overdue after a
  long warm-up; rebasing every timestamp by one offset at emission keeps all relationships.
- Python's `random.Random` is ~6x cheaper per scalar draw than numpy's Generator; numpy wins only for
  vectors.
