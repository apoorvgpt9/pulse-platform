# 0030: A deterministic Python generator for load, and chaos experiments as code

- **Status:** accepted (generator part, Phase 1); the chaos part is completed in Phase 12
- **Date:** 2026-11-30
- **Deciders:** PULSE build

## Context

Every acceptance demo is judged "against the generator's ground truth" (PLAN.md §1.1). So the generator must be *deterministic* (same seed and profile, same event multiset), *messy on purpose* (skew, retry storms, reordering, outages, late labels, backdated endorsements), *honest about what it sent* (a ground-truth row per request it actually produced), and *fast enough* to hold 10× the `dev` peak (about 1,200 messages per second) and drive a stress ramp.

## Decision

**A Python generator** (`src/pulse/generator/`), in two output modes over one engine:

- **Files** (Parquet per stream, plus ground truth, policy-admin seeds and a manifest with SHA-256 per file) for offline tests and batch references.
- **Kafka** at a target rate: an asyncio loop paces each message to its delivery time; confluent-kafka's producer does the I/O (idempotent, `acks=all`, lz4); values are Avro in the Confluent wire format.

Design rules that make it trustworthy:

1. **Randomness per entity, never one shared stream.** Every draw comes from a generator seeded by `(seed, purpose, entity indices)`, so the output does not depend on generation order, sharding or process count. Scalar draws use a hash-seeded `random.Random` (6× cheaper per draw than numpy); vectorised draws (stay-event chunks) use numpy.
2. **Three clocks per message:** `true_time` (truth only), `event_time` (the producer's skewed clock) and `deliver_at` (when the integration hub sends it; Kafka's `LogAppendTime` replaces it in Kafka mode).
3. **A heap merge** of admissions, lazily generated 6-hour chunks of stay events, policy and provider changes and labels, so memory is proportional to the census of in-hospital patients, not to the period.
4. **Live windows start in steady state:** admissions from earlier "warm-up" days contribute only their in-window events, so a 10-minute B1 run sees the full stay-event rate from its first second.
5. **The policy admin system is bitemporal** (versions with valid and transaction time; backdated changes restate later versions), because a single current-state row cannot represent out-of-order backdated endorsements (`generator/policy_admin.py`).
6. **Ground truth is recorded at emission time**, so it lists exactly the requests that were produced, with their delivery count (retries) and the eligibility facts derived from the *final* policy timeline.

## Alternatives considered

| Option | Why not |
|---|---|
| Java or Go generator | Faster per process, but the ground truth, the batch references and the ML code are Python; one language keeps the truth logic in one place. Throughput is met by sharding processes by hospital if a stress level ever needs it |
| Off-the-shelf load tools (kafka-producer-perf-test, k6) | No domain model, no ground truth, no planted fraud |
| A single shared RNG stream | Any change in generation order would change every later event |
| Pre-generating a whole day in memory | `dev` has 4 M stay events per day; at 10× peak the census alone is ~1.3 M patients |

## Consequences

- Output streams are stable for a given code version; the determinism test (`tests/unit/generator/test_determinism.py`) guards it, and the property tests guard the invariants (ordering, causality, skew bounds, retry identity, truth completeness).
- Warm-up costs time at high intensity (about 40 µs per planned admission; ~1.3 M admissions to build the 10× peak census).

## What would change this

A stress knee above what a few Python processes can drive (then shard further, or port the hot loop), or a need for exact cross-version reproducibility (then replace Mersenne Twister draws with a documented counter-based generator).
