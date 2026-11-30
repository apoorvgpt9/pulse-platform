# 03. Events and synthetic data

> **In one sentence:** PULSE runs on a deterministic, seeded generator that invents a whole synthetic health insurer (hospitals, members, policies, admissions, fraud rings, outages) and records the ground truth of every event, so each guarantee can be tested against what *really* happened.

## In one picture

```mermaid
flowchart LR
  subgraph World["World (seeded)"]
    HOS[hospitals, doctors,<br/>cities, network status]
    MEM[members, policies<br/>bitemporal versions]
  end
  subgraph Scenario["Scenario (per day)"]
    ADM[organic admissions<br/>by hour-of-day profile]
    FR[fraud campaigns:<br/>rings, upcoding, phantom stays]
    CH[policy endorsements<br/>incl. backdated]
    OUT[hospital outages:<br/>batches up to 6 h late]
  end
  World --> Scenario --> ENG[engine: heap merge<br/>by delivery time]
  ENG --> F[(Parquet files<br/>+ ground truth)]
  ENG --> K[(Kafka at a target rate<br/>paced, rebased timestamps)]
```

## The problem

The demos must prove claims like "zero lost and zero duplicated decisions under chaos" (B2) or "the offline features equal the online ones" (B4). Real data cannot do this: nobody knows the true answer for every event, and it is not ours to use. Random test data does not do it either: without realistic skew, lateness, duplicates and fraud patterns, the hard paths are never exercised. The generator must therefore be realistic in the ways that stress the system, synthetic in every value, and deterministic, so that a failure can be replayed.

## How it works

### Concepts first

- **Event vs delivery**: each event has an *event time* (when it happened, on the hospital's skewed clock) and a *delivery time* (when it reaches Kafka). Outages, retries and clock skew separate them.
- **Ground truth**: for every generated request the generator writes what it knows: the expected rule outcome, whether it is fraud and which pattern, and the true values the features should see.
- **Determinism**: the same seed and profile produce the same events in the same order, byte for byte.
- **Profiles**: `fast` (tests), `dev` (demos and load) and `national` (sizing only), in `config/profiles/` and `src/pulse/generator/profile.py`.

### How it works here

- **One random stream per entity and purpose** (`src/pulse/generator/`): a member's admissions draw from an RNG seeded by (seed, purpose, member). Generating fewer days, or skipping the warm-up, never changes other entities' events.
- **Realism that stresses the system**:
  - hospital clocks skewed by ±5 minutes, so events arrive out of order;
  - outage batches delivered up to 6 hours late, which exercises allowed lateness and corrections (Chapter 07);
  - producer retries, which create duplicate requests at new offsets (Chapter 08);
  - backdated policy endorsements, which force temporal-join corrections (Chapter 06);
  - fraud campaigns: shared phone and address rings, upcoding, inflated interim bills;
  - per-hour volume curves, with a warm-up "census" of patients already in hospital, so stay events start at steady state.
- **Two sinks**: Parquet files (fast tests, replayed by `src/pulse/replay/files.py` at a chosen speed) and live Kafka at a target rate, with paced async producers and timestamps rebased to "now" at emission.
- **No real data**: names are absent; members are tokens (HMACs); hospitals, cities, diagnoses and procedures are invented codes that look plausible (`catalog.py`). Contract tests reject PII-shaped fields.

```mermaid
sequenceDiagram
  participant G as Generator
  participant T as Ground truth
  participant K as Kafka
  G->>T: request R (fraud: ring P-17; expected outcome: PEND)
  G->>K: R delivered at 10:00:00 (event time 09:55:12, clock skew)
  Note over G: hospital outage 10:05-16:05
  G->>K: stay events from the outage, delivered 16:05 (event times 10:05-16:05)
  G->>K: R again (producer retry, new offset)
  Note over T,K: tests compare what the system produced with T
```

```mermaid
flowchart TB
  D1["fast profile<br/>~2,200 requests/day<br/>tests in minutes"] --- D2["dev profile<br/>~117 msg/s average<br/>10x peak = 1,170 msg/s"] --- D3["national profile<br/>sizing only (Phase 13)"]
```

## See it run

- **Determinism and properties**: `pytest tests/unit/generator tests/property` (same seed gives an identical multiset and order; causality, skew bounds, retry identity, stays within admissions).
- **10× dev peak, live for 5 minutes** (`docs/_generated/generator/kafka-dev-10x-peak.json`, chart `generator-10x-dev-peak.png`): 346,705 stay events plus 3,723 requests at **1,166 msg/s**, 98.5 % of the 1,183 msg/s nominal, with the p99 of "behind schedule" at 11.2 ms. The generator held about 1.06 million in-hospital patients in its warm-up census, at 1.95 GB RSS.
- **Maximum rate**, single process: 17,189 msg/s (`kafka-dev-max-rate.json`).

## Why this way

- **ADR 0030**: load generation and chaos as code. *Rejected:* replaying captured production data (not ours, not synthetic); random fuzzing alone (no ground truth for business invariants).
- **ADR 0001**: the requirement-conflicts ADR resolves tensions the generator makes visible (for example, exactly-once vs low latency, or freshness vs reproducibility).

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| randomness is shared across entities | changing one day's length changes other days' events | determinism tests |
| warm-up events are built and then discarded | memory explodes (first 10× run: 3 GB) | RSS sampled during load runs (`kafka-dev-10x-peak-rss.csv`) |
| intensity thins events per patient instead of scaling the census | the rate is far below target (seen: 1.6/s instead of 30/s) | achieved vs expected rate in every run |
| the live window starts before the warm-up ends | events are already overdue | timestamps rebased at emission |

## Check yourself

1. Why is ground truth essential for B2 (exactly once under chaos)?
   <details><summary>Answer</summary>"Zero lost and zero duplicated" can only be checked against a list of what should exist; the generator writes it.</details>
2. Why one RNG per entity instead of one global RNG?
   <details><summary>Answer</summary>With one global stream, any change in generation order or volume shifts every later draw; per-entity streams keep each entity's history independent and reproducible.</details>
3. Which generated behaviours exist mainly to stress the streaming design?
   <details><summary>Answer</summary>Clock skew (out-of-order events), outage batches (late data), producer retries (duplicates), backdated endorsements (corrections), and hot hospitals (salting).</details>
4. Why is the data synthetic even for internal testing?
   <details><summary>Answer</summary>No real person, insurer or hospital may appear (a non-goal of the project), and synthetic data comes with ground truth.</details>
