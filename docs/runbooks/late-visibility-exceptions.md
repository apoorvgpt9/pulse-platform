# Runbook: late-visibility-exceptions (an input arrived after its visibility time)

## What it means
The request-features job evaluated a request before an input that should have been visible to it had arrived
(ADR 0029). The logged vector for that request may differ from the offline point-in-time reference.

## Actions
1. The job logs each one with its coordinates (`late visibility exception: ...`): identify the topic and partition.
2. Usual cause: delivery delayed by more than 900 ms while its partition looked quiet: a saturated machine (Tier A,
   measured in ADR 0029), a broker failover (B2), or network delay.
3. The affected requests carry `late_visibility_exceptions > 0` in their explanation (B7): flag them for review
   if their decision depended on the affected feature.
4. If it recurs without saturation or faults, switch to the lag-aware source (ADR 0029, "what would change this").
