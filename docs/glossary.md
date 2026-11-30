# Glossary

Terms as PULSE uses them, with the chapter that explains each. Alphabetical.

<a id="acks-all"></a>**acks=all**: a producer setting: a write is acknowledged only when all in-sync replicas have it. Ch. 04.

<a id="allowed-lateness"></a>**Allowed lateness**: how long after the watermark passes a window's end a stream processor keeps the window to accept late events (PULSE: 15 minutes). Ch. 07.

<a id="iceberg"></a>**Apache Iceberg**: a table format for files on object storage with snapshots, schema evolution and atomic commits. Ch. 13.

<a id="app-of-apps"></a>**App of apps**: an Argo CD Application whose only job is to create the other Applications, so a whole platform bootstraps from one object; **sync waves** order it (operators before what uses them). Ch. 16.

<a id="at-least-once"></a>**At-least-once**: delivery that retries until acknowledged; nothing is lost, duplicates are possible. Ch. 08.

<a id="autoscaler"></a>**Autoscaler (Flink, KEDA)**: a controller that changes parallelism or replicas from measured load. The Flink operator's autoscaler rescales job vertices from their busy time; KEDA drives a Kubernetes HPA from an external metric such as consumer lag. Ch. 19.

<a id="avro"></a>**Avro**: a compact binary serialisation format with schemas; readers resolve the writer's schema to their own. Ch. 05.

<a id="backfill"></a>**Backfill**: recomputing derived data (here: feature vectors) over history. PULSE's is *Kappa-style*: the same streaming code over the stored log. Ch. 13.

<a id="bitemporal"></a>**Bitemporal**: data with two times: *valid time* (when a fact is true in the world) and *transaction time* (when the system learned it). Ch. 06.

<a id="burn-rate"></a>**Burn rate**: how fast an SLO's error budget is being used, relative to the rate that would exactly exhaust it. Ch. 15.

<a id="cashless"></a>**Cashless claim**: the hospital treats and bills the insurer directly, after a pre-authorisation. Ch. 01.

<a id="cdc"></a>**CDC (change data capture)**: publishing a database's committed changes as events by reading its log (Postgres WAL). Ch. 06.

<a id="chaos-experiment"></a>**Chaos experiment**: a deliberate, reviewed fault (pod kill, partition) injected under load to test a stated hypothesis, with a blast radius, an abort condition and a measured result. Ch. 18.

<a id="checkpoint"></a>**Checkpoint**: a consistent snapshot of a stream job's state and input positions, taken automatically for recovery. Ch. 07.

<a id="compaction"></a>**Compaction (Kafka)**: retention that keeps at least the latest record per key. **Compaction (Iceberg)**: rewriting many small data files into fewer large ones. Ch. 04, 13.

<a id="consumer-group"></a>**Consumer group**: consumers sharing a topic's partitions; each partition is read by one member; each group keeps its own offsets. Ch. 04.

<a id="correction"></a>**Correction**: a new revision of a previously published result, emitted when late data changes it. Ch. 06, 07.

<a id="crypto-shredding"></a>**Crypto-shredding**: erasing data by destroying the key it was encrypted with; PULSE erases a member by destroying their vault key, which makes every token about them unlinkable. Ch. 17.

<a id="dlq"></a>**Dead-letter queue (DLQ)**: a topic for records a consumer could not process, kept with a reason code. Ch. 05.

<a id="drift"></a>**Drift**: a change in the distribution of a model's inputs or outputs compared with training; measured with PSI. Ch. 11.

<a id="effectively-once"></a>**Effectively once**: the *effect* of exactly-once processing, built from one transactional hop and idempotent hops with keys. Ch. 08.

<a id="event-time"></a>**Event time**: when something happened, by the source's clock. Ch. 07, 09.

<a id="exactly-once"></a>**Exactly once**: each input affects the output exactly once despite failures; in practice scoped to one system (Kafka, Flink) unless built end to end. Ch. 08.

<a id="feature"></a>**Feature**: an input to the model computed from data (for example, a hospital's requests in the last 24 hours). Ch. 09.

<a id="fencing"></a>**Fencing**: rejecting writes from an older instance of a producer once a newer one with the same `transactional.id` starts. Ch. 04, 08.

<a id="gitops"></a>**GitOps**: the desired state of a cluster lives in Git; a controller (Argo CD) makes the cluster match it. Ch. 16.

<a id="ground-truth"></a>**Ground truth**: the generator's record of what really happened, used to check the system's outputs. Ch. 03.

<a id="idempotent"></a>**Idempotent**: an operation whose repetition has the same effect as doing it once (for example, "insert decision D-R1-0 if absent"). Ch. 08.

<a id="idleness"></a>**Idleness (watermarks)**: marking a quiet source partition idle so it does not hold back the watermark. Ch. 07.

<a id="ingest-time"></a>**Ingest time**: when the broker appended a record (Kafka `LogAppendTime`); PULSE's clock for "what was known". Ch. 09.

<a id="isr"></a>**ISR (in-sync replicas)**: the replicas of a partition that are caught up with the leader. Ch. 04.

<a id="transaction-kafka"></a>**Kafka transaction**: atomic writes to many partitions plus a consumer group's offsets. Ch. 04, 08.

<a id="kappa"></a>**Kappa architecture**: one streaming code path for both live processing and reprocessing history (vs *Lambda*: separate batch and streaming paths). Ch. 13.

<a id="knee"></a>**Knee (capacity)**: the input rate beyond which latency explodes or the system falls behind for good. Below it, backlogs drain; above it, they only grow. Ch. 19.

<a id="kraft"></a>**KRaft**: Kafka's built-in Raft consensus for cluster metadata (no ZooKeeper). Ch. 04.

<a id="label-delay"></a>**Label delay**: the time until the true outcome of a decision is known (fraud verdicts: 30–90 days). Ch. 11.

<a id="lso"></a>**Last stable offset (LSO)**: the position up to which a partition holds no undecided transactions; read_committed consumers never read past it, so an open transaction holds them back. Ch. 18.

<a id="late-visibility-exception"></a>**Late visibility exception**: an input that arrived after the watermark passed its visibility time, so an earlier request may have missed it; counted, never silent. Ch. 09.

<a id="leakage"></a>**Leakage**: training on information that would not have been available at decision time. Ch. 11.

<a id="lift"></a>**Lift at capacity**: how much richer in fraud the review queue is than a random sample of the same size. Ch. 11.

<a id="mirrormaker2"></a>**MirrorMaker 2**: Kafka Connect-based replication between Kafka clusters; its checkpoint connector translates consumer-group offsets into the target cluster's offsets. Ch. 20.

<a id="netem"></a>**netem**: the Linux traffic-control queueing discipline that adds delay and loss; Chaos Mesh's network delay needs it (this machine's kernel lacks it). Ch. 18.

<a id="network-partition"></a>**Network partition**: a fault in which some nodes cannot reach others while each keeps running; B2 partitions one broker from every pod. Ch. 18.

<a id="offset"></a>**Offset**: a record's position in a Kafka partition. Ch. 04.

<a id="operator"></a>**Operator (Kubernetes)**: a controller that manages an application (Kafka, Flink, Postgres) from a custom resource. Ch. 16.

<a id="optimistic-concurrency"></a>**Optimistic concurrency**: applying a change only if the record is still at the version the change was based on; no locks while reading. Ch. 12.

<a id="partition"></a>**Partition**: an ordered, append-only shard of a Kafka topic. Ch. 04.

<a id="pend"></a>**PEND**: a decision outcome that sends a case to human review. Ch. 01, 12.

<a id="pit"></a>**Point-in-time (PIT) correct**: an offline value computed only from what the online system could have seen at that moment. Ch. 09.

<a id="pre-auth"></a>**Pre-authorisation (pre-auth)**: a hospital's request for a payment guarantee before or during treatment. Ch. 01.

<a id="psi"></a>**PSI (population stability index)**: a measure of distribution shift between two samples; above 0.25 is significant. Ch. 11.

<a id="read-committed"></a>**read_committed**: a consumer isolation level that hides records of open or aborted transactions. Ch. 04.

<a id="rto-rpo"></a>**RTO / RPO**: recovery time objective (how long until service is back) and recovery point objective (how much data may be lost). Ch. 20.

<a id="salting"></a>**Salting**: spreading a hot key over several sub-keys and merging the partial results. Ch. 07.

<a id="savepoint"></a>**Savepoint**: a snapshot triggered on purpose, used to upgrade or move a stream job. Ch. 07.

<a id="schema-registry"></a>**Schema registry**: a service that stores schemas by id and enforces compatibility rules on new versions (Apicurio in PULSE). Ch. 05.

<a id="shadow"></a>**Shadow deployment**: scoring live traffic with a candidate model without letting it decide. Ch. 11.

<a id="shap"></a>**SHAP**: additive per-feature contributions to a model's score (TreeSHAP for tree models). Ch. 10.

<a id="sla"></a>**SLA**: a promised deadline (here: 60 minutes for cashless, 180 for discharge, synthetic, inspired by the IRDAI circular). Ch. 12.

<a id="slo"></a>**SLO**: an internal objective for a service-level indicator (for example, 99 % of automated decisions within 1 s). Ch. 15.

<a id="temporal-join"></a>**Temporal join**: joining each event with the version of the other side valid at the event's time. Ch. 06.

<a id="outbox"></a>**Transactional outbox**: writing a message to a table in the same database transaction as the state change, then relaying it; a crash can neither lose nor invent it. Ch. 08.

<a id="two-phase-commit"></a>**Two-phase commit sink**: a sink that pre-commits at a checkpoint barrier and commits when the checkpoint completes (Flink's exactly-once sinks). Ch. 08.

<a id="visibility-lag"></a>**Visibility lag**: a per-topic delay after ingest before an input counts as visible to requests (1 s; decisions 30 s). Ch. 09.

<a id="watermark"></a>**Watermark**: a timestamp in a stream asserting that no more events at or before it are expected. Ch. 07.

<a id="window"></a>**Window**: a slice of event time over which events are aggregated: tumbling, sliding or session. Ch. 07.
