# Experiment: fill a broker's disk to its limit (designed only)

- **Hypothesis:** when one broker's log directory fills, that broker takes its log directory offline and its
  partitions move to the others; producers with acks=all and min.insync.replicas=2 keep writing; nothing is lost.
- **Blast radius:** one broker's volume.
- **Abort if:** a second broker's disk passes 85 %, or under-replicated partitions persist for 10 minutes.
- **Why not run here:** kind's local-path volumes have no size limit: filling one fills the *host* disk, which
  takes down every broker at once. This happened by accident on 2026-11-30 (the session's disk allowance ran
  out during the KEDA test: all three brokers stopped with `No space left on device` in the KRaft metadata log,
  and recovered on their own once space was freed). That is the multi-broker version of this experiment, not
  the single-broker one; it is recorded in `docs/STATUS.md`.
- **How to run it on a real cluster:** a size-limited volume per broker (EBS at Tier C), then
  `kubectl exec ... -- fallocate -l <free space> /var/lib/kafka/data-0/fill` and watch
  `kafka.log:type=LogManager,name=OfflineLogDirectoryCount`.
