"""Consumer-lag sampler for the Tier B chaos test (B2), run as its own process.

It appends one JSON line per sample (every 2 s) to the file named on the command line: records behind per
consumer group, read from the host with the test-only `harness` principal (Describe on the groups). It runs in a
separate process, supervised by the test, so that a crash in a native client library cannot end the experiment;
committed offsets come from `Consumer.committed()` (an OffsetFetch), with no AdminClient involved.

    python -m tests.kind.lag_sampler <out.jsonl> <group>=<topic> [<group>=<topic> ...]
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

from pulse.common.kafka import client_base


def main(argv: list[str]) -> None:
    out = Path(argv[0])
    groups = dict(a.split("=", 1) for a in argv[1:])
    # never subscribed or assigned: these consumers only read committed offsets, they never join the group
    consumers = {g: Consumer({**client_base(), "group.id": g, "enable.auto.commit": False}) for g in groups}
    partitions: dict[str, list[int]] = {}
    t0 = time.time()
    with out.open("a") as fh:
        while True:
            row: dict[str, object] = {"wall": round(time.time(), 1)}
            for group, topic in groups.items():
                c = consumers[group]
                try:
                    if topic not in partitions:
                        meta = c.list_topics(topic, timeout=5).topics[topic]
                        partitions[topic] = sorted(meta.partitions)
                    tps = [TopicPartition(topic, p) for p in partitions[topic]]
                    committed = c.committed(tps, timeout=5)
                    lag = 0
                    for tp in committed:
                        _lo, hi = c.get_watermark_offsets(TopicPartition(topic, tp.partition), timeout=5)
                        lag += max(hi - max(tp.offset, 0), 0)
                    row[group] = lag
                except Exception:  # a broker or coordinator down mid-fault: record a gap, keep sampling
                    row[group] = None
            fh.write(json.dumps(row) + "\n")
            fh.flush()
            time.sleep(max(0.0, 2.0 - (time.time() - t0) % 2.0))


if __name__ == "__main__":
    main(sys.argv[1:])
