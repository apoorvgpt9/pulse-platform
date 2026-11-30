#!/usr/bin/env python3
"""Monthly cost ESTIMATE for the `national` profile on AWS (PLAN.md Phase 13; cut order item 1 keeps it to one page).

Prices are AWS's public list prices, read from the bulk price list (no credentials needed) for one region and
recorded with the price list's publication date; the sizing follows infra/terraform/aws/national.tfvars and the
volume assumptions below, each stated. Nothing here was billed: it is a projection, labelled as such everywhere.

    tools/cost_model.py              # use docs/_generated/cost/prices-<region>.json if present, else fetch
    tools/cost_model.py --refresh    # fetch the price list again (EC2's file is ~200 MB, streamed and filtered)

Writes docs/_generated/cost/national-estimate.json and the chart cost-national-estimate.png.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "docs" / "_generated" / "cost"
BASE = "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/{svc}/current/{region}/index.csv"
HOURS = 730.0  # AWS's monthly hour convention
# usage-type prefix of the region in the price list (ap-south-1 = Mumbai)
PREFIX = {"ap-south-1": "APS3"}

# (key, service, column filters); a row matches when every column equals the value (TermType OnDemand always)
SPEC: list[tuple[str, str, dict[str, str]]] = [
    ("msk_broker_m7g_large_hour", "AmazonMSK", {"usageType": "{p}-Kafka.m7g.large"}),
    ("msk_storage_gb_month", "AmazonMSK", {"usageType": "{p}-Kafka.Storage.GP2"}),
    ("eks_cluster_hour", "AmazonEKS", {"usageType": "{p}-AmazonEKS-Hours:perCluster"}),
    ("ec2_m7g_2xlarge_hour", "AmazonEC2", {"Instance Type": "m7g.2xlarge", "Operating System": "Linux",
                                           "Tenancy": "Shared", "Pre Installed S/W": "NA",
                                           "CapacityStatus": "Used", "License Model": "No License required"}),
    ("ec2_m7g_xlarge_hour", "AmazonEC2", {"Instance Type": "m7g.xlarge", "Operating System": "Linux",
                                          "Tenancy": "Shared", "Pre Installed S/W": "NA",
                                          "CapacityStatus": "Used", "License Model": "No License required"}),
    ("ebs_gp3_gb_month", "AmazonEC2", {"usageType": "{p}-EBS:VolumeUsage.gp3"}),
    ("nat_gateway_hour", "AmazonEC2", {"usageType": "{p}-NatGateway-Hours"}),
    ("nat_gateway_gb", "AmazonEC2", {"usageType": "{p}-NatGateway-Bytes"}),
    ("cross_az_gb_each_way", "AWSDataTransfer", {"usageType": "{p}-DataTransfer-Regional-Bytes"}),
    ("aurora_pg_r7g_large_hour", "AmazonRDS", {"usageType": "{p}-InstanceUsage:db.r7g.large",
                                               "Database Engine": "Aurora PostgreSQL"}),
    ("aurora_storage_gb_month", "AmazonRDS", {"usageType": "{p}-Aurora:StorageUsage",
                                              "Database Engine": "Aurora PostgreSQL"}),
    ("aurora_io_per_request", "AmazonRDS", {"usageType": "{p}-Aurora:StorageIOUsage",
                                            "Database Engine": "Aurora PostgreSQL"}),
    ("valkey_r7g_large_hour", "AmazonElastiCache", {"usageType": "{p}-NodeUsage:cache.r7g.large",
                                                    "Cache Engine": "Valkey"}),
    ("s3_standard_gb_month_first_50tb", "AmazonS3", {"usageType": "{p}-TimedStorage-ByteHrs", "StartingRange": "0"}),
    ("s3_put_per_request", "AmazonS3", {"usageType": "{p}-Requests-Tier1"}),
    ("s3_get_per_request", "AmazonS3", {"usageType": "{p}-Requests-Tier2"}),
    ("managed_flink_kpu_hour", "AmazonKinesisAnalytics", {"usageType": "{p}-KPU-Hour"}),
    ("managed_flink_storage_gb_month", "AmazonKinesisAnalytics", {"usageType": "{p}-RunningApplicationStorage"}),
]  # fmt: skip


def fetch_prices(region: str, have: dict[str, Any] | None = None) -> dict[str, Any]:
    """Fetch the rows SPEC names; services whose rows are all in ``have`` already are not downloaded again."""
    p = PREFIX[region]
    wanted: dict[str, list[tuple[str, dict[str, str]]]] = {}
    for key, svc, filt in SPEC:
        wanted.setdefault(svc, []).append((key, {c: v.format(p=p) for c, v in filt.items()}))
    prices: dict[str, Any] = have or {"region": region, "source": BASE.format(svc="<service>", region=region),
                                      "publication_dates": {}, "unit_prices": {}}  # fmt: skip
    for svc, keys in wanted.items():
        if all(k in prices["unit_prices"] for k, _f in keys):
            continue
        req = urllib.request.Request(BASE.format(svc=svc, region=region), headers={"User-Agent": "pulse-cost/1.0"})
        with urllib.request.urlopen(req, timeout=600) as resp:  # a fixed https URL of the public price list
            text = io.TextIOWrapper(resp, encoding="utf-8", newline="")
            meta = [text.readline() for _ in range(5)]
            prices["publication_dates"][svc] = next(m.split(",")[1].strip().strip('"') for m in meta
                                                     if m.startswith('"Publication Date"'))  # fmt: skip
            for row in csv.DictReader(text):
                if row.get("TermType") != "OnDemand":
                    continue
                for key, filt in keys:
                    if key not in prices["unit_prices"] and all(row.get(c) == v for c, v in filt.items()):
                        prices["unit_prices"][key] = {"usd": float(row["PricePerUnit"]), "unit": row["Unit"],
                                                      "description": row["PriceDescription"]}  # fmt: skip
        print(f"prices  {svc}: {sum(1 for k, _ in keys if k in prices['unit_prices'])}/{len(keys)}", file=sys.stderr)
    missing = [k for k, _s, _f in SPEC if k not in prices["unit_prices"]]
    if missing:
        (OUT / f"prices-{region}.partial.json").write_text(json.dumps(prices, indent=2) + "\n")
        raise SystemExit(f"price list rows not found: {missing} (partial results kept for the next run)")
    return prices


# Volume assumptions for `national` (config/rates/national.yaml), each one stated and checkable:
VOLUME = {
    "stay_events_per_day": 40_000_000,
    "preauths_per_day": 400_000,
    "peak_input_msgs_per_s": round(40_400_000 / 86_400 * 1.85 * 1.3),  # hourly x weekday peak factors
    "kafka_bytes_per_msg_compressed": 400,  # Avro + lz4, measured at Tier A: ~350-450 B for stay events
    "kafka_topic_bytes_multiplier": 3.0,  # derived topics (validated, enriched, features, decisions) over input
    "kafka_retention_days": 7,
    "consumer_fanout": 4,  # each input byte read by ~4 consumer groups (Flink jobs, ClickHouse, lake)
    "lake_bytes_per_msg_parquet": 150,  # Iceberg Parquet + zstd, all streams
    "lake_retention_days": 365,
    "aurora_storage_gb": 600,  # decisions with explanations (~4 KB x 400k/day for a year) + policy admin
    "aurora_io_requests_per_month": 60_000_000,
    "s3_puts_per_month": 2_500_000,  # Iceberg data and metadata files, one commit per checkpoint per job
    "s3_gets_per_month": 20_000_000,  # analytics, backfills, compaction
    "nat_gb_per_month": 100,
    "ebs_gb_per_node": 50,
}


def estimate(prices: dict[str, Any]) -> dict[str, Any]:
    u = {k: v["usd"] for k, v in prices["unit_prices"].items()}
    v = VOLUME
    msgs_day = v["stay_events_per_day"] + v["preauths_per_day"]
    kafka_gb_day = msgs_day * v["kafka_bytes_per_msg_compressed"] * v["kafka_topic_bytes_multiplier"] / 1e9
    msk_storage_gb = kafka_gb_day * v["kafka_retention_days"] * 3  # replication factor 3
    lake_gb = msgs_day * v["lake_bytes_per_msg_parquet"] / 1e9 * v["lake_retention_days"]
    # client traffic across AZs: 2 of 3 leaders are in another AZ for produce and fetch (MSK's replication is free)
    cross_az_gb = kafka_gb_day * (1 + v["consumer_fanout"]) * (2 / 3) * 30
    nodes = {"stream": (3, "ec2_m7g_2xlarge_hour"), "services": (3, "ec2_m7g_xlarge_hour")}
    lines = [
        ("MSK brokers (3 x kafka.m7g.large)", 3 * HOURS * u["msk_broker_m7g_large_hour"]),
        (f"MSK storage ({msk_storage_gb:,.0f} GB, 7 days x RF3)", msk_storage_gb * u["msk_storage_gb_month"]),
        ("EKS control plane", HOURS * u["eks_cluster_hour"]),
        ("EKS nodes: Flink (3 x m7g.2xlarge)", nodes["stream"][0] * HOURS * u[nodes["stream"][1]]),
        ("EKS nodes: services (3 x m7g.xlarge)", nodes["services"][0] * HOURS * u[nodes["services"][1]]),
        ("EBS for nodes (6 x 50 GB gp3)", 6 * v["ebs_gb_per_node"] * u["ebs_gp3_gb_month"]),
        ("Aurora PostgreSQL (2 x db.r7g.large)", 2 * HOURS * u["aurora_pg_r7g_large_hour"]),
        (f"Aurora storage ({v['aurora_storage_gb']} GB) and I/O",
         v["aurora_storage_gb"] * u["aurora_storage_gb_month"]
         + v["aurora_io_requests_per_month"] * u["aurora_io_per_request"]),
        ("ElastiCache for Valkey (3 x cache.r7g.large)", 3 * HOURS * u["valkey_r7g_large_hour"]),
        (f"S3 lake ({lake_gb / 1000:,.1f} TB, 1 year) and requests",
         lake_gb * u["s3_standard_gb_month_first_50tb"] + v["s3_puts_per_month"] * u["s3_put_per_request"]
         + v["s3_gets_per_month"] * u["s3_get_per_request"]),
        ("NAT gateways (3) and processing",
         3 * HOURS * u["nat_gateway_hour"] + v["nat_gb_per_month"] * u["nat_gateway_gb"]),
        (f"Cross-AZ Kafka client traffic ({cross_az_gb / 1000:,.1f} TB)",
         cross_az_gb * 2 * u["cross_az_gb_each_way"]),  # charged in and out
    ]  # fmt: skip
    # the managed alternative for the Flink jobs: the same 24 vCPU as KPUs (1 vCPU + 4 GB each), plus one
    # orchestration KPU per application (4 applications) and 50 GB running storage per KPU
    kpus = 24 + 4
    managed_flink = kpus * HOURS * u["managed_flink_kpu_hour"] + kpus * 50 * u["managed_flink_storage_gb_month"]
    total = sum(c for _n, c in lines)
    return {
        "label": "ESTIMATE: list prices, on demand, no discounts, one region, no DR region, no support plan",
        "region": prices["region"], "price_list_publication_dates": prices["publication_dates"],
        "volume_assumptions": VOLUME, "lines_usd_per_month": {n: round(c, 2) for n, c in lines},
        "total_usd_per_month": round(total, 2),
        "alternative_managed_flink_usd_per_month": {
            "kpus": kpus, "cost": round(managed_flink, 2),
            "instead_of_flink_nodes": round(nodes["stream"][0] * HOURS * u[nodes["stream"][1]], 2)},
        "not_included": ["the DR region (B6 is a recorded cut)", "CloudWatch logs and metrics",
                         "AWS Support", "Savings Plans or reserved capacity (typically 30-50% off compute)",
                         "data transfer to hospitals (the gateway's egress)", "ClickHouse (self-hosted on EKS here)"],
        "unit_prices": prices["unit_prices"],
    }  # fmt: skip


def chart(est: dict[str, Any]) -> None:
    sys.path.insert(0, str(ROOT / "src"))
    from pulse.observability import charts as style  # noqa: PLC0415

    items = sorted(est["lines_usd_per_month"].items(), key=lambda kv: kv[1], reverse=True)
    dates = sorted(set(est["price_list_publication_dates"].values()))
    fig, ax = style.figure(
        f"national on AWS: ESTIMATE, ${est['total_usd_per_month']:,.0f} a month",
        f"on-demand list prices, {est['region']}, price lists of {dates[0][:10]} to {dates[-1][:10]}; one region",
        height=4.8,
    )
    style.hbars(ax, [n for n, _c in items], [("USD per month", [c for _n, c in items])])
    for i, (_n, c) in enumerate(items):
        ax.annotate(f"${c:,.0f}", (c, i), xytext=(4, 0), textcoords="offset points", va="center", fontsize=8,
                    color=style.INK)  # fmt: skip
    ax.set_xlabel("USD per month (estimate)")
    ax.tick_params(axis="y", labelsize=8)
    style.save(fig, "cost-national-estimate")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--region", default="ap-south-1", choices=sorted(PREFIX))
    ap.add_argument("--refresh", action="store_true")
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    cache = OUT / f"prices-{args.region}.json"
    partial = OUT / f"prices-{args.region}.partial.json"
    if args.refresh or not cache.exists():
        have = json.loads(partial.read_text()) if partial.exists() and not args.refresh else None
        cache.write_text(json.dumps(fetch_prices(args.region, have), indent=2) + "\n")
        partial.unlink(missing_ok=True)
    est = estimate(json.loads(cache.read_text()))
    (OUT / "national-estimate.json").write_text(json.dumps(est, indent=2) + "\n")
    chart(est)
    print(f"national estimate: ${est['total_usd_per_month']:,.2f}/month ({args.region}) -> {OUT}")


if __name__ == "__main__":
    main()
