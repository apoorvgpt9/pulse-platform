"""`pulse generate ...`: write a synthetic period to files, or produce it to Kafka at a target rate."""

from __future__ import annotations

import asyncio
import json
import time
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import typer

from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.world import World

app = typer.Typer(help="Synthetic event generator (deterministic from a seed and a rate profile)", no_args_is_help=True)
IST = timezone(timedelta(hours=5, minutes=30))
DEFAULT_ANCHOR = "2026-11-02"  # a Monday; file-mode runs are reproducible against this anchor


def anchor_ms(date: str) -> int:
    d = datetime.fromisoformat(date).replace(tzinfo=IST)
    if d.weekday() != 0:
        raise typer.BadParameter("the anchor must be a Monday (the weekly curve starts on Monday)")
    return int(d.timestamp() * 1000)


def live_anchor_ms(now: datetime | None = None) -> int:
    now = (now or datetime.now(UTC)).astimezone(IST)
    monday = (now - timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    return int(monday.timestamp() * 1000)


@app.command("files")
def files(
    profile: str = typer.Option("fast", help="rate profile name or path"),
    seed: int | None = typer.Option(None, help="defaults to the profile's seed_default"),
    start_day: int = typer.Option(0, help="first day, relative to the anchor"),
    days: int = typer.Option(1),
    warm_days: int = typer.Option(10),
    anchor: str = typer.Option(DEFAULT_ANCHOR, help="ISO date of a Monday (IST)"),
    intensity: float = typer.Option(1.0),
    flat_peak: bool = typer.Option(False),
    out: Path = typer.Option(Path(".data/generated"), help="output directory"),
) -> None:
    """Generate a period into Parquet files plus ground truth and seeds."""
    from pulse.generator.sinks import generate_files

    p = load_profile(profile)
    if not p.executable:
        raise typer.BadParameter(f"profile {p.name} is configuration-only and is never executed")
    world = World(p, seed if seed is not None else p.seed_default, anchor_ms(anchor))
    window = Window(start_day, days, warm_days, intensity=intensity, flat_peak=flat_peak)
    manifest = generate_files(Engine(world, window), out)
    typer.echo(
        json.dumps(
            {
                k: manifest[k]
                for k in ("profile", "seed", "counts", "ground_truth", "generation_seconds", "messages_per_second")
            },
            indent=2,
        )
    )


@app.command("kafka")
def kafka(
    profile: str = typer.Option("fast"),
    seed: int | None = typer.Option(None),
    minutes: float = typer.Option(10.0, help="length of the live window"),
    intensity: float = typer.Option(1.0, help="arrival-rate multiplier (B1 uses 10 with --flat-peak)"),
    flat_peak: bool = typer.Option(False, help="hold the busiest hour's rate for the whole window"),
    speed: float = typer.Option(1.0, help="1.0 = real time; 0 = as fast as possible"),
    warm_days: int = typer.Option(10),
    bootstrap: str | None = typer.Option(None),
    registry: str | None = typer.Option(None),
    truth_out: Path | None = typer.Option(None, help="write ground truth for what was produced here"),
    report: Path | None = typer.Option(None, help="write a JSON run report here"),
) -> None:
    """Produce a live window (event times = wall clock) to Kafka, paced to delivery times."""
    from confluent_kafka import Producer

    from pulse.common.avro import AvroSerde, RegistryClient, load_schema
    from pulse.common.config import profile as cfg
    from pulse.generator.sinks import KafkaSink, write_table

    p = load_profile(profile)
    c = cfg()
    bs = bootstrap or c["kafka"]["bootstrap"]
    reg = RegistryClient(registry or c["registry"]["url"])
    now_ms = int(time.time() * 1000)
    world = World(p, seed if seed is not None else p.seed_default, live_anchor_ms())
    start_day = (now_ms - world.anchor_ms) // 86_400_000
    end_ms = now_ms + int(minutes * 60_000)
    window = Window(int(start_day), int((end_ms - world.anchor_ms) // 86_400_000 - start_day + 1), warm_days,
                    start_ms=now_ms, end_ms=end_ms, intensity=intensity, flat_peak=flat_peak)  # fmt: skip
    engine = Engine(world, window)
    streams = ("preauth.requested", "stay.events", "provider.status", "investigation.outcomes")
    sers = {s: AvroSerde(reg, s, load_schema(s)) for s in streams}
    producer = Producer(
        {
            "bootstrap.servers": bs,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
            "compression.type": "lz4",
            "client.id": "pulse-generator",
        }
    )
    sink = KafkaSink(producer, {s: sers[s].serialize for s in streams})
    t_prep = time.monotonic()
    result = asyncio.run(sink.run(engine.messages(), speed or None, origin_ms=now_ms, rebase=True))
    result["wall_seconds_including_warmup"] = round(time.monotonic() - t_prep, 1)
    result.update(
        {"profile": p.name, "seed": world.seed, "intensity": intensity, "flat_peak": flat_peak, "minutes": minutes}
    )
    if truth_out:
        truth_out.mkdir(parents=True, exist_ok=True)
        write_table(truth_out / "ground_truth_requests.parquet", sink.shift_truth(engine.truth.requests.values()))
        write_table(truth_out / "ground_truth_admissions.parquet", engine.truth.admissions.values())
    if report:
        report.parent.mkdir(parents=True, exist_ok=True)
        report.write_text(json.dumps(result, indent=2) + "\n")
    typer.echo(json.dumps(result, indent=2))


@app.command("rates")
def rates(profile: str = typer.Option("dev"), out: Path | None = typer.Option(None)) -> None:
    """Print the profile's derived rates (peak factor, 10x peak), as used by the B1 budget."""
    p = load_profile(profile)
    pf = p.curve.peak_factor()
    pre, stay = p.preauths_per_day / 86400, p.stay_events_per_day / 86400
    d = {
        "profile": p.name,
        "peak_factor": round(pf, 3),
        "preauth_per_s": {"average": round(pre, 3), "peak": round(pre * pf, 3), "10x_peak": round(pre * pf * 10, 2)},
        "stay_events_per_s": {
            "average": round(stay, 1),
            "peak": round(stay * pf, 1),
            "10x_peak": round(stay * pf * 10, 1),
        },
        "admissions_per_day": round(p.admissions_per_day()),
    }
    if out:
        out.write_text(json.dumps(d, indent=2) + "\n")
    typer.echo(json.dumps(d, indent=2))
