"""`pulse decide ...`, `pulse outbox ...` and `pulse ml bootstrap` (Phase 5)."""

from __future__ import annotations

import json
from pathlib import Path

import typer

from pulse.common.config import profile

decide_app = typer.Typer(help="Decision service (rules + model, effectively once)", no_args_is_help=True)
outbox_app = typer.Typer(help="Transactional outbox relay and the hospital notifier simulator", no_args_is_help=True)
ml_app = typer.Typer(help="Models (Phase 5 bootstrap; Phase 6 lifecycle)", no_args_is_help=True)


@decide_app.command("init-db")
def init_db() -> None:
    """Create the decision tables (idempotent)."""
    from pulse.decision.store import init_db as init

    init(profile()["postgres"]["pulse_dsn"])
    typer.echo("decision store ready")


@decide_app.command("run")
def run(
    instance: str = typer.Option("0", help="instance id: part of the transactional.id, stable per replica"),
    group: str = typer.Option("decision-service", help="consumer group"),
    idle_exit: float = typer.Option(-1.0, help="exit after this many idle seconds (-1: run forever)"),
    max_batch: int = typer.Option(200, help="records per transaction"),
) -> None:
    """Consume preauth.enriched and produce decisions (Kafka transactions + Postgres upserts)."""
    from pulse.decision.service import DecisionService

    svc = DecisionService(instance=instance, group=group)
    stats = svc.run(idle_exit_s=None if idle_exit < 0 else idle_exit, max_batch=max_batch)
    typer.echo(json.dumps(stats.__dict__))


@outbox_app.command("relay")
def relay(
    endpoint: str = typer.Option("http://127.0.0.1:8095/notifications"),
    idle_exit: float = typer.Option(-1.0, help="exit after this many idle seconds (-1: run forever)"),
    crash_after: int = typer.Option(0, help="tests: exit after N deliveries without marking the last one"),
) -> None:
    """Deliver pending outbox rows to the hospital endpoint (at least once, idempotency key per row)."""
    from pulse.outbox.relay import relay as run_relay

    out = run_relay(profile()["postgres"]["pulse_dsn"], endpoint, idle_exit_s=None if idle_exit < 0 else idle_exit,
                    crash_after=crash_after or None)  # fmt: skip
    typer.echo(json.dumps(out))


@outbox_app.command("notifier")
def notifier(port: int = typer.Option(8095), host: str = typer.Option("127.0.0.1")) -> None:
    """Serve the hospital notifier simulator."""
    import uvicorn

    from pulse.outbox.notifier import create_app

    uvicorn.run(create_app(), host=host, port=port, log_level="warning")


@ml_app.command("bootstrap")
def bootstrap(
    dataset: Path | None = typer.Option(None, help="a generated dataset directory (default: generate one)"),
    days: int = typer.Option(14),
    seed_offset: int = typer.Option(1000, help="training data seed = profile seed + this"),
) -> None:
    """Train the deterministic bootstrap fraud model and make it the champion if there is none."""
    from pulse.ml import bootstrap as bs

    cfg = bs.model_config()
    if dataset is None:
        from pulse.generator.engine import Engine, Window
        from pulse.generator.profile import load_profile
        from pulse.generator.sinks import generate_files
        from pulse.generator.world import World

        p = load_profile(cfg["training_profile"])
        dataset = Path(".data") / "training" / f"{p.name}-{days}d-{p.seed_default + seed_offset}"
        if not (dataset / "manifest.json").exists():
            generate_files(Engine(World(p, p.seed_default + seed_offset, bs.ANCHOR_MS), Window(0, days, warm_days=10)),
                           dataset)  # fmt: skip
    meta = bs.train(dataset)
    typer.echo(json.dumps({"name": meta.name, "version": meta.version, "sha256": meta.sha256, **meta.metrics}))
