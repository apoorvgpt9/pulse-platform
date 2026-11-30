"""`pulse observe ...` (Phase 10): exporters for metrics the services do not expose themselves."""

from __future__ import annotations

import typer

observe_app = typer.Typer(help="Observability helpers: consumer-lag exporter, SLO rules", no_args_is_help=True)


@observe_app.command("lag")
def lag(
    port: int = typer.Option(9466, help="Prometheus metrics port"),
    interval: float = typer.Option(15.0, help="seconds between measurements"),
    groups: str = typer.Option(r"^(decision-|flink-|clickhouse-)", help="regex of consumer groups to watch"),
) -> None:
    """Serve pulse_consumer_lag_records / pulse_consumer_lag_seconds per (group, topic)."""
    from pulse.observability.lag import serve

    serve(port, interval, groups)
