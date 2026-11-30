"""`pulse topics ...`."""

from __future__ import annotations

import json

import typer

from pulse.common import topics
from pulse.common.config import profile

app = typer.Typer(help="Kafka topics (config/topics.yaml)", no_args_is_help=True)


@app.command("apply")
def apply_cmd(replication: int = typer.Option(1, help="1 at Tier A, 3 at Tier B")) -> None:
    typer.echo(json.dumps(topics.apply(profile()["kafka"]["bootstrap"], replication), indent=2))


@app.command("show")
def show(replication: int = typer.Option(1)) -> None:
    typer.echo(json.dumps(topics.desired(replication), indent=2))
