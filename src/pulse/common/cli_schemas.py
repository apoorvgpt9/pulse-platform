"""`pulse schemas ...`: register the contracts in a live registry."""

from __future__ import annotations

import json

import typer

from pulse.common.avro import SCHEMA_ROOT, RegistryClient, load_schema
from pulse.common.config import profile

app = typer.Typer(help="Avro contracts in the schema registry", no_args_is_help=True)


@app.command("register")
def register(level: str = typer.Option("BACKWARD_TRANSITIVE", help="global compatibility rule")) -> None:
    """Set the global compatibility rule, then register the current version of every topic's schema."""
    reg = RegistryClient(profile()["registry"]["url"])
    reg.set_compatibility(None, level)
    out = {}
    for d in sorted(p for p in SCHEMA_ROOT.iterdir() if p.is_dir()):
        out[d.name] = reg.register(f"{d.name}-value", load_schema(d.name))
    typer.echo(json.dumps({"compatibility": level, "schema_ids": out}, indent=2))
