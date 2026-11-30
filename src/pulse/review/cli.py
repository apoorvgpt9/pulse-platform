"""`pulse review ...` (Phase 8): the review API with its page, and the reviewer.actions relay."""

from __future__ import annotations

import json

import typer

from pulse.common.config import profile

review_app = typer.Typer(help="Human review queue: API, page and reviewer.actions relay", no_args_is_help=True)


@review_app.command("serve")
def serve(
    port: int = typer.Option(8096),
    host: str = typer.Option("127.0.0.1"),
    relay: bool = typer.Option(True, help="run the reviewer.actions relay in the same process"),
) -> None:
    """Serve the review API and its page (synthetic data only)."""
    import uvicorn

    from pulse.review.api import create_app

    uvicorn.run(create_app(relay=relay), host=host, port=port, log_level="warning")


@review_app.command("relay")
def relay(idle_exit: float = typer.Option(-1.0, help="exit after this many idle seconds (-1: run forever)")) -> None:
    """Publish applied reviewer actions to reviewer.actions (at least once)."""
    from pulse.review.relay import run

    n = run(profile()["postgres"]["pulse_dsn"], idle_exit_s=None if idle_exit < 0 else idle_exit)
    typer.echo(json.dumps({"published": n}))
