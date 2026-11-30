"""`pulse explain <request_id>` (B7)."""

from __future__ import annotations

import json

import typer


def explain_command(
    request_id: str = typer.Argument(..., help="the pre-auth request id, e.g. R-0123abcd..."),
    hops: bool = typer.Option(True, help="read the per-hop instants from ClickHouse"),
) -> None:
    """Print the full explanation of a decision as JSON: inputs, features, rules, model, SHAP, reviewers, hops."""
    from pulse.explain.explain import explain

    out = explain(request_id, with_hops=hops)
    if out is None:
        typer.echo(f"no decision for {request_id}", err=True)
        raise typer.Exit(code=1)
    typer.echo(json.dumps(out, indent=2, default=str))
