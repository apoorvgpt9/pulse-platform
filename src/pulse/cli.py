"""The `pulse` command line. Sub-commands are added by each phase."""

from __future__ import annotations

import typer

from pulse import __version__

app = typer.Typer(help="PULSE platform command line", no_args_is_help=True)


@app.command()
def version() -> None:
    """Print the PULSE version."""
    typer.echo(__version__)


if __name__ == "__main__":  # pragma: no cover
    app()
