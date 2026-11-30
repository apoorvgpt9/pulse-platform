"""The `pulse` command line. Sub-commands are added by each phase."""

from __future__ import annotations

import typer

from pulse import __version__

app = typer.Typer(help="PULSE platform command line", no_args_is_help=True, pretty_exceptions_enable=False)

from pulse.generator.cli import app as generate_app  # noqa: E402

app.add_typer(generate_app, name="generate")

from pulse.common.cli_topics import app as topics_app  # noqa: E402

app.add_typer(topics_app, name="topics")

from pulse.common.cli_schemas import app as schemas_app  # noqa: E402

app.add_typer(schemas_app, name="schemas")

from pulse.decision.cli import decide_app, ml_app, outbox_app  # noqa: E402

app.add_typer(decide_app, name="decide")
app.add_typer(outbox_app, name="outbox")
app.add_typer(ml_app, name="ml")

from pulse.review.cli import review_app  # noqa: E402

app.add_typer(review_app, name="review")

from pulse.explain.cli import explain_command  # noqa: E402

app.command("explain")(explain_command)

from pulse.observability.cli import observe_app  # noqa: E402

app.add_typer(observe_app, name="observe")


@app.command()
def version() -> None:
    """Print the PULSE version."""
    typer.echo(__version__)


if __name__ == "__main__":  # pragma: no cover
    app()
