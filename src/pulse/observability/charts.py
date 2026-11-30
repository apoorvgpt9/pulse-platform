"""One chart style for every generated PULSE chart (docs/_generated/charts/*.png).

Follows the dataviz method: color comes last and by job; categorical hues in a fixed order (the validated
reference palette, slots 1-4 checked with the palette validator); 2 px lines; hairline recessive grid;
text in ink colors, never the series color; exactly one y-axis; a legend for two or more series plus a
sparing direct label at line ends. Charts are static PNGs, so every chart's numbers also appear in a
table next to it in the docs (the contrast "relief" rule for the lighter slots).
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.axes import Axes
from matplotlib.figure import Figure

SURFACE = "#ffffff"
INK = "#191919"
INK_2 = "#666666"
GRID = "#e7e7e7"
BASELINE = "#c2c2c2"
SERIES = ("#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647")
STATUS = {"good": "#0aac23", "warning": "#fbb315", "serious": "#f18a59", "critical": "#dc3c3d"}
SEQUENTIAL_BLUE = ("#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e")

CHARTS_DIR = Path(__file__).resolve().parents[3] / "docs" / "_generated" / "charts"


def figure(title: str, subtitle: str | None = None, width: float = 8.0, height: float = 4.2) -> tuple[Figure, Axes]:
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 10,
            "axes.edgecolor": BASELINE,
            "axes.labelcolor": INK_2,
            "xtick.color": INK_2,
            "ytick.color": INK_2,
            "text.color": INK,
        }
    )
    fig, ax = plt.subplots(figsize=(width, height), dpi=144)
    fig.patch.set_facecolor(SURFACE)
    _style_axes(ax)
    fig.text(0.01, 0.97, title, fontsize=12, fontweight="bold", color=INK, va="top")
    if subtitle:
        fig.text(0.01, 0.91, subtitle, fontsize=9, color=INK_2, va="top")
    return fig, ax


def _style_axes(ax: Axes) -> None:
    ax.set_facecolor(SURFACE)
    ax.grid(True, axis="y", color=GRID, linewidth=0.8, linestyle="-")
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(BASELINE)
        ax.spines[side].set_linewidth(0.8)
    ax.tick_params(length=0)


def figure_rows(title: str, subtitle: str | None, rows: int, width: float = 8.0,
                height: float = 5.6) -> tuple[Figure, list[Axes]]:  # fmt: skip
    """Small multiples stacked on one shared x axis: two measures of different scale never share a y axis."""
    figure(title, subtitle)  # applies the rcParams; the throwaway figure is closed below
    plt.close()
    fig, axes = plt.subplots(rows, 1, figsize=(width, height), dpi=144, sharex=True)
    fig.patch.set_facecolor(SURFACE)
    for ax in axes:
        _style_axes(ax)
    fig.text(0.01, 0.97, title, fontsize=12, fontweight="bold", color=INK, va="top")
    if subtitle:
        fig.text(0.01, 0.93, subtitle, fontsize=9, color=INK_2, va="top")
    return fig, list(axes)


def line(
    ax: Axes, x: Sequence[float], y: Sequence[float], *, slot: int, label: str, end_text: str | None = None
) -> None:
    """A 2 px series line. ``end_text`` (optional) labels the line's end in ink, beside an end dot."""
    color = SERIES[slot]
    ax.plot(x, y, color=color, linewidth=2, solid_capstyle="round", solid_joinstyle="round", label=label)
    if end_text and len(x):
        ax.plot([x[-1]], [y[-1]], "o", color=color, markersize=8, markeredgecolor=SURFACE, markeredgewidth=2)
        ax.annotate(end_text, (x[-1], y[-1]), xytext=(6, 0), textcoords="offset points", va="center",
                    fontsize=9, color=INK)  # fmt: skip


def reference(ax: Axes, y: float, label: str) -> None:
    """A horizontal reference (a target or budget): a 1 px ink line, named in the legend, not a series."""
    ax.axhline(y, color=INK_2, linewidth=1, linestyle="-", label=label)


def hbars(ax: Axes, labels: Sequence[str], series: Sequence[tuple[str, Sequence[float]]]) -> None:
    """Horizontal bars, one group per label, one bar per series (fixed slot order), 2 px gaps."""
    n = len(series)
    height = 0.8 / max(n, 1)
    for k, (name, values) in enumerate(series):
        ys = [i + (k - (n - 1) / 2) * height for i in range(len(labels))]
        label = name if n > 1 else "_nolegend_"  # one series: the title names it, no legend entry
        ax.barh(ys, values, height=height * 0.9, color=SERIES[k], label=label, edgecolor=SURFACE, linewidth=2)
    ax.set_yticks(range(len(labels)))
    ax.set_yticklabels(labels)
    ax.invert_yaxis()
    ax.grid(True, axis="x", color=GRID, linewidth=0.8)
    ax.grid(False, axis="y")


def vreference(ax: Axes, x: float, label: str, style: str = "-") -> None:
    """A vertical reference line (a threshold), named in the legend; ``style`` tells two apart."""
    ax.axvline(x, color=INK_2, linewidth=1, linestyle=style, label=label)


def legend(ax: Axes, loc: str = "lower right") -> None:
    opts: dict[str, Any] = {"loc": loc, "frameon": True, "fontsize": 9}
    leg = ax.legend(**opts)
    for text in leg.get_texts():
        text.set_color(INK)
    leg.get_frame().set_edgecolor(GRID)
    leg.get_frame().set_facecolor(SURFACE)


def legend_below(ax: Axes, ncol: int = 2) -> None:
    """A legend under the plot area: it can never cover data (use when bars reach every corner)."""
    leg = ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.16), ncol=ncol, frameon=False, fontsize=9)
    for text in leg.get_texts():
        text.set_color(INK)


def stacked_hbars(ax: Axes, labels: Sequence[str], series: Sequence[tuple[str, Sequence[float]]]) -> None:
    """One horizontal bar per label, split into segments (fixed slot order), 2 px surface gaps between them."""
    left = [0.0] * len(labels)
    for k, (name, values) in enumerate(series):
        ax.barh(range(len(labels)), values, left=left, height=0.6, color=SERIES[k], label=name,
                edgecolor=SURFACE, linewidth=2)  # fmt: skip
        left = [a + b for a, b in zip(left, values, strict=True)]
    ax.set_yticks(range(len(labels)))
    ax.set_yticklabels(labels)
    ax.invert_yaxis()
    ax.grid(True, axis="x", color=GRID, linewidth=0.8)
    ax.grid(False, axis="y")


def save(fig: Figure, name: str, meta: dict[str, Any] | None = None) -> Path:
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    fig.tight_layout(rect=(0, 0, 1, 0.88))
    path = CHARTS_DIR / f"{name}.png"
    fig.savefig(path, facecolor=SURFACE, metadata={"Software": "pulse charts", **(meta or {})})
    plt.close(fig)
    return path
