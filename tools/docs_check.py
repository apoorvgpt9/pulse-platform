#!/usr/bin/env python3
"""The documentation gate (PLAN.md §11.4), `make docs-check`.

1. Every ```mermaid block in README.md and docs/ is rendered by mermaid.js (pinned in tools.lock.json) in a
   headless Chromium (Playwright); a block that does not render fails the check.
2. Every relative link and image in those files resolves: to a file in the repository (source files outside
   docs/ included) and, for `#anchors` into Markdown, to a heading of that file.
3. Counts against the plan's minimums: Mermaid diagrams (>= 80, >= 3 per chapter), generated charts (>= 12),
   chapters (23), ADRs (>= 25). The counts are written to docs/_generated/docs-check.json.

`mkdocs build --strict` runs after this script (Makefile target).
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
MERMAID_JS = ROOT / ".tools" / "mermaid" / "dist" / "mermaid.min.js"
FENCE = re.compile(r"^```mermaid\s*\n(.*?)^```", re.S | re.M)
LINK = re.compile(r"(?<!\\)!?\[[^\]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")
CODE = re.compile(r"^```.*?^```", re.S | re.M)
INLINE_CODE = re.compile(r"`[^`\n]*`")
HEADING = re.compile(r"^(#{1,6})\s+(.+?)\s*#*\s*$", re.M)
MIN = {"mermaid_total": 80, "mermaid_per_chapter": 3, "charts": 12, "chapters": 23, "adrs": 25}


def markdown_files() -> list[Path]:
    files = [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.md"))]
    return [f for f in files if f.exists() and "_generated" not in f.parts]


def slug(text: str) -> str:
    """The anchor Python-Markdown's toc extension gives a heading (also GitHub's, for plain headings)."""
    text = re.sub(r"<[^>]+>", "", text)
    text = re.sub(r"[`*_\[\]()]", "", text).strip().lower()
    text = re.sub(r"[^\w\s-]", "", text)
    return re.sub(r"[\s]+", "-", text)


HTML_ID = re.compile(r"""\bid=["']([^"']+)["']""")


def anchors(path: Path) -> set[str]:
    """Heading slugs plus explicit HTML ids (the glossary's `<a id="...">` entries)."""
    body = CODE.sub("", path.read_text(encoding="utf-8"))
    return {slug(m.group(2)) for m in HEADING.finditer(body)} | set(HTML_ID.findall(body))


def check_links(files: list[Path]) -> list[str]:
    problems = []
    cache: dict[Path, set[str]] = {}
    for f in files:
        body = INLINE_CODE.sub("", CODE.sub("", f.read_text(encoding="utf-8")))
        for m in LINK.finditer(body):
            target = m.group(1)
            if re.match(r"^[a-z][a-z0-9+.-]*:", target) or target.startswith("//"):
                continue  # http(s), mailto: not checked offline
            path_part, _, anchor = target.partition("#")
            dest = f if not path_part else (f.parent / path_part).resolve()
            if path_part and not dest.exists():
                problems.append(f"{f.relative_to(ROOT)}: broken link {target}")
                continue
            if anchor and dest.suffix == ".md":
                cache.setdefault(dest, anchors(dest))
                if anchor not in cache[dest]:
                    problems.append(f"{f.relative_to(ROOT)}: no heading #{anchor} in {dest.relative_to(ROOT)}")
    return problems


def render_mermaid(blocks: list[tuple[str, str]]) -> list[str]:
    from playwright.sync_api import sync_playwright  # noqa: PLC0415 (only this step needs a browser)

    if not MERMAID_JS.exists():
        raise SystemExit("mermaid.js missing: run `tools/fetch.py mermaid`")
    problems = []
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        page = browser.new_page()
        page.set_content("<html><body><div id='out'></div></body></html>")
        page.add_script_tag(path=str(MERMAID_JS))
        page.evaluate("() => mermaid.initialize({startOnLoad: false, securityLevel: 'strict'})")
        for i, (where, code) in enumerate(blocks):
            err = page.evaluate(
                """async ([id, code]) => {
                    try { await mermaid.render(id, code); return null; }
                    catch (e) { return String(e && e.message ? e.message : e); }
                }""",
                [f"d{i}", code],
            )
            if err:
                problems.append(f"{where}: mermaid does not render: {err.splitlines()[0][:200]}")
        browser.close()
    return problems


def main() -> int:
    files = markdown_files()
    blocks: list[tuple[str, str]] = []
    per_file: dict[str, int] = {}
    for f in files:
        found = FENCE.findall(f.read_text(encoding="utf-8"))
        rel = str(f.relative_to(ROOT))
        per_file[rel] = len(found)
        blocks += [(f"{rel} (diagram {k + 1})", code) for k, code in enumerate(found)]
    problems = check_links(files)
    problems += render_mermaid(blocks)
    chapters = sorted((ROOT / "docs" / "learn").glob("[0-9][0-9]-*.md"))
    adrs = sorted((ROOT / "docs" / "adr").glob("[0-9][0-9][0-9][0-9]-*.md"))
    charts = sorted((ROOT / "docs" / "_generated" / "charts").glob("*.png"))
    thin = {str(c.relative_to(ROOT)): per_file.get(str(c.relative_to(ROOT)), 0) for c in chapters
            if per_file.get(str(c.relative_to(ROOT)), 0) < MIN["mermaid_per_chapter"]}  # fmt: skip
    counts: dict[str, Any] = {"mermaid_total": len(blocks), "chapters": len(chapters), "adrs": len(adrs),
                              "charts": len(charts), "chapters_under_3_diagrams": thin,
                              "mermaid_per_file": {k: v for k, v in per_file.items() if v}}  # fmt: skip
    for key in ("mermaid_total", "chapters", "adrs", "charts"):
        if counts[key] < MIN[key]:
            problems.append(f"{key}: {counts[key]} < {MIN[key]}")
    if thin:
        problems.append(f"chapters with fewer than {MIN['mermaid_per_chapter']} diagrams: {thin}")
    counts["problems"] = problems
    out = ROOT / "docs" / "_generated" / "docs-check.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(counts, indent=2) + "\n")
    print(f"mermaid {counts['mermaid_total']} rendered, chapters {counts['chapters']}, ADRs {counts['adrs']}, "
          f"charts {counts['charts']}, {len(files)} files link-checked")  # fmt: skip
    for p in problems:
        print(f"FAIL {p}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
