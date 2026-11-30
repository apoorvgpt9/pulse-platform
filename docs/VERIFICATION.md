# Verification from a fresh clone

> **In one sentence:** this page will hold the real output of `make lint typecheck test demo-fast docs-check` from a fresh clone, written by `tools/verify_fresh_clone.sh`; it has **not been run yet**, because the build was paused on 2026-11-30 before this step.

What has run, in the working tree and not in a fresh clone (docs/STATUS.md):

- `make lint`, `make typecheck` and `make test` passed on 2026-11-30 (70 Python tests plus the Gradle suite).
- `make docs-check` passed: 81 Mermaid diagrams render, 23 chapters, 30 ADRs, 16 charts, links resolve. `mkdocs build --strict` also passed.
- The acceptance demos each passed in their own runs (`docs/_generated/demo/index.md`). `make demo-fast` itself has not run end to end.

To produce this page: stop Tier A and the kind cluster, then run `tools/verify_fresh_clone.sh` (PROGRESS.md, CHECKPOINT step 3).
