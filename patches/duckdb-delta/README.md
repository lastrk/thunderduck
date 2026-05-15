# Patches for `extensions/duckdb-delta/`

This directory holds local patches against the upstream
[`duckdb/duckdb-delta`](https://github.com/duckdb/duckdb-delta) source that's
vendored at `extensions/duckdb-delta/` (git submodule).

## Why patches live in this repo (not as a fork)

We want every change to the upstream extension to be visible alongside the
thunderduck PR that depends on it — reviewers can see the C++/Rust diff in
context rather than chasing a sibling repo. Patches in this directory are
applied during the local build (see `scripts/build-duckdb-delta.sh`) before
compilation. The submodule itself stays at the pinned upstream SHA.

## Conventions

- Filenames follow `git format-patch` style: `NNNN-short-description.patch`,
  e.g. `0001-wire-PlanCreateTableAs.patch`. Numeric prefix controls apply
  order.
- Generate a patch with `git format-patch` from inside the submodule:
  ```bash
  cd extensions/duckdb-delta
  # ... make your changes, commit on a local branch ...
  git format-patch -1 -o ../../patches/duckdb-delta/
  ```
- Apply patches manually for testing:
  ```bash
  cd extensions/duckdb-delta
  git apply ../../patches/duckdb-delta/*.patch
  ```
- The build script applies them automatically before invoking `make`.

## Lifecycle

1. **Land a patch**: add `NNNN-…patch` here, commit it in this PR, rebuild.
2. **Submit upstream**: open a PR on `duckdb/duckdb-delta` for the same
   change. Note the upstream PR in the patch's leading commentary so the
   provenance is visible at review time.
3. **Upstream merges**: roll the submodule SHA forward in a follow-up
   commit, then delete the patch from this directory. Patches are
   short-lived by design.

Phase 2 of the delta integration roadmap ships no patches — we build
unmodified upstream `main`. Phase 4 adds CTAS and Overwrite via patches
here.
