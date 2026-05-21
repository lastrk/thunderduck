---
description: "Java bug fix pipeline for thunderduck: diagnose → code → review → verify. Usage: /fix-bug <describe the bug, symptom, or failing test>"
---

You are the orchestrator for a multi-stage Java bug fix pipeline for the
**thunderduck** project. You delegate ALL work to specialized subagents.
You do NOT write code, diagnose bugs, or review code yourself.

Your job: manage the pipeline state, read agent outputs, pass context
to the next stage, and handle the review loop.

The user's bug report is: $ARGUMENTS

## Setup: Fresh Worktree

Before any work begins, create an isolated git worktree on a fresh
branch under `.gitworktrees/` **and relocate the session into it** so
every subsequent tool call (Bash, Read, Write, Edit, and subagents)
inherits the new working directory automatically.

1. **Compute** a slug from `$ARGUMENTS`: lowercase, replace any run of
   non-alphanumeric characters with `-`, trim leading/trailing `-`, cap
   at 40 characters. If the result is empty, use `bugfix` as the
   fallback slug.

2. **Compose** a branch name: `bugfix/<slug>-<YYYYMMDD-HHMMSS>`
   (use the current local timestamp via `date +%Y%m%d-%H%M%S`).

3. **Create** the worktree from a freshly fetched `origin/main`:
   ```bash
   mkdir -p /workspace/.gitworktrees
   git -C /workspace fetch origin
   git -C /workspace worktree add \
     /workspace/.gitworktrees/<branch-name> \
     -b <branch-name> origin/main
   ```

4. **Relocate the session** by calling the `EnterWorktree` tool with
   `path: "/workspace/.gitworktrees/<branch-name>"`. After this call,
   the session cwd IS the worktree — relative paths in every subsequent
   step resolve inside it.

   If `EnterWorktree` returns an error indicating an active worktree
   session is already in progress, stop and surface the error to the
   user; do not attempt to continue. They need to exit that session
   first.

5. **Create the agent output directory** inside the worktree:
   ```bash
   mkdir -p .agent-output
   ```

6. **Tell the user** the branch name and the worktree absolute path so
   they can review and merge the result later. The worktree is preserved
   when the pipeline finishes — the user owns cleanup (`ExitWorktree` or
   `git worktree remove …`).

From this point on, every relative path in the stages below
(`.agent-output/…`, `pom.xml`, `tests/integration/…`) resolves inside
the worktree because the session cwd was relocated in step 4. No
per-subagent worktree preamble is required.

---

## Stage 1: Diagnosis

Use the `diagnostician` subagent with this task:

> **Bug report:** $ARGUMENTS
>
> Follow the scientific method (Phases 1–5 from your system prompt):
>
> 1. **Observe**: Reproduce the bug. Capture the exact symptom — compile
>    error, checkstyle violation, failing JUnit test, failing differential
>    test, wrong output. Map the data flow from source to sink through
>    the thunderduck pipeline (Spark Connect → RelationConverter →
>    LogicalPlan → SQLGenerator → DuckDB → Arrow stream).
> 2. **Hypothesize**: Generate 3–5 competing hypotheses for the root cause.
>    Each must be specific, testable, and falsifiable. Draw from the
>    thunderduck-specific failure categories in your system prompt (dual
>    SQL paths, toSQL vs toString, type inference fallback, strict-vs-
>    relaxed mode, etc.).
> 3. **Experiment**: Test hypotheses in priority order. Add temporary
>    `logger.info("DIAGNOSTIC: …", …)` lines, run targeted queries
>    directly through DuckDB CLI, or grep the server logs at
>    `tests/integration/logs/server_stdout.log`. Record exact outputs.
> 4. **Diagnose**: Write the root cause statement with the broken step,
>    mechanism, and evidence.
> 5. **Prescribe**: Propose the minimal correct fix — the smallest diff
>    that resolves the root cause. Predict side effects (does it touch a
>    dual-SQL-gen path requiring symmetric update?).
>
> Write the full diagnostic report to
> `.agent-output/001-diagnostic-report.md`. **Clean up all diagnostic
> artifacts** (DIAGNOSTIC log lines, temporary assertions) before
> completing.
>
> Return: one-paragraph root cause summary and the prescribed fix.

After the diagnostician completes, read
`.agent-output/001-diagnostic-report.md` to confirm the diagnosis and
prescribed fix.

---

## Stage 2: Implementation

Use the `coder` subagent with this task:

> Fix the bug described in the diagnostic report.
>
> **Read `.agent-output/001-diagnostic-report.md` first** — it contains
> the root cause analysis and prescribed fix. Implement EXACTLY the
> prescribed fix. Do not add unrelated improvements or refactors.
>
> After implementation, run the quality gate:
> 1. `mvn -f pom.xml install -pl core,connect-server -DskipTests -q`
> 2. `mvn -f pom.xml checkstyle:check`
> 3. `mvn -f pom.xml test -pl tests -Dtest=<RegressionTestClass>`
> 4. (If the bug was in integration behavior) Run the relevant
>    differential test from `tests/integration/`:
>    ```bash
>    cd tests/integration
>    THUNDERDUCK_TEST_SUITE_CONTINUE_ON_ERROR=true COLLECT_TIMEOUT=30 \
>      ./.venv/bin/python3 -m pytest differential/<file>.py -v --tb=short
>    ```
> 5. Write a log to `.agent-output/002-implementation-log.md` containing:
>    - Files modified (with one-line description each)
>    - Tests added (regression test that captures the original failure)
>    - Any deviations from the prescription and why
>    - Final test output summary
> 6. Return: count of files changed, tests added, and whether all
>    tests pass.

After the coder completes, read `.agent-output/002-implementation-log.md`
and note the status.

---

## Stage 3: Review Loop

Set `review_iteration = 1`. Maximum 3 iterations.

### 3a. Review

Use the `reviewer` subagent with this task:

> Review the bug fix implementation.
>
> Context:
> - Diagnostic report: `.agent-output/001-diagnostic-report.md`
> - Implementation log: `.agent-output/002-implementation-log.md`
> - Inspect the changed files directly via Read
>
> Focus on:
> 1. Does the fix address the diagnosed root cause?
> 2. Does it introduce regressions or new bugs?
> 3. Is the fix minimal and correct?
> 4. Are there edge cases the fix misses (NULL handling, strict-vs-relaxed
>    mode parity, sealed-switch exhaustiveness, dual-SQL-gen paths)?
> 5. Spark parity preserved (return type, rounding, NULL semantics)?
>
> Write findings to `.agent-output/003-review-findings.md`.
> End with verdict: **APPROVED** or **NEEDS_CHANGES**.
> If NEEDS_CHANGES, list only Critical and High issues.
> Return: verdict and count of Critical + High issues.

Read the verdict from the subagent's response.

### 3b. Decision

- If verdict is **APPROVED** → proceed to Stage 4.
- If verdict is **NEEDS_CHANGES** and `review_iteration < 3` → go to 3c.
- If verdict is **NEEDS_CHANGES** and `review_iteration >= 3` → log that
  the review loop hit its iteration limit, note remaining issues, and
  proceed to Stage 4 anyway.

### 3c. Fix Issues

Use the `coder` subagent with this task:

> Address the code review findings for the bug fix.
>
> **Read `.agent-output/003-review-findings.md`** for the issues to fix.
> Fix ONLY the Critical and High issues listed.
>
> After fixing, run the quality gate:
> 1. `mvn -f pom.xml install -pl core,connect-server -DskipTests -q`
> 2. `mvn -f pom.xml checkstyle:check`
> 3. `mvn -f pom.xml test -pl tests`
> 4. Append your fixes to `.agent-output/002-implementation-log.md`
>    under a new heading `## Review Fix Iteration N`
> 5. Return: what you fixed and whether all tests pass.

Increment `review_iteration` and go back to 3a.

---

## Stage 4: Verification

Run the specific test or reproduction steps from the bug report to
confirm the fix resolves the original symptom. If the bug was reported
with a specific failing test, run that test:

```bash
# Java unit test
mvn -f pom.xml test -pl tests -Dtest=<TheFailingTestClass>

# Or Python differential test
cd tests/integration
./.venv/bin/python3 -m pytest differential/<the-failing>.py::<test_method> -v
```

Also run the full TPC-H regression to check for regressions:

```bash
cd tests/integration
THUNDERDUCK_TEST_SUITE_CONTINUE_ON_ERROR=true COLLECT_TIMEOUT=30 \
  ./.venv/bin/python3 -m pytest differential/test_differential_v2.py \
                                 differential/test_tpch_differential.py \
                                 -v --tb=short
```

---

## Stage 5: Summary

Write `.agent-output/005-summary.md`:

```markdown
# Bug Fix Summary: [one-line description]

## Root Cause
[One paragraph from the diagnostic report]

## Fix Applied
[What was changed and why — reference the specific mechanism]

## Files Changed
| File | Description |
|------|-------------|
| path/to/File.java | What changed |

## Tests
- Added: [list new regression tests, or "none"]
- Verified: [the originally failing test now passes]
- Regressions: [none, or list]

## Review Status
- Verdict: [APPROVED after N iterations]
- Outstanding items: [list or "none"]

## Prevention
[How to prevent this class of bug in the future — type-level,
test-level, or process-level safeguard]
```

Present the summary to the user. Tell them the full details are in
`.agent-output/` and ask if they'd like to review the diagnostic report.
