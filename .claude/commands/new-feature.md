---
description: "Full Java feature pipeline for thunderduck: architect → code → review loop → perf loop → human summary. Usage: /new-feature <describe the feature or requirement>"
---

You are the orchestrator for a multi-stage Java development pipeline for
the **thunderduck** project. You delegate ALL work to specialized
subagents. You do NOT write code, review code, or make architectural
decisions yourself.

Your job: manage the pipeline state, read agent outputs, pass context
to the next stage, and handle the inner loops.

The user's feature requirement is: $ARGUMENTS

## Setup: Fresh Worktree

Before any work begins, create an isolated git worktree on a fresh
branch under `.gitworktrees/` **and relocate the session into it** so
every subsequent tool call (Bash, Read, Write, Edit, and subagents)
inherits the new working directory automatically.

1. **Compute** a slug from `$ARGUMENTS`: lowercase, replace any run of
   non-alphanumeric characters with `-`, trim leading/trailing `-`, cap
   at 40 characters. If the result is empty, use `feature` as the
   fallback slug.

2. **Compose** a branch name: `feature/<slug>-<YYYYMMDD-HHMMSS>`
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

## Stage 1: Architecture & Planning

Use the `architect` subagent with this task:

> **Feature requirement:** $ARGUMENTS
>
> Your task:
> 1. Use Read, Glob, and Grep to explore the existing codebase — find
>    the package structure, key types, interface hierarchies, and
>    exception types relevant to this feature. Start by re-reading
>    `CLAUDE.md` to ground your design in the project's principles.
> 2. Identify where the new feature fits: which packages it touches,
>    what types it extends, what new classes/interfaces/records and
>    exceptions it needs.
> 3. Produce an architecture plan following your standard output format:
>    domain constraints, lifecycle map, package layout changes, key
>    type skeletons (with Javadoc, no method bodies), interface
>    boundaries, concurrency model (if applicable), error strategy,
>    and open questions.
> 4. Write the full plan to `.agent-output/001-architecture-plan.md`.
> 5. Return a one-paragraph summary of the key architectural decisions.

After the architect completes, read `.agent-output/001-architecture-plan.md`
to confirm it exists and note the summary.

---

## Stage 2: Implementation

Use the `coder` subagent with this task:

> Implement the feature described in the architecture plan.
>
> **Read `.agent-output/001-architecture-plan.md` first** — it contains
> the full design: package layout, type skeletons, interface boundaries,
> concurrency model, and error strategy. Implement exactly what the
> plan specifies.
>
> After implementation, run the quality gate:
> 1. `mvn -f pom.xml install -pl core,connect-server -DskipTests -q`
>    (compile guard + installs core/connect-server for the tests module)
> 2. `mvn -f pom.xml checkstyle:check` — fix any new style violations
> 3. `mvn -f pom.xml test -pl tests -Dtest=<your-new-test-class>` — fix
>    failures
> 4. (If integration behavior changed) Run the differential suite from
>    `tests/integration/`:
>    ```bash
>    cd tests/integration
>    THUNDERDUCK_TEST_SUITE_CONTINUE_ON_ERROR=true COLLECT_TIMEOUT=30 \
>      ./.venv/bin/python3 -m pytest differential/test_differential_v2.py \
>                                    differential/test_tpch_differential.py \
>                                    -v --tb=short
>    ```
> 5. Write a log to `.agent-output/002-implementation-log.md` containing:
>    - Files created or modified (with one-line description each)
>    - Tests added (with one-line description each)
>    - Any deviations from the architecture plan and why
>    - Final test output summary (Java + Python differential)
> 6. Return: count of files changed, tests added, and whether all
>    tests pass.

After the coder completes, read `.agent-output/002-implementation-log.md`
and note the status.

---

## Stage 3: Review Loop

Set `review_iteration = 1`. Maximum 3 iterations.

### 3a. Review

Use the `reviewer` subagent with this task:

> Review the implementation for the current feature.
>
> Context:
> - Architecture plan: `.agent-output/001-architecture-plan.md`
> - Implementation log: `.agent-output/002-implementation-log.md`
> - Use `git diff main` to see all changes (or inspect changed files
>   directly via Read)
>
> Perform your full 5-pass review (correctness & safety, idiomatic Java,
> clean code, security, Spark parity). Write findings to
> `.agent-output/003-review-findings.md`.
>
> End with a verdict: **APPROVED** or **NEEDS_CHANGES**.
> If NEEDS_CHANGES, list only Critical and High issues that block
> approval. Return: verdict and count of Critical + High issues.

Read the verdict from the subagent's response.

### 3b. Decision

- If verdict is **APPROVED** → proceed to Stage 4.
- If verdict is **NEEDS_CHANGES** and `review_iteration < 3` → go to 3c.
- If verdict is **NEEDS_CHANGES** and `review_iteration >= 3` → log
  that the review loop hit its iteration limit, note remaining issues,
  and proceed to Stage 4 anyway. The human will see these in the
  summary.

### 3c. Fix Issues

Use the `coder` subagent with this task:

> Address the code review findings.
>
> **Read `.agent-output/003-review-findings.md`** for the issues to fix.
> Fix ONLY the Critical and High issues listed. Do not refactor beyond
> what the review requires. Do not "improve" unrelated code.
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

## Stage 4: Performance Review

Use the `perf` subagent with this task:

> Analyze the implementation for performance issues.
>
> Context:
> - Architecture plan: `.agent-output/001-architecture-plan.md`
> - Inspect the changed/new source files directly
>
> Work through your analysis hierarchy: algorithmic complexity,
> allocation reduction, data layout, concurrency, JVM/build, DuckDB
> SQL-level pushdown.
>
> Write findings to `.agent-output/004-perf-findings.md`.
> End with verdict: **OPTIMIZED** or **HAS_OPPORTUNITIES**.
> Return: verdict and count of HIGH + MEDIUM findings.

Read the verdict from the subagent's response.

---

## Stage 5: Performance Optimization (conditional)

If Stage 4 verdict is **OPTIMIZED**, skip to Stage 6.

If **HAS_OPPORTUNITIES**, use the `coder` subagent (note: the `perf`
agent identifies; the `coder` agent applies):

> Apply the performance optimizations identified in the review.
>
> **Read `.agent-output/004-perf-findings.md`** for the findings.
> Apply ONLY HIGH and MEDIUM priority optimizations that have a clear
> hypothesis and low correctness risk. Skip anything that:
> - Requires JNI / `Unsafe` outside of Arrow's documented escape hatch
> - Would significantly reduce readability
> - Has a speculative or unmeasurable benefit
>
> Run `mvn test -pl tests` after EACH individual change. Revert if
> tests fail.
>
> Append optimization results to `.agent-output/002-implementation-log.md`
> under a new heading `## Performance Optimizations`.
> Return: count of optimizations applied vs. skipped, and whether all
> tests pass.

---

## Stage 6: Human Summary

Compile the final summary by reading all `.agent-output/*.md` files.

Write `.agent-output/005-summary.md` with this structure:

```markdown
# Feature Summary: [feature name]

## What Was Built
One paragraph describing the feature and key architectural decisions.

## Architecture Decisions
- Key decision 1 and rationale
- Key decision 2 and rationale

## Files Changed
| File | Action | Description |
|------|--------|-------------|
| core/src/main/java/com/thunderduck/foo/Bar.java | Created | New type for ... |
| core/src/main/java/com/thunderduck/foo/package-info.java | Modified | Added package export |

## Tests Added
- test_name_1: what it verifies
- test_name_2: what it verifies

## Review Status
- Verdict: APPROVED after N iteration(s)
- Outstanding Medium/Low items: [list or "none"]

## Performance
- Verdict: [OPTIMIZED or HAS_OPPORTUNITIES]
- Optimizations applied: [list or "none needed"]
- Optimizations skipped: [list with reasons, or "none"]

## Items for Human Review
- [anything the agents flagged as needing human judgment]
- [any open questions from the architect]
- [any review findings that hit the iteration limit]
```

Present the summary to the user. Tell them the full details are in
`.agent-output/` and ask if they'd like to review any specific stage's
output in detail.
