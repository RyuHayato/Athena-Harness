---
name: athena-eval
description: Run pass@k and pass^k benchmark suites against Athena, query the persistent workspace memory graph, and record bug postmortems or command recipes from eval failures.
---

# Athena benchmark and memory operations

Use Athena's eval engine when work must be verified against a repeatable benchmark suite instead of a single manual run. Suites are lists of `EvalTaskSpec` values: `{id, prompt, seed_files, assertions, timeout_secs}`. Assertions are `exit_code_zero`, `file_contains`, `file_exists`, or `response_contains` checks evaluated after each trial. Every suite yields an `EvalSuiteReport` with per-case `pass@1`, `pass@k` (any of k trials passing), and `pass^k` (all k trials passing, a consistency signal), plus suite means.

## Running suites

- CLI: `athena bench --suite <JSON_PATH> --k 1 --max-concurrency 4` renders a table; add `--output <REPORT_PATH>` to persist the JSON report and `--output-format json` to print it.
- MCP: call `athena_run_benchmark` with `tasks`, optional `k` (default 1) and `maxConcurrency` (default 4).
- Gateway: `POST /v1/bench` accepts `{"tasks":[...],"k":1,"max_concurrency":4}` and the dashboard at `GET /dashboard` renders results.

Keep `k` small (1-3) for expensive tasks; use `pass^k` when you need deterministic, reproducible behavior across trials, and `pass@k` to measure whether some attempt succeeds. Stay under 64 for both `k` and concurrency.

## Memory graph

Persist what a run taught you so future sessions start smarter:

- MCP `athena_memory_remember` with `category` (`architecture-fact`, `user-preference`, `bug-postmortem`, `command-recipe`), `key`, and `content`; pass `"global": true` only for workspace-independent facts.
- MCP `athena_memory_recall` with `query`, optional `category` filter, `limit` (default 10), and `global` scope toggle.
- CLI equivalents: `athena memory remember --category bug-postmortem --key <KEY> --content <TEXT>`, `athena memory recall <QUERY>`, `athena memory forget <ID>`.

After a benchmark failure, record a `bug-postmortem` entry keyed by the failure signature; after discovering a working verification command, record a `command-recipe`. Recall before delegating similar work to avoid repeating failures.
