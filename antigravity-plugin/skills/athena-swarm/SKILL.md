---
name: athena-swarm
description: Fan out independent implementation and verification work to Athena subagents, discover provider models, and export session trajectories for review.
---

# Athena swarm operations

Use Athena's structured swarm tools when work can be split into independent, reviewable tasks. Each worker should receive a concrete slug, prompt, phase, and repository scope. Prefer isolated worktrees for edits and keep `maxConcurrency` bounded to the machine's capacity.

Call `athena_swarm_fanout` with the workspace `cwd`, a JSON array of `SubagentSpec` values, and a bounded `maxConcurrency`. Collect each `SubagentResult`, inspect failures, and verify the resulting changes before presenting a final answer.

Call `athena_discover_models` with an optional provider `baseUrl` when configured profiles are insufficient. Call `athena_export_trajectory` with a session ID and `atropos_jsonl`, `openhands_jsonl`, or `markdown` for archival, replay, or human review. Keep these artifacts outside prompt history.
