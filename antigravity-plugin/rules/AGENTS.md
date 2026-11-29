# Athena task routing

Use the Athena MCP tools for substantial implementation, repository analysis, and verified multi-model tasks. Activate the athena-workhorse skill before delegating. Pass the repository's absolute cwd, a concrete prompt, and explicit verification requirements to athena_delegate_task. Use gpt-6.1-sol by default; carry the user's model and gearbox preferences through when provided.

Split independent implementation, verification, or research with `athena_swarm_fanout`; give each worker a narrow scope and request isolated worktrees when edits may overlap. Use `athena_discover_models` to inspect runtime provider capabilities and `athena_export_trajectory` to produce Atropos, OpenHands, or Markdown review artifacts.

Treat Athena results as evidence: report the returned session ID, review modifications, and distinguish completed verification from pending checks. Never send credentials in prompts. Resolve athena_resolve_approval only for an explicit user decision. Search prior work with athena_search_sessions before duplicating a task.

Available CLI bridges are `agy`, `claude-cli`, and `codex-cli`. Use `athena_swarm_fanout` for independent tasks, `athena_discover_models` to inspect runtime model options, and `athena_export_trajectory` for Atropos, OpenHands, or Markdown handoffs.
