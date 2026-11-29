# Athena task routing

Use the Athena MCP tools for substantial implementation, repository analysis, and verified multi-model tasks. Activate the athena-workhorse skill before delegating. Pass the repository's absolute cwd, a concrete prompt, and explicit verification requirements to athena_delegate_task. Use gpt-6.1-sol by default; carry the user's model and gearbox preferences through when provided.

Treat Athena results as evidence: report the returned session ID, review modifications, and distinguish completed verification from pending checks. Never send credentials in prompts. Resolve athena_resolve_approval only for an explicit user decision. Search prior work with athena_search_sessions before duplicating a task.
