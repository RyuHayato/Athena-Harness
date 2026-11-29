---
name: athena-workhorse
description: Delegate substantial implementation, repository analysis, and verified multi-model work to Athena Harness with gpt-6.1-sol.
---

# Delegate to Athena

Use this skill for substantial coding, investigation, and long-running implementation work that benefits from a persistent Athena session. The plugin's MCP server runs locally as athena mcp serve. Install the Athena executable in PATH first, then run athena plugin validate <plugin-directory> and athena doctor.

1. Gather the task, absolute repository cwd, constraints, model preference, and expected checks. Avoid copying secrets or unrelated private context.
2. Call athena_search_sessions with a short repository or task query to find reusable context.
3. Call athena_delegate_task with prompt and cwd. The default workhorse is gpt-6.1-sol. Supply a model when the user requests an Anthropic or configured custom endpoint profile. State effort, tier, and verification expectations in the prompt when orchestration requires them.
4. Preserve the returned session ID for follow-up work. Review tool results and verification evidence before reporting completion. For independent multi-model tasks, create independent sessions with clear, disjoint write scopes; reconcile their outputs before concluding.
5. When a tool requests approval, present the exact command or path and resolve it with athena_resolve_approval only after the user decides. Never grant blanket permission on the user's behalf.

For headless usage: athena -p "Implement and verify the requested change" --model gpt-6.1-sol --effort high --tier standard --output-format stream-json. Each stdout line is a structured HarnessEvent. Use --resume <SESSION_ID> to continue a session and -w to request an isolated Git worktree. athena acp serve exposes ACP to compatible IDE clients; athena mcp serve reserves stdout for JSON-RPC.
