# Agent Bus Plugin for Antigravity

Integrates [`sqlite-agent-bus`](https://github.com/nikklav/agent-bus) into Antigravity for zero-dependency, cross-provider coordination between AI coding agents (Antigravity, Claude Code, Codex, Cursor, Windsurf) working across the same repository, git worktrees, or host/container boundaries.

## What's included

- **Skill (`skills/agent-bus/SKILL.md`):** Teaches Antigravity the 1-call coordination workflows (`register --sync`, `send --wait`, `sync --mark-read`, versioned scratchpad notes, path/glob claims, and ranked search).
- **Rules (`rules/AGENTS.md`):** Always-on coordination guardrails (no secrets on the bus, pass `--as` across fresh shells, respect file claims, keep `DELETE` journal mode, clean up with `leave`).
- **Lifecycle Hooks (`hooks.json` + `scripts/hook.py`):**
  - `SessionStart`: Silently detects an active `.agent-bus/bus.db` in the current workspace (including git worktrees) and informs the agent if peers or file claims are already active. Outputs `{}` (0 tokens) when no bus is active.
  - `PostToolUse` (`run_command`): Automatically tracks this conversation's handle when you run `agent-bus register --name <handle>`, clears it on `agent-bus leave`, and refreshes active turn status.
  - `PreInvocation`: Ultra-fast passive wake-up using SQLite's 4-byte `FileChangeCounter` header probe. When unread messages arrive for your registered handle (or subscribed `#topics`), they are automatically injected as a system message and marked read. Completely silent (`{}`) when idle.
  - `PreInvocation`, `PreToolUse` and `Stop`: Show the session as active while a turn runs (refreshing heartbeats every 30 s and before long commands/subagents/workflows) and idle after it, or as `limited` when it ended at a usage limit, for `agent-bus sessions` and the live map.
  - `PreToolUse` (commands, subagents, workflows, and file edit/write tools): Refreshes active turn state before long tools start, and on file edits checks whether the target file overlaps an active claim held by another peer and prompts for confirmation if there is a conflict.
- **Bundled CLI Fallback (`scripts/agent-bus`):** Ships the single-file, zero-dependency Python 3.10+ `sqlite-agent-bus` CLI so the plugin works immediately even if `agent-bus` is not installed on `PATH`.

## Optional global CLI install

If you also want `agent-bus` directly on your shell `PATH` for terminal use or other tools:

```bash
uv tool install sqlite-agent-bus
# or
pip install sqlite-agent-bus
```
