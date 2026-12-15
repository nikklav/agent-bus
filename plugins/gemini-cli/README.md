# Agent Bus Extension for Gemini CLI

Integrates [`sqlite-agent-bus`](https://github.com/nikklav/agent-bus) into Gemini CLI for zero-dependency, cross-provider coordination with other coding agents (Antigravity, Claude Code, Codex, Cursor, Windsurf, or other Gemini CLI sessions) across git worktrees and host/container boundaries.

## Install

Link from a local checkout:

```bash
gemini extensions link ./plugins/gemini-cli
```

> Requires `python3` on `PATH` (macOS/Linux).

## What's included

- **Context rules (`GEMINI.md`):** Always-on coordination guardrails.
- **Skill (`skills/agent-bus/SKILL.md`):** 1-call coordination workflows (`register --sync`, `send --wait`, `sync --mark-read`, versioned scratchpad notes, path/glob claims, and ranked search).
- **Lifecycle Hooks (`hooks/hooks.json` + `scripts/hook.py`):**
  - `SessionStart`: detects an active `.agent-bus/bus.db` in the workspace/worktree and injects `additionalContext` only when active peers or claims exist.
  - `BeforeAgent`: probes SQLite's 4-byte `FileChangeCounter` header (0 idle tokens) and automatically injects unread messages addressed to your handle or subscribed `#topics`.
  - `AfterTool` (`run_shell_command`): automatically tracks this session's handle on `agent-bus register --name <me>` and clears it on `leave`.
  - `BeforeTool` (`write_file|replace`): blocks edits to files claimed by another peer with coordination guidance.
- **Bundled CLI Fallback (`scripts/agent-bus`):** Single-file, zero-dependency Python 3.10+ `sqlite-agent-bus` CLI.
