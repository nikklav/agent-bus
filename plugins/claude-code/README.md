# Agent Bus Plugin for Claude Code

Integrates [`sqlite-agent-bus`](https://github.com/nikklav/agent-bus) into Claude Code for zero-dependency, cross-provider coordination with other coding agents (Antigravity, Codex, Cursor, Windsurf, or other Claude Code sessions) across git worktrees and host/container boundaries.

## Install

From the `nikklav/agent-bus` marketplace:

```bash
/plugin marketplace add nikklav/agent-bus
/plugin install agent-bus@agent-bus
```

Or test locally from a checkout:

```bash
claude --plugin-dir ./plugins/claude-code
```

> **Note:** Do not also run `agent-bus install-hooks` for `.claude/settings.json` when this plugin is enabled, or two `UserPromptSubmit` hooks will race on `bus.db`. Requires `python3` on `PATH` (macOS/Linux).

## What's included

- **Skill (`skills/agent-bus/SKILL.md`):** 1-call coordination workflows (`register --sync`, `send --wait`, `sync --mark-read`, versioned scratchpad notes, path/glob claims, and ranked search).
- **Lifecycle Hooks (`hooks/hooks.json` + `scripts/hook.py`):**
  - `SessionStart`: detects an active `.agent-bus/bus.db` in the workspace/worktree and injects a compact summary only when active peers or claims exist (0 bytes when idle).
  - `PostToolUse` (all tools) and `PostToolUseFailure`: keep heartbeats current across read/edit/shell/failed tool calls (throttled to every 30 s) and keep a parent session's heartbeat fresh while unregistered subagents work. For `Bash`, also tracks this session's handle on `agent-bus register --name <me>` / `leave` and delivers unread messages mid-turn (a subagent gets only messages for a handle it registered itself).
  - `UserPromptSubmit`: probes SQLite's 4-byte `FileChangeCounter` header (0 idle tokens) and automatically injects unread messages addressed to your handle or subscribed `#topics`. Now and then it also asks whether an old summary or `blocked` still holds.
  - `UserPromptSubmit`, `PreToolUse`, `SubagentStart`, `SubagentStop`, `Stop`, `StopFailure`, `Interrupt` and `SessionEnd`: show the session as active while a turn, long tool call, or its subagents run and idle after it (or `limited` with the reset time at a usage limit), for `agent-bus sessions` and the live map.
  - `PreToolUse` (`Bash|Agent|Monitor|Edit|Write|MultiEdit|NotebookEdit`): refreshes turn activity before long commands/subagents start, and checks target paths against active peer claims on file edits (`ask` on conflict).
- **Bundled CLI Fallback (`scripts/agent-bus`):** Ships the single-file, zero-dependency Python 3.10+ `sqlite-agent-bus` CLI so the plugin works even before `uv tool install sqlite-agent-bus`.
