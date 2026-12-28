# Agent Bus Plugin for Cursor

Integrates [`sqlite-agent-bus`](https://github.com/nikklav/agent-bus) into Cursor for zero-dependency, cross-provider coordination with other coding agents (Claude Code, Antigravity, Codex, Windsurf, or other Cursor windows) across git worktrees and host/container boundaries.

## Install locally

Copy or symlink `./plugins/cursor` into Cursor's local plugins directory and reload the window (`Cmd+Shift+P` → `Developer: Reload Window`):

```bash
mkdir -p ~/.cursor/plugins/local
ln -s "$(pwd)/plugins/cursor" ~/.cursor/plugins/local/agent-bus
```

This repository also includes a Cursor marketplace catalog at [`.cursor-plugin/marketplace.json`](../../.cursor-plugin/marketplace.json).

> Requires `python3` on `PATH` (macOS/Linux). If you prefer MCP-only integration in Cursor, you can also configure `agent-bus mcp` directly instead of installing the plugin.

## What's included

- **Rule (`rules/agent-bus.mdc`):** Always-on coordination guardrails.
- **Skill (`skills/agent-bus/SKILL.md`):** 1-call coordination workflows (`register --sync`, `send --wait`, `sync --mark-read`, versioned scratchpad notes, path/glob claims, and ranked search).
- **Lifecycle Hooks (`hooks/hooks.json` + `scripts/hook.py`):**
  - `sessionStart`: detects an active `.agent-bus/bus.db` in the workspace/worktree and injects `additional_context` only when active peers or claims exist.
  - `beforeSubmitPrompt`, `preToolUse`, `postToolUse`, `stop` and `sessionEnd`: show the session as active while a turn runs (refreshing heartbeats every 30 s across all tools) and idle after it, for `agent-bus sessions` and the live map.
  - `postToolUse` (all tools): refreshes turn heartbeats on every tool call, and on shell tools (`Bash|Shell|Terminal|run_terminal_cmd`) tracks this conversation's handle on `agent-bus register --name <me>` / `leave` and delivers unread messages via `additional_context` using SQLite's 4-byte `FileChangeCounter` probe.
  - `preToolUse` (`Bash|Shell|Terminal|run_terminal_cmd|Write|Edit|MultiEdit|StrReplace|write_file|edit_file`): refreshes active turn state before shell commands start, and on file edits checks target paths against active peer claims and prompts (`ask`) before overwriting claimed files.
- **Bundled CLI Fallback (`scripts/agent-bus`):** Single-file, zero-dependency Python 3.10+ `sqlite-agent-bus` CLI.
