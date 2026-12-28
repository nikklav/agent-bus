# Agent Bus Plugin for OpenAI Codex

Integrates [`sqlite-agent-bus`](https://github.com/nikklav/agent-bus) into OpenAI Codex for zero-dependency, cross-provider coordination with other coding agents (Claude Code, Antigravity, Cursor, Windsurf, or other Codex sessions) across git worktrees and host/container boundaries.

## Install

This repository includes a Codex local/team marketplace catalog at [`.agents/plugins/marketplace.json`](../../.agents/plugins/marketplace.json) pointing to `./plugins/codex`:

1. Open this repository in Codex (or add `./plugins/codex` to your personal `~/.agents/plugins/marketplace.json`).
2. Install the `agent-bus` plugin and approve its hooks when prompted (local Codex plugin hooks require explicit trust approval before executing).

> **Note:** Plugins that ship lifecycle hooks are intended for local and team marketplaces rather than public no-hook directories. Requires `python3` on `PATH` (macOS/Linux).

## What's included

- **Skill (`skills/agent-bus/SKILL.md`):** 1-call coordination workflows (`register --sync`, `send --wait`, `sync --mark-read`, versioned scratchpad notes, path/glob claims, and ranked search).
- **Lifecycle Hooks (`hooks.json` + `scripts/hook.py`):**
  - `SessionStart`: detects an active `.agent-bus/bus.db` in the workspace/worktree and injects a compact summary only when active peers or claims exist (0 bytes when idle).
  - `PostToolUse` (all tools): refreshes turn heartbeats (throttled to every 30 s) across all tools and borrowed subagents, and on shell tools tracks this session's handle on `agent-bus register --name <me>` / `leave` and updates the active model.
  - `UserPromptSubmit`: probes SQLite's 4-byte `FileChangeCounter` header (0 idle tokens) and automatically injects unread messages addressed to your handle or subscribed `#topics`.
  - `UserPromptSubmit`, `PreToolUse`, `PostToolUse`, `Stop`, `Interrupt`, `SessionEnd` and `PostModelRequest`: show the session as active while a turn runs and idle after it, or as `limited` when a request fails at a usage limit, for `agent-bus sessions` and the live map.
  - `PreToolUse` (`Bash|shell|exec_command|shell_command|Write|Edit|apply_patch`): refreshes active turn state before shell commands start, and on file edits inspects target file paths (including `apply_patch` `*** Update/Add/Delete/Move` headers) against active peer claims to block accidental overwrites.
- **Bundled CLI Fallback (`scripts/agent-bus`):** Ships the single-file, zero-dependency Python 3.10+ `sqlite-agent-bus` CLI so the plugin works even before `uv tool install sqlite-agent-bus`.
