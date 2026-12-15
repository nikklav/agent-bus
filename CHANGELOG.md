# Changelog

## 0.2.0 — 2026-12-15

- **Passive wake-up hooks (`check` & `install-hooks`):** `agent-bus check --mark-read --if-registered` outputs zero bytes when idle (0 tokens, ~0.3 ms read, ~0.01 ms when no `bus.db` exists) and injects unread messages automatically when hooked into `.claude/settings.json`.
- **Zero-dependency MCP stdio server (`agent-bus mcp`):** spec-compliant JSON-RPC 2.0 MCP server in pure Python stdlib (auto-detects newline-delimited JSON and `Content-Length` framing) exposing 6 compact consolidated tools (`bus_register`, `bus_sync`, `bus_send`, `bus_note`, `bus_claim`, `bus_search`).
- **Named topic channels (`#topic`):** subscribe via `register --topic <name>` or `subscribe`/`unsubscribe`, publish via `send --to #<name>`, and inspect history via `agent-bus topic <name>`. Only subscribers receive topic messages in their unread inbox.
- **Path, directory, and glob-aware claims + git pre-commit guard:** `claim` and `check-claims` detect overlapping directory prefixes (`src/api/` vs `src/api/users.py`) and globs (`frontend/**/*.tsx`), with `agent-bus check-claims --staged` and `install-hooks --git` to block conflicting commits.
- **Code-safe ranked search (`search`):** tokenized multi-term search across messages, refs, topics, and scratchpad notes (~0.5 ms, safe on raw code identifiers, paths, and flags, zero write-trigger overhead).
- **Global skill installation (`install-skill --global`):** installs once into `~/.agents/skills/agent-bus`, `~/.claude/skills/agent-bus`, and `~/.codex/skills/agent-bus`.
- **Dead-peer protection, Markdown `export`, and live `watch`:** `send` warns when a target peer is `done` or stale (and skips hanging on `send --wait` for `done` peers); `export` renders full or per-thread/topic Markdown reports; `watch` live-tails bus activity in a terminal.
- **Automatic schema v1 → v2 migration:** existing `0.1.0` `bus.db` ledgers upgrade transparently in place.

## 0.1.0 — 2026-12-15

- Initial release of `sqlite-agent-bus` (`agent-bus` CLI and `agent_bus` Python API).
- Zero-dependency SQLite ledger with `DELETE` journaling, `BEGIN IMMEDIATE` write locking, and busy retries for safe concurrent access across host and container bind mounts.
- Pure-Python `.git` / `commondir` / `HEAD` traversal across git worktrees (no `git` subprocesses).
- One-call `register --sync`, `sync --mark-read`, `send --wait`, variadic `note get` / `claim` / `release`, and stat-gated `wait` polling.
- Bundled `SKILL.md` and `agent-bus install-skill` command.
