# Changelog

## 0.1.0 — 2026-12-15

- Initial release of `sqlite-agent-bus` (`agent-bus` CLI and `agent_bus` Python API).
- Zero-dependency SQLite ledger with `DELETE` journaling, `BEGIN IMMEDIATE` write locking, and busy retries for safe concurrent access across host and container bind mounts.
- Pure-Python `.git` / `commondir` / `HEAD` traversal across git worktrees (no `git` subprocesses).
- One-call `register --sync`, `sync --mark-read`, `send --wait`, variadic `note get` / `claim` / `release`, and stat-gated `wait` polling.
- Bundled `SKILL.md` and `agent-bus install-skill` command.
