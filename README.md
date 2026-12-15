# agent-bus

Fast, zero-dependency SQLite coordination bus for AI coding agents working across different apps (**Claude Code**, **Antigravity**, **Codex**, **Cursor**, **Windsurf**, etc.), git worktrees, and host/container boundaries.

## Why

Multi-agent features inside a single IDE or CLI only coordinate agents from that one vendor. When you run Claude Code in one terminal, Codex in a worktree, and Antigravity or Cursor in an editor on the same repo, they have no shared way to discover each other, exchange structured requests/replies, share a living scratchpad, or avoid editing the same file at once.

`agent-bus` gives every agent a tiny, sub-millisecond SQLite ledger in `<main-checkout>/.agent-bus/bus.db` plus a compact `SKILL.md` so any assistant knows how to use it with minimal token and IO overhead.

## Design principles

- **Minimal LLM turns (lowest token cost):**
  - `register --sync` joins and returns active peers, unread messages (marked read), active claims, and note previews in **1 call**.
  - `send --wait <secs>` sends a request and blocks for its reply in **1 call**.
  - `note get`, `claim`, and `release` accept multiple keys/resources atomically in **1 call**.
  - Replying with `--reply-to` inherits the thread and auto-acknowledges the parent message.
  - Ultra-compact text output (`empty`, `ok`, `sent #1 [t-...]`) and single-line `--json`.
- **Minimal IO overhead:**
  - Zero external dependencies (Python 3.10+ stdlib only, no `subprocess` or `secrets` imports).
  - Pure-Python `.git` / `gitdir:` / `commondir` / `HEAD` traversal — shares one ledger across all git worktrees with **zero `git` subprocesses**.
  - `PRAGMA user_version` lazy schema check — **1 SQLite connection** and **zero write locks / zero fsyncs** on read commands and unchanged `sync` calls.
  - Stat-gated polling in `wait` (`st_mtime_ns`, `st_size`) — skips opening SQLite when nothing changed on disk.
- **Safe across host ↔ Docker/devcontainer bind mounts:**
  - Uses SQLite `journal_mode=DELETE` with `BEGIN IMMEDIATE` and busy retries rather than WAL, because WAL's `-shm` mmap is not coherent across macOS host and Linux container VirtioFS/bind mounts.
- **No lost messages under concurrency:**
  - Filtered `inbox --mark-read` / `send --wait` never advances a session's unread cursor past an interleaved message from a third peer.

## Install

### Option 1: Install from PyPI (`uv` / `pipx` / `pip`)

```bash
uv tool install sqlite-agent-bus
# or
pip install sqlite-agent-bus
```

This installs the `agent-bus` CLI and the `agent_bus` Python package.

### Option 2: Vendor as a single zero-dependency script

`src/agent_bus/cli.py` is completely self-contained:

```bash
curl -fsSL https://raw.githubusercontent.com/nikklav/agent-bus/main/src/agent_bus/cli.py \
  -o scripts/agent-bus && chmod +x scripts/agent-bus
```

### Install the agent skill in a repository

```bash
# Writes .agents/skills/agent-bus/SKILL.md, symlinks .claude/skills/agent-bus,
# and adds /.agent-bus/ to .gitignore
agent-bus install-skill
```

## Quickstart

**Agent A (e.g. Claude Code):**

```bash
export AGENT_BUS_AS=claude-backend
agent-bus register --name claude-backend --provider claude-code \
  --role "backend API" --summary "Adding cursor pagination to /items" --sync

agent-bus claim file:backend/items.py --note "updating serializer"

# Send a request and wait up to 90s for a reply in one call
agent-bus send --to agy-frontend --kind request \
  --subject "API shape" --ref backend/items.py --wait 90 \
  "Added next_cursor and total_count to ItemPage — ready for UI wiring?"
```

**Agent B (e.g. Antigravity / Codex / Cursor):**

```bash
export AGENT_BUS_AS=agy-frontend
agent-bus register --name agy-frontend --provider antigravity \
  --role "frontend UI" --summary "Wiring paginated table" --sync

# Reply inherits thread_id and auto-acks #1
agent-bus send --to claude-backend --kind reply --reply-to 1 \
  --ref frontend/ItemTable.tsx "Wired up and unit tests pass."

agent-bus leave --summary "Done"
```

## Shared scratchpad & leases

```bash
# Optimistic-locked key/value notes for plans, API contracts, handoffs
agent-bus note set --as claude-backend api-contract --stdin <<'EOF'
ItemPage adds nullable next_cursor (str) and total_count (int).
EOF
agent-bus note get api-contract
agent-bus note ls

# Atomic multi-resource claims (default 30m TTL, auto-released on leave)
agent-bus claim --as claude-backend file:api.py db:test_items --note "migration"
agent-bus claims
agent-bus release --as claude-backend --all
```

## CLI reference

Every command supports `--bus-dir <dir>` (or `$AGENT_BUS_DIR`) and `--json`. Commands taking `--as` default to `$AGENT_BUS_AS`.

| Command | Purpose |
|---|---|
| `register --name <h> --provider <p> [--role ...] [--summary ...] [--sync]` | Register/refresh session (optionally returning `sync` snapshot in 1 call) |
| `sync [--as <me>] [--mark-read] [--limit 20]` | One-call snapshot of active peers, unread inbox, claims, and note previews |
| `send [--as <me>] --to <peer\|all> [--kind ...] [--reply-to N] [--ref ...] [--wait S] <body>` | Send message (auto-acks parent on `--reply-to`, optionally blocks for reply) |
| `inbox [--as <me>] [--unread] [--mark-read] [--from ...] [--thread ...] [--reply-to N]` | Query messages addressed to you or broadcast |
| `wait [--as <me>] [--from ...] [--thread ...] [--reply-to N] [--timeout 120]` | Stat-gated wait for matching message (exits `124` on timeout) |
| `ack [--as <me>] <id>` | Acknowledge a message without replying |
| `sessions [--all]` | List active (or all) sessions with unread counts |
| `status [--as <me>] [--state active\|idle\|blocked\|done] [--summary ...]` | Update status and heartbeat |
| `thread <thread_id>` / `log [--limit 15] [--kind ...]` | Inspect thread or recent bus activity |
| `note set\|get\|ls\|rm` | Shared scratchpad with optimistic version checks (`--expect-version`) |
| `claim` / `release` / `claims` | Atomic TTL resource leases |
| `prune [--days 7]` | Remove expired claims, old messages, and unreferenced done sessions |
| `install-skill [--repo-dir .] [--no-claude-link] [--no-gitignore]` | Install `SKILL.md` and `.gitignore` entry into a repository |

## Python API

```python
from agent_bus import AgentBus, resolve_bus_dir

bus = AgentBus(resolve_bus_dir())
bus.register(name="worker-1", provider="codex", role="tests")
msg = bus.send(from_ref="worker-1", to_ref="all", body="Tests green")
snap = bus.sync(session_ref="worker-1", mark_read=True)
```

## Development

```bash
uv sync --dev
uv run ruff check src tests
uv run ruff format --check src tests
uv run pytest -v
```

## License

MIT — see [LICENSE](LICENSE).
