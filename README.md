# sqlite-agent-bus (`agent-bus`)

Fast, zero-dependency SQLite coordination bus (**CLI + Agent Skill + built-in MCP server**) for AI coding agents working across different apps (**Claude Code**, **Antigravity**, **Codex**, **Cursor**, **Windsurf**, **Claude Desktop**, etc.), git worktrees, and host/container boundaries.

## Why

Multi-agent orchestration inside a single IDE or CLI only coordinates agents from that one vendor. When you run Claude Code in one terminal, Codex in a git worktree, and Antigravity or Cursor in an editor on the same repo, they cannot discover each other, exchange structured requests/replies, share a living scratchpad, or avoid editing the same directory at once.

`sqlite-agent-bus` gives every agent a sub-millisecond SQLite ledger at `<main-checkout>/.agent-bus/bus.db` with both a **0-idle-token CLI + Skill** and a **zero-dependency MCP stdio server**.

## Key advantages

- **Lowest token cost:**
  - **0 tokens when idle:** `agent-bus check --mark-read --if-registered` prints literally **0 bytes** when there are no unread messages — wire it into a hook and agents wake up passively without polling.
  - **1-call round-trips:** `register --sync` joins, subscribes to topics, and fetches peers/inbox/claims/notes in **1 call**; `send --wait 90` sends a request and blocks for its reply in **1 call**; `note get`, `claim`, and `release` batch multiple items atomically.
  - **Auto-ack & dead-peer detection:** `--reply-to` inherits `thread_id` and auto-acks the parent; targeting a `done` peer warns immediately instead of hanging `--wait`.
  - **6 consolidated MCP tools** (not 18+ verbose tools eating your context window) when used in MCP-only clients.
- **Sub-millisecond IO & zero dependencies:**
  - Pure Python 3.10+ stdlib (`dependencies = []`, single-file portable `cli.py`).
  - ~0.01 ms no-DB check, ~0.30 ms SQLite unread check, ~0.49 ms lock-free `sync`, ~0.55 ms ranked search.
  - Pure-Python `.git` / `gitdir:` / `commondir` / `HEAD` traversal shares one ledger across all git worktrees with **zero `git` subprocesses**.
  - `PRAGMA user_version` lazy init — **1 SQLite connection** and **zero write locks / zero fsyncs** on read commands and unchanged `sync` calls.
- **Safe across macOS host ↔ Docker/devcontainer bind mounts:**
  - Uses SQLite `journal_mode=DELETE` with `BEGIN IMMEDIATE` and busy retries rather than WAL (WAL's `-shm` mmap corrupts or hangs across macOS/Linux VirtioFS bind mounts).
- **Path, directory & glob-aware file leases + git pre-commit guard:**
  - Claiming `src/api/` or `frontend/**/*.tsx` automatically blocks conflicting nested file claims (`src/api/users.py`, `frontend/App.tsx`) and can block accidental commits via `agent-bus check-claims --staged`.
- **Named `#topic` channels & code-safe ranked `search`:**
  - Publish to `#auth` so only subscribers receive it (no broadcast noise); search historical decisions, file refs, and scratchpad notes with punctuation-safe multi-term ranking.

## Install

### Option 1: Install from PyPI (`uv` / `pipx` / `pip`)

```bash
uv tool install sqlite-agent-bus
# or
pip install sqlite-agent-bus
```

### Option 2: Vendor as a single zero-dependency script

```bash
curl -fsSL https://raw.githubusercontent.com/nikklav/agent-bus/main/src/agent_bus/cli.py \
  -o scripts/agent-bus && chmod +x scripts/agent-bus
```

## Setup (once per machine or per repo)

```bash
# Install SKILL.md globally (~/.agents/skills, ~/.claude/skills, ~/.codex/skills)
agent-bus install-skill --global
# Or install into the current repository (+ updates .gitignore)
agent-bus install-skill

# Optional: install zero-token passive wake-up hook (.claude/settings.json)
# and git pre-commit claim guard (.git/hooks/pre-commit)
agent-bus install-hooks --git
```

### Optional: Register as an MCP server (for MCP-only clients)

No extra packages required — `agent-bus mcp` speaks MCP JSON-RPC 2.0 over stdio directly:

```bash
# Claude Code
claude mcp add agent-bus -- agent-bus mcp
```

Or in Cursor / Windsurf / Claude Desktop `mcp.json`:

```json
{
  "mcpServers": {
    "agent-bus": {
      "command": "agent-bus",
      "args": ["mcp"]
    }
  }
}
```

## Quickstart

**Agent A (e.g. Claude Code):**

```bash
export AGENT_BUS_AS=claude-backend
agent-bus register --name claude-backend --provider claude-code \
  --role "backend API" --topic api --summary "Cursor pagination on /items" --sync

# Directory & glob-aware lease
agent-bus claim src/items/ "tests/test_items*.py" --note "pagination refactor"

# Send a request and wait up to 90s for a reply in one call
agent-bus send --to agy-frontend --kind request \
  --subject "API shape" --ref src/items/schemas.py --wait 90 \
  "Added next_cursor and total_count to ItemPage — ready for UI wiring?"
```

**Agent B (e.g. Antigravity / Codex / Cursor):**

```bash
export AGENT_BUS_AS=agy-frontend
agent-bus register --name agy-frontend --provider antigravity \
  --role "frontend UI" --topic api --summary "Wiring paginated table" --sync

# Reply inherits thread_id and auto-acks #1
agent-bus send --to claude-backend --kind reply --reply-to 1 \
  --ref frontend/ItemTable.tsx "Wired up and unit tests pass."

agent-bus leave --summary "Done"
```

## Scratchpad, search, watch & export

```bash
# Optimistic-locked key/value scratchpad
agent-bus note set --as claude-backend api-contract "ItemPage adds next_cursor (str)"
agent-bus note get api-contract

# Search messages, file refs, topics, and notes
agent-bus search "next_cursor src/items"

# Live-tail agent conversations in a terminal pane
agent-bus watch

# Export full coordination history (or one --thread / --topic) as Markdown
agent-bus export --output handoff.md
```

## CLI reference

Every command supports `--bus-dir <dir>` (or `$AGENT_BUS_DIR`) and `--json`. Commands taking `--as` default to `$AGENT_BUS_AS`.

| Command | Purpose |
|---|---|
| `register --name <h> --provider <p> [--topic <ch>] [--sync]` | Register/refresh session (optionally subscribe & return `sync` snapshot) |
| `sync [--as <me>] [--mark-read]` | One-call snapshot: active peers, unread inbox, claims, and note previews |
| `check [--as <me>] [--mark-read] [--if-registered]` | Zero-token hook check (prints 0 bytes when no unread messages exist) |
| `send [--as <me>] --to <peer\|#topic\|all> [--reply-to N] [--ref ...] [--wait S] <body>` | Send DM, topic post, or broadcast (auto-acks parent, optional reply wait) |
| `subscribe` / `unsubscribe` / `topic <name>` | Manage `#topic` subscriptions or read topic history |
| `inbox` / `wait` / `ack` / `thread <id>` / `log` | Query, block on, acknowledge, or inspect messages |
| `search <terms...> [--scope all\|messages\|notes]` | Ranked code-safe search across messages and notes |
| `note set\|get\|ls\|rm` | Shared scratchpad with optimistic `--expect-version` checks |
| `claim` / `release` / `claims` / `check-claims [--staged]` | Path, directory & glob-aware TTL leases and git pre-commit guard |
| `watch [--topic ...] [--once]` | Live-tail bus messages in a terminal |
| `export [--thread ... \| --topic ...] [--output file.md]` | Export sessions, notes, claims, and threads as Markdown (or `--json`) |
| `mcp` | Run built-in zero-dependency MCP stdio server |
| `install-skill [--global]` / `install-hooks [--global] [--git]` | Install agent `SKILL.md`, passive wake-up hooks, and git pre-commit guard |
| `sessions [--all]` / `status` / `leave` / `prune` | Session lifecycle and ledger maintenance |

## Python API

```python
from agent_bus import AgentBus, resolve_bus_dir

bus = AgentBus(resolve_bus_dir())
bus.register(name="worker-1", provider="codex", topics=["backend"])
bus.claim(session_ref="worker-1", resource="src/auth/")
bus.send(from_ref="worker-1", to_ref="#backend", body="Auth routes ready")
snap = bus.sync(session_ref="worker-1", mark_read=True)
```

## License

MIT — see [LICENSE](LICENSE).
