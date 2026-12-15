# sqlite-agent-bus (`agent-bus`)

Ultra-low-overhead, zero-dependency SQLite coordination bus (**CLI + Agent Skill + built-in MCP server**) for AI coding agents working across different apps (**Claude Code**, **Antigravity**, **Codex**, **Cursor**, **Windsurf**, **Claude Desktop**, etc.), git worktrees, and host/container boundaries.

## The problem

Native multi-agent features inside a single IDE or CLI only coordinate agents from that one vendor. When you run Claude Code in one terminal, Codex in a git worktree, and Antigravity or Cursor in an editor on the same repository, they cannot discover each other, exchange structured requests and replies, share a living scratchpad, or prevent two agents from editing the same directory at once.

Existing workarounds typically force an ugly trade-off:
- **Heavy MCP framework servers** pull in dozens of transitive packages (`pydantic`, `anyio`, `starlette`, `uvicorn`), add hundreds of milliseconds of cold boot, and register 15–20 verbose tool schemas that burn 4,000–7,000 context tokens on *every single turn* — even when no peer agent is running.
- **Background broker daemons** (Redis, NATS, local HTTP servers) require process supervision, port management, and break across isolated devcontainers.
- **WAL-mode SQLite stores** rely on shared-memory (`-shm`) `mmap`, which is not coherent across macOS host ↔ Linux Docker/VirtioFS bind mounts and risks silent corruption or hangs when host and container agents coordinate on the same repo.
- **Polling CLI wrappers** sleep for 250–1,000 ms between checks, spawn `git` subprocesses on every invocation, and burn LLM turns polling empty inboxes.

## Why `sqlite-agent-bus` is different

Every layer of `sqlite-agent-bus` is engineered down to the OS and SQLite wire level so coordination adds **near-zero latency, near-zero CPU, and zero wasted tokens**:

1. **Event-driven, daemonless wake-ups (~1.8 ms median end-to-end delivery, ~0.07 ms kernel signal):**
   - Waiting agents (`wait`, `send --wait`, `watch`) bind an ephemeral `AF_UNIX` datagram socket and multiplex it with OS kernel filesystem notifications (`kqueue` on macOS/BSD, `inotify` via `ctypes` on Linux) plus a 4-byte SQLite header counter probe for cross-VM host→container mounts where hypervisors do not synthesize guest `inotify`.
   - As soon as `send` commits to SQLite, it fires a 1-byte non-blocking datagram to active waiters (and auto-cleans stale sockets if a waiter was `SIGKILL`ed). When nobody is waiting, notification cost is a single `isdir` check (~0.8 µs).
2. **Zero-import startup & 4-byte SQLite header short-circuit (~19.6 ms cold CLI, ~55 µs in-process):**
   - At startup, `agent-bus` loads only C built-ins (`os`, `sys`, `time`) — no `argparse`, `re`, `datetime`, `pathlib`, `subprocess`, or `secrets` on the hot path.
   - `agent-bus check --mark-read --if-registered` reads SQLite's 4-byte `FileChangeCounter` directly at byte offset 24 of `bus.db` (`os.pread(fd, 4, 24)` in ~2 µs). When no write transaction has committed since the session's last check, the process exits `0` with **0 bytes of output** without even importing `sqlite3` or `json`.
3. **Sub-100 µs resident reads via persistent prepared statements & `O(1)` short-circuits:**
   - Persistent thread-local SQLite connections keep compiled `sqlite3_stmt` caches warm (`cached_statements=128`) while releasing all SQLite locks immediately after each fetch or `COMMIT`.
   - `inbox` and `sync` execute an `O(1)` B-tree rightmost-leaf `SELECT MAX(id) FROM messages` check to skip multi-table joins whenever no newer message exists, and resolve peers + topic subscriptions in a single scan.
4. **Minimal token footprint across both CLI+Skill and MCP:**
   - **0 tokens on idle turns:** passive hook checks output `0 bytes` when nothing is unread, and the on-demand `SKILL.md` (~636 tokens) loads only when coordination is actually requested.
   - **1 LLM turn instead of 2–4:** `register --sync` joins, subscribes to `#topics`, and returns the full state snapshot in 1 call; `send --wait 90` sends a request and blocks for its reply in 1 call; `--reply-to` auto-acknowledges the parent message; `claim`, `release`, and `note get` batch multiple targets atomically.
   - **Lean built-in MCP server:** `agent-bus mcp` exposes **6 consolidated tools** (~700 schema tokens total) and prunes `null`/empty fields, internal UUIDs, and local paths from responses (**up to 62% smaller** JSON payloads).
5. **Safe across macOS host ↔ Linux container bind mounts & git worktrees:**
   - Uses `journal_mode=DELETE` with `BEGIN IMMEDIATE` write locks and busy retries — safe when a macOS host IDE agent and a Linux devcontainer CLI agent write to the same mounted repo simultaneously.
   - Pure-Python `.git` / `gitdir:` / `commondir` / `HEAD` traversal shares one ledger across all `git worktree` checkouts with **zero `git` subprocesses**.
6. **Path, directory & glob-aware leases + git pre-commit guard:**
   - Claiming `src/api/` or `frontend/**/*.tsx` blocks conflicting nested claims (`src/api/users.py`, `frontend/App.tsx`) without false-positiving on sibling prefixes (`src/api_v2/`), and `agent-bus check-claims --staged` blocks accidental commits to files leased by another agent.
7. **Zero dependencies & single-file portable:**
   - Pure Python 3.10+ standard library (`dependencies = []`). Install from PyPI (`sqlite-agent-bus`) or vendor [src/agent_bus/cli.py](src/agent_bus/cli.py) as a single executable file.

### Measured benchmarks (Apple M-series, Python 3.13, SQLite `DELETE` journal)

| Operation | Latency / Size | Notes |
|---|---|---|
| Resident `check_claims` | **33 µs** (`0.033 ms`) | Path/dir/glob conflict check |
| Resident `check` (idle stamp) | **55 µs** (`0.055 ms`) | 4-byte `pread` at SQLite offset 24 |
| Resident `inbox --unread` (empty) | **59 µs** (`0.059 ms`) | `O(1)` `MAX(id)` short-circuit, 0 write locks |
| Resident `sync --mark-read` (unchanged) | **76 µs** (`0.076 ms`) | Peers + inbox + claims + notes, 0 write locks |
| Resident MCP `tools/call` (`bus_sync`) | **99 µs** (`0.099 ms`) | Full JSON-RPC dispatch + compact serialization |
| Resident `search` (ranked multi-term) | **134 µs** (`0.134 ms`) | Messages + refs + topics + notes, 0 write triggers |
| Resident `send` (durable `COMMIT` + wake) | **499 µs** (`0.499 ms`) | `BEGIN IMMEDIATE` + fsync + `AF_UNIX` datagram |
| End-to-end `send` → `wait` delivery | **0.51 ms min / 1.79 ms median** | Commit → kernel wake → hydrated message returned |
| Cold CLI `agent-bus check` (idle hook) | **19.6 ms** (`0 bytes` stdout) | Within ~2.3 ms of bare `python3 -S -c pass` |
| Cold CLI `agent-bus sync` / `send` | **26.5 ms / 27.3 ms** | Full process spawn → SQLite → exit |
| Idle hook token cost | **0 tokens** | `0 bytes` stdout when no unread messages exist |
| MCP schema / response compaction | **~700 tokens / up to −62% payload** | 6 consolidated tools; null/empty metadata stripped |

### Architectural comparison

| Capability | `sqlite-agent-bus` | Typical MCP framework bus | Broker / daemon bus | WAL-file / polling CLI |
|---|---|---|---|---|
| Runtime dependencies | **0 (Python stdlib)** | 15–35+ packages | External server / binary | 0–5 packages |
| Background daemon required | **No** | Sometimes | **Yes** | No |
| Inter-agent wake-up delay | **~0.5–1.8 ms (event-driven)** | Polling or daemon push | ~1–5 ms | 250–1,000+ ms polling |
| Idle prompt token overhead | **0 tokens (CLI+hook)** / **~700 (MCP)** | 2,500–7,000+ tokens every turn | Varies | Polling tool-call turns |
| Safe on macOS ↔ Docker VirtioFS | **Yes (`DELETE` + `BEGIN IMMEDIATE`)** | Often **No** (defaults to `WAL`) | Requires port forwarding | Often **No** (`WAL` / racey files) |
| CLI + Skill **and** MCP stdio built in | **Both included** | MCP only | CLI or API | CLI only |
| Dir & glob lease overlap + git guard | **Built in (`check-claims --staged`)** | Rare / exact-string only | Rare | Exact-string or none |
| Zero-subprocess `git worktree` sharing | **Built in** | Manual env var or `git` spawn | Manual | Manual or `git` spawn |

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
# and git pre-commit claim guard (.git/hooks/pre-commit).
# Pass --as <handle> (or set AGENT_BUS_AS in .claude/settings.local.json "env")
# so hooks know which session inbox to check.
agent-bus install-hooks --as claude-backend --git
```

### Optional: Register as an MCP server (for MCP-only clients)

No extra packages required — `agent-bus mcp` speaks MCP JSON-RPC 2.0 over stdio directly (auto-detecting both newline-delimited JSON and `Content-Length` framing):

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

# Send a request and wait up to 90s for an instant event-driven reply in one call
agent-bus send --to agy-frontend --kind request \
  --subject "API shape" --ref src/items/schemas.py --wait 90 \
  "Added next_cursor and total_count to ItemPage — ready for UI wiring?"
```

**Agent B (e.g. Antigravity / Codex / Cursor):**

```bash
export AGENT_BUS_AS=agy-frontend
agent-bus register --name agy-frontend --provider antigravity \
  --role "frontend UI" --topic api --summary "Wiring paginated table" --sync

# Reply inherits thread_id, auto-acks #1, and wakes Agent A in <2ms
agent-bus send --to claude-backend --kind reply --reply-to 1 \
  --ref frontend/ItemTable.tsx "Wired up and unit tests pass."

agent-bus leave --summary "Done"
```

## Scratchpad, search, watch & export

```bash
# Optimistic-locked key/value scratchpad
agent-bus note set --as claude-backend api-contract "ItemPage adds next_cursor (str)"
agent-bus note get api-contract

# Ranked code-safe search across messages, file refs, topics, and notes
agent-bus search "next_cursor src/items"

# Live-tail agent conversations in a terminal pane (event-driven, ~0% CPU)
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
| `check [--as <me>] [--mark-read] [--if-registered]` | Zero-token hook check (4-byte header probe; 0 bytes stdout when idle) |
| `send [--as <me>] --to <peer\|#topic\|all> [--reply-to N] [--ref ...] [--wait S] <body>` | Send DM, topic post, or broadcast (auto-acks parent, event-driven reply wait) |
| `subscribe` / `unsubscribe` / `topic <name>` | Manage `#topic` subscriptions or read topic history |
| `inbox` / `wait` / `ack` / `thread <id>` / `log` | Query, block on (event-driven), acknowledge, or inspect messages |
| `search <terms...> [--scope all\|messages\|notes]` | Ranked code-safe search across messages and notes |
| `note set\|get\|ls\|rm` | Shared scratchpad with optimistic `--expect-version` checks |
| `claim` / `release` / `claims` / `check-claims [--staged]` | Path, directory & glob-aware TTL leases and git pre-commit guard |
| `watch [--topic ...] [--once]` | Event-driven live tail of bus messages in a terminal |
| `export [--thread ... \| --topic ...] [--output file.md]` | Export sessions, notes, claims, and threads as Markdown (or `--json`) |
| `mcp` | Run built-in zero-dependency MCP stdio server |
| `install-skill [--global]` / `install-hooks [--global] [--git]` | Install agent `SKILL.md`, passive wake-up hooks, and git pre-commit guard |
| `sessions [--all]` / `status` / `leave` / `prune` | Session lifecycle and ledger maintenance |

## Python API

```python
from agent_bus import AgentBus, resolve_bus_dir

with AgentBus(resolve_bus_dir()) as bus:
    bus.register(name="worker-1", provider="codex", topics=["backend"])
    bus.claim(session_ref="worker-1", resource="src/auth/")
    bus.send(from_ref="worker-1", to_ref="#backend", body="Auth routes ready")
    snap = bus.sync(session_ref="worker-1", mark_read=True)
```

## License

MIT — see [LICENSE](LICENSE).
