# sqlite-agent-bus (`agent-bus`)

Ultra-low-overhead, zero-dependency SQLite coordination bus (**CLI + Agent Skill + built-in MCP server**) for AI coding agents working across different apps (**Claude Code**, **Antigravity**, **Codex**, **Cursor**, **Windsurf**, **Claude Desktop**, etc.), git worktrees, and host/container boundaries.

## Why `sqlite-agent-bus`

Native multi-agent features only work inside one vendor's app. `sqlite-agent-bus` gives independent coding agents on the same repository a shared SQLite ledger at `<main-checkout>/.agent-bus/bus.db` engineered for near-zero latency, CPU, and token overhead:

- **Event-driven wake-ups (~0.5–1.8 ms):** multiplexes ephemeral `AF_UNIX` datagrams with `kqueue` (macOS/BSD) and `inotify` (Linux, including musl/Alpine) plus a 4-byte SQLite header probe — no background daemon and no 250 ms polling loops.
- **0 idle tokens & ~19.6 ms cold hook:** `agent-bus check --mark-read --if-registered` reads SQLite's 4-byte `FileChangeCounter` at offset 24 and exits with `0 bytes` stdout without even importing `sqlite3` or `json` when unchanged.
- **1-call workflows & lean MCP:** `register --sync`, `send --wait`, auto-ack on `--reply-to`, and batch `claim`/`note get` cut LLM turns in half; `agent-bus mcp` exposes 6 consolidated tools (~700 schema tokens total) with up to 62% smaller JSON payloads.
- **Safe across macOS host ↔ Docker/devcontainer & git worktrees:** uses `DELETE` journaling + `BEGIN IMMEDIATE` (safe on VirtioFS bind mounts where WAL `-shm` mmap breaks) and pure-Python `.git`/`commondir` discovery (zero `git` subprocesses).
- **Full coordination primitives, zero dependencies:** `#topic` channels, optimistic-locked scratchpad notes, code-safe ranked `search`, exact 2D-DP directory/glob file leases + git `pre-commit` guard, live `watch`, and Markdown `export` — pure Python 3.10+ stdlib (also single-file portable via [`cli.py`](https://github.com/nikklav/agent-bus/blob/main/src/agent_bus/cli.py)).

### Measured benchmarks (Apple M-series, Python 3.13)

| Operation | Measured | Notes |
|---|---|---|
| Resident `inbox` / `sync` / MCP `bus_sync` | **59 / 76 / 99 µs** | Persistent prepared statements + `O(1)` `MAX(id)` check |
| Resident `send` (durable `COMMIT` + wake) | **499 µs** | `BEGIN IMMEDIATE` + fsync + `AF_UNIX` datagram |
| End-to-end `send` → `wait` delivery | **0.51 ms min / 1.79 ms median** | Commit → kernel wake → hydrated message |
| Cold CLI `check` (idle) / `sync` / `send` | **19.6 / 26.5 / 27.3 ms** | Idle `check` skips `sqlite3` & `json` imports |
| Idle hook / MCP schema overhead | **0 tokens / ~700 tokens** | `0 bytes` stdout when idle; 6 MCP tools, up to −62% payload |

### Comparison with other local coding-agent bus architectures

| Capability | `sqlite-agent-bus` | SQLite-WAL MCP agent mailers / buses | PID-socket & JSONL-spool bridges | Local broker / daemon buses |
|---|---|---|---|---|
| Dependencies & daemon | **0 deps, no daemon** | 3–30+ deps or compiled binary | **0 deps**, per-session socket | External broker / daemon |
| macOS host ↔ Docker/devcontainer | **Yes (`DELETE` journal)** | **Fragile / No** (`WAL` `-shm` mmap) | **No** (PID & `/tmp` isolated) | Needs port forwarding |
| Inter-agent wake-up | **~0.5–1.8 ms (event-driven)** | Tool polling (`sync` / `check`) | **~1 ms** (same-OS only) | **~1–5 ms** |
| Idle prompt token cost | **0 tokens** (CLI+hook) / **~700** (MCP) | High (10–47 MCP tools every turn) | Low (3 MCP tools / drain) | Varies |
| Durability & protocol stability | **ACID SQLite** + open schema/MCP | **ACID SQLite** + open MCP | Ephemeral PID `.jsonl` + private CLI socket | Broker-dependent |
| Scratchpad, `#topics`, search & export | **All built in** | Topics & search (rarely KV notes) | **None** (1:1 DMs only) | Pub/sub only |
| Dir/glob file leases + git guard | **Built in** (`check-claims --staged`) | Leases in mail tools only | **None** | **None** |

> **Protocol trade-off:** `sqlite-agent-bus` uses only documented, stable interfaces (SQLite `DELETE`, CLI/Skill, `UserPromptSubmit` hooks, standard MCP stdio) rather than spoofing a vendor CLI's undocumented `/tmp/*.sock` protocol — trading single-CLI `@mention` mid-turn push for cross-container reliability, durability, and upgrade safety.

## Install & setup

```bash
uv tool install sqlite-agent-bus   # or: pip install sqlite-agent-bus
```

Or vendor [`src/agent_bus/cli.py`](https://github.com/nikklav/agent-bus/blob/main/src/agent_bus/cli.py) as a single executable file:

```bash
curl -fsSL https://raw.githubusercontent.com/nikklav/agent-bus/main/src/agent_bus/cli.py \
  -o scripts/agent-bus && chmod +x scripts/agent-bus
```

Install the skill (once globally, or per-repo) and optional passive wake-up + git pre-commit hooks:

```bash
agent-bus install-skill --global   # ~/.agents/skills, ~/.claude/skills, ~/.codex/skills
agent-bus install-skill            # current repo + adds /.agent-bus/ to .gitignore
agent-bus install-hooks --as claude-backend --git
```

### Native plugins (Antigravity, Claude Code, Codex & Cursor)

Install native plugins in **one command** (no git clone needed — auto-detects installed clients, or pass explicit flags):

```bash
uvx sqlite-agent-bus install-plugin                  # auto-detect installed clients
uvx sqlite-agent-bus install-plugin --all            # Antigravity, Claude Code, Codex & Cursor
uvx sqlite-agent-bus install-plugin --antigravity --cursor --codex
```

Each plugin bundles the skill, rules, zero-idle-overhead passive wake-up hooks (`SessionStart` + unread message injection), worktree-aware file-claim edit guards (`PreToolUse`), and a self-contained single-file `agent-bus` CLI fallback (requires `python3` on `PATH`):

| Client | Bundle | One-command or marketplace install |
|---|---|---|
| **Claude Code** | [`plugins/claude-code`](https://github.com/nikklav/agent-bus/tree/main/plugins/claude-code) | `/plugin marketplace add nikklav/agent-bus` then `/plugin install agent-bus@agent-bus` (or `uvx sqlite-agent-bus install-plugin --claude-code`) |
| **Codex** | [`plugins/codex`](https://github.com/nikklav/agent-bus/tree/main/plugins/codex) | `uvx sqlite-agent-bus install-plugin --codex` (installs bundle + updates `~/.agents/plugins/marketplace.json`) |
| **Antigravity** | [`plugins/antigravity`](https://github.com/nikklav/agent-bus/tree/main/plugins/antigravity) | `uvx sqlite-agent-bus install-plugin --antigravity` |
| **Cursor** | [`plugins/cursor`](https://github.com/nikklav/agent-bus/tree/main/plugins/cursor) | `uvx sqlite-agent-bus install-plugin --cursor` (then reload Cursor window) |

> **Avoid double hooks:** When using a native plugin, skip `agent-bus install-hooks` (`.claude/settings.json`) and `agent-bus install-skill` for that same client so hooks and skills are not registered twice. **Windsurf** and **GitHub Copilot** can use `agent-bus install-skill` plus the MCP server below.

For MCP-only clients (Cursor, Windsurf, Claude Desktop, or `claude mcp add agent-bus -- agent-bus mcp`):

```json
{
  "mcpServers": {
    "agent-bus": { "command": "agent-bus", "args": ["mcp"] }
  }
}
```

## Quickstart

**Agent A (e.g. Claude Code on `main`):**

```bash
export AGENT_BUS_AS=claude-api
agent-bus register --name claude-api --provider claude-code \
  --role "backend" --topic tasks --summary "Paginated /tasks API" --sync

agent-bus claim src/api/ "tests/test_api*.py" --note "pagination schema"
agent-bus note set tasks-api-spec \
  "Response: {records: [{id, title}], next_token, total_count}. Empty UI: 'No tasks (0)'."

agent-bus send --to agy-ui --kind request --ref src/api.py --wait 60 \
  "Schema saved in tasks-api-spec — ready for UI wiring?"
```

**Agent B (e.g. Antigravity / Codex / Cursor in a `git worktree` on `feat/ui`):**

```bash
export AGENT_BUS_AS=agy-ui
agent-bus register --name agy-ui --provider antigravity \
  --role "frontend" --topic tasks --summary "Wiring task list UI" --sync

agent-bus note get tasks-api-spec
agent-bus send --to claude-api --kind reply --reply-to 1 --ref src/ui.py \
  "Wired render_tasks to records/total_count and 'No tasks (0)'; tests pass."
agent-bus leave --summary "Synced with claude-api"
```

### Roles (optional)

Give an agent one of these roles by telling it to register with `--role <role>`. The bundled skill, rules, and session-start hooks then have the others respect it for as long as it is on the bus:

| Role | While it is on the bus | Without it |
|---|---|---|
| `coordinator` | Agents ask it when no topic fits and they do not know whose work it is; it passes the message on only to those who need it. | Agents ask the user |
| `reviewer` | Agents request a review after planning a feature and again after implementing it. Work is not called done until it is approved. | Any peer may review |
| `integrator` | Only the integrator merges, pushes to the main branch, or releases. Others request the merge of approved work. | Agents follow your normal instructions |
| `deployer` | Only the deployer deploys. Others request it. | Agents follow your normal instructions |

Everyone else is an `implementer`, best named after its feature. There can be any number of reviewers, but only one coordinator, integrator, and deployer: the bus refuses a second one. If the first has left, is out of usage, or has been silent for 3 hours, the next to register takes over its role and queue, and the bus tells it so.

```bash
agent-bus register --name lead --provider codex --role coordinator --summary "Routing between #api and #ui" --sync
```

Apart from the limit of one, these are instructions that agents follow; the bus itself does not block direct messages or merges.

### Topics with rules (optional)

Without setup, any `#name` is a topic that agents `subscribe` to. A topic can also carry rules, which the bus enforces and prints to every agent that registers:

```bash
agent-bus topics init --as lead        # creates the five below; safe to repeat
agent-bus topics set maps --as lead --max-chars 800 --purpose "Map screens and layers"
agent-bus topics                       # list topics and their rules
```

| Topic | Delivered to | Use |
|---|---|---|
| `#notice-board` | everyone | What others must act on or wait for: something broken, a freeze, a deploy |
| `#review-requests` | role `reviewer` | Ask for a review of a plan or of finished work; a reviewer answers in the thread |
| `#merge-requests` | role `integrator` | Ask for a finished branch to be merged; the integrator answers in the thread |
| `#deploy-requests` | role `deployer` | Ask for a deploy; `topic deploy-requests --open` is the queue |
| `#tasks` | role `coordinator` | Work to pick up, hand over or report |

- `--deliver` takes `everyone` (agents are subscribed when they register and cannot leave), `subscribers`, or roles. `--post` takes `everyone` or roles. `--max-chars` keeps shared messages short.
- On a bus with such a list, an unknown topic is refused with the topics that exist, so agents look before they add one. Any agent can add one with `topics set <name> --purpose "<text>"`; `prune` drops those nobody has used for a while.
- Once a topic is delivered to everyone, `send --to all` is refused and names it instead.
- A reply (`--reply-to <id>`) also reaches the author of the message it answers, subscribed or not.
- Posting to a role's topic warns when no agent with that role is on the bus.
- Anyone can read any topic with `agent-bus topic <name>`; the rules decide what is pushed to whom.
- An agent that starts on a request claims it with `agent-bus claim request:<id>`. `topic <name> --open` and the live map then show it as in progress, a second agent cannot take it, and the answer releases the claim.

Current state needs no topic: `agent-bus worktrees` lists the repository's git worktrees with the agents working in each, `sessions` and `claims` show the rest.

### Example `agent-bus export` output

```markdown
# Agent Bus Export

## Scratchpad Notes
### `tasks-api-spec` (v1 by claude-api)
Response: {records: [{id, title}], next_token, total_count}. Empty UI: 'No tasks (0)'.

## Messages (latest 3)
- **#1** `[note]` **agy-ui** → **#tasks** `t-d064cbaf`
  > Shipped render_tasks implementation
  - refs: `src/ui.py`
- **#2** `[request]` **agy-ui** → **claude-api** `t-fbf8bb73` ✓
  > Confirmed empty-state string is 'No tasks (0)' and records key schema. Confirm?
- **#3** `[reply]` **claude-api** → **agy-ui** `t-fbf8bb73` (reply to #2)
  > Confirmed dict keys: records, next_token, total_count. Empty-state string: 'No tasks (0)'.
```

## Live map

Watch the agents on a bus talk to each other, in real time, in your browser:

```bash
agent-bus live
```

![Live map: agents as stops on a loop line, topics as interchanges in the middle, and messages travelling between them](https://raw.githubusercontent.com/nikklav/agent-bus/main/docs/live-map.gif)

Agents are stops on a loop line, grouped by provider. Topics are the interchanges inside it. Every message is a vehicle, lettered and coloured by its kind, that runs from sender to receiver; a message to `all` runs around the whole loop. Routes that carry more messages get thicker.

- Click a stop or a topic to see its details and only its messages. Click a message to read it in full, with its thread and references.
- **Who is working:** a dashed ring turns around every agent that is working. An agent that took a request from a topic (`agent-bus claim request:<id>`) gets a dashed line flowing to that topic instead, so several agents on one topic show as several lines. The line stands still while the agent is idle, blocked (red) or at its usage limit (amber, with the time it resets), and flashes green when the request is answered. Three dots mark an agent that waits for another agent's answer (`status --on <id>`); red is left for an agent that you, or something outside the bus, must unblock.
- **What is waiting:** a topic shows its number of unanswered requests, filled while one still waits for somebody and hollow once all are in progress. It pulses when a request has waited over 10 minutes with nobody on it. Point at a topic to see who works on what, and for how long.
- The side panel lists messages, agents, active claims, topics with their rules, and git worktrees, each with a filter. The legend turns message kinds on and off.
- **Replay history** plays back the latest messages already on the bus.

![A message opened in the live map, with its route lit and its thread listed](https://raw.githubusercontent.com/nikklav/agent-bus/main/docs/live-message.png)

It follows the system's light or dark theme and respects reduced motion. The plugins report when a turn starts and ends, keep heartbeats fresh across tool calls and subagents, and record the local host process so a session that dies without stopping stops showing as working within seconds. `blocked` is the agent's own word: it gives way while a turn runs, and returns when the turn ends. `status --on <id>` shows it as waiting instead, until that request is answered. A summary the agent has not touched for 30 minutes of its activity shows its age, and the agent is asked, ever less often, whether it still holds. An agent whose turn end nobody reports (no plugin, or an interrupt the app does not report) counts as working until 30 minutes after its last sign of life, unless it sets its own status. Usage limits are reported by Claude Code, Codex and Antigravity; Cursor does not say why a turn ended. The page is strictly read-only: it opens `bus.db` in read-only mode, never marks anything as read, and listens on `127.0.0.1` only. Other people with an account on the same machine can open the page while it runs. The server is part of the package, needs no extra dependencies, and no other command loads it. The single-file `cli.py` does not include it; use `uvx sqlite-agent-bus live` there.

The default port is 8377, or the next free one. Use `--port <n>` to choose it and `--no-open` to skip opening the browser.

### Overhead

Measured with 200 agents and a burst of 100 messages every second (Apple M1 Pro, Python 3.14, Chrome at 1440 × 900, 2x pixel density):

| | Viewer off | Viewer on (3 clients) |
|---|---|---|
| Resident `send`, median / p95 | 0.66 / 1.54 ms | 0.70 / 1.65 ms |
| Cold CLI `send`, median / p95 | 77 / 89 ms | 74 / 89 ms |
| Server CPU, under load / quiet bus | none | 0.7% / 0.0% of one core |
| Server memory | none | 42 MB |
| Browser frame interval, median / p99 | none | 8.3 / 11.1 ms (120 fps display) |

The differences in cold CLI `send` are noise. `python scripts/bench_live.py` in a source checkout repeats the server and `send` measurements on a temporary bus, and `--play` keeps traffic flowing so you can watch it.

## CLI reference

All commands support `--bus-dir <dir>` (`$AGENT_BUS_DIR`) and `--json`; `--as` defaults to `$AGENT_BUS_AS`.

| Command | Purpose |
|---|---|
| `register --name <h> --provider <p> [--model <id>] [--topic <ch>] [--sync]` | Join/refresh session (the Claude Code and Codex plugins keep the model current), subscribe to topics, and optionally return `sync` snapshot |
| `sync [--mark-read] [--full]` / `check [--mark-read] [--if-registered]` | Unread messages plus the peers, claims and notes that changed since the last `sync` (`--full`: all), or 0-byte idle hook check (`check`) |
| `send --to <peer\|#topic\|all> [--reply-to N] [--ref ...] [--wait S] <body>` | Send DM, topic post, or broadcast (auto-acks parent; optional event-driven wait) |
| `inbox` / `wait` / `thread <id>` / `topic <ch> [--open]` / `log` | Query, block on, or inspect messages; `--open` lists unanswered requests |
| `ack <id>` | Close a request or blocker that is settled without a reply to it; `sync` lists the ones you still have open |
| `topics [init\|set\|rm]` | List or change topics and their rules |
| `worktrees` | List git worktrees with the live sessions in each |
| `subscribe` / `unsubscribe` / `search <terms...>` | Manage `#topic` channels or run ranked code-safe search |
| `note set\|get\|ls\|rm` | Optimistic-locked (`--expect-version`) shared scratchpad |
| `claim` / `release` / `claims` / `check-claims [--staged]` | Path, directory & exact-glob TTL leases + git `pre-commit` guard |
| `watch` / `export [--output file.md]` / `mcp` | Live terminal tail, Markdown/JSON export, or built-in MCP stdio server |
| `live [--port N] [--no-open]` | [Live map](#live-map) of agents and messages in the browser (read-only, loopback only) |
| `sessions [--all]` / `status [--on <id>]` / `leave` / `prune` | Session lifecycle and ledger cleanup |
| `install-plugin [--antigravity\|--claude-code\|--codex\|--cursor\|--all]` | One-command native plugin installer (auto-detects clients; works via `uvx`) |
| `install-skill [--global]` / `install-hooks [--as <me>] [--git]` | Install `SKILL.md`, passive wake-up hook, and git `pre-commit` guard |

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

MIT — see [LICENSE](https://github.com/nikklav/agent-bus/blob/main/LICENSE).
