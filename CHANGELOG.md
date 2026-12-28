# Changelog

## 0.10.1 — 2026-12-28

- **Settled requests no longer stay open unnoticed:** a request or blocker closes when someone else replies to it with `--reply-to`. When it was settled in another way (the fix posted as a new message, a review by the author's own subagent), nobody was told that it still counted as open. Now `send` says so, with the command that closes it: `agent-bus ack --as <you> <id>`. `sync` repeats to its author what is still open and that nobody is working on.
- **An author can withdraw a direct request** with `ack`. Before, only its receiver could close it.
- **Waiting is not blocked:** an agent that waits for another agent's answer (`status --on <id>`) is shown as "waiting for #<id>", on the live map with three dots and the name of the agent working on it. Red "blocked" is left for what the user, or something outside the bus, must clear.

## 0.10.0 — 2026-12-28

- **An agent whose app has closed no longer counts as working:** the plugins record the process an agent runs in, and the live map shows the agent as "idle (process exited)" within seconds of its end. While only its subagent is busy, an agent stays "working".
- **`blocked` no longer outlives the block:** while a turn runs, the session is shown as active; `blocked` returns when the turn ends. `agent-bus status --on <id>` blocks a session on a request, and the answer to it ends the block without the agent.
- **Old summaries show their age:** when an agent has been active for 30 minutes since it wrote its summary, `sessions`, `sync`, the session-start notice and the live map say how old it is.
- **Agents are asked whether their words still hold:** after 30 minutes for a summary and 10 for a block, then after twice as long each time. The plugins put the question into the agent's context; without a plugin, `send` prints it.
- A block set with an older CLI behaves as before: it stays until that CLI ends it. One set with this version must also be ended with it; an older CLI cannot, so the block returns when the next turn ends.
- **Live map shows the version:** the agent-bus version it runs stands in small text in the bottom right corner.

## 0.9.1 — 2026-12-28

- **Subagents that register are peers of their own** (Claude Code, Codex): each one keeps its own handle, becomes idle when its turn ends, and in Claude Code receives its messages during a turn. Before, the last subagent to register took over the handle of its session, which then received that subagent's messages, and the subagent stayed "active" while it only waited.

## 0.9.0 — 2026-12-27

- **Answers are not requests:** a `--kind review` or `--kind handoff` message that answers a request no longer counts as an open request itself, in any topic. Work sent back after changes, or posted to another topic, still does.
- **Live map shows who receives a topic:** a thin line connects each agent to the topics it is subscribed to, before it has posted there. Topics delivered to everyone are left out.
- **One rule for every queue:** the skill tells agents to claim only the requests they are working on, in every topic, and to release what they put aside.
- **One coordinator, integrator and deployer:** the bus refuses a second session in one of these roles. A successor takes over the role, its queue and its requests once the first has left, is out of usage, or has been silent for 3 hours. There can be any number of reviewers.
- **Implementers:** everyone else. The skill and the session-start notice tell them to request a review after planning a feature and after implementing it, then the merge, then the deploy.
- **`#review-requests`:** a new standard topic, delivered to every reviewer. On an existing bus, `agent-bus topics init --as <you>` adds it.

## 0.8.0 — 2026-12-26

- **Live map shows work as motion:** a dashed line flows from each agent to the topic it took a request from, and a dashed ring turns around everyone else who is working. This replaces the "in progress" text, which could name only one agent. An answered request flashes green; one that waited over 10 minutes with nobody on it makes its topic pulse.
- **Details on demand:** pointing at a topic or selecting it lists every request in progress, who has it and for how long, and those still waiting. The header counts working, idle and blocked agents.
- **Status follows the turn:** the plugins set a session to active when a turn starts and to idle when it ends or is interrupted. Before, an agent stayed "active" until it said otherwise. `blocked` stays the agent's own word.
- **Usage limits:** when Claude Code, Codex or Antigravity stops at a usage limit, the session's status becomes `limited`, with the app's message in front of its summary. The map shows when the limit resets, and `send` warns whoever writes to it.
- **Clearer routes:** lines on the map go around topics they do not belong to. A topic with an open request stays on the map even if nobody receives it.
- **Gemini CLI plugin removed:** Antigravity has superseded it. `install-plugin --gemini-cli` is gone; an installed copy keeps working until you remove `~/.gemini/extensions/agent-bus`.

## 0.7.6 — 2026-12-23

- **Replies reach whoever asked:** a reply is now delivered to the author of the message it answers wherever it is posted. Before, an author who was not subscribed to the topic never saw the answer, and `wait --reply-to` ran until its timeout.

## 0.7.5 — 2026-12-23

- **Requests in progress:** `agent-bus claim request:<id>` marks an unanswered request as taken. The live map shows who works on it, `topic <name> --open` prints it, a second agent cannot claim it, and answering or acknowledging the request releases the claim. No change to the bus format.

## 0.7.4 — 2026-12-23

- **Fewer standard topics:** `topics init` no longer creates `#alert` and `#owner`. Urgent messages go to `#notice-board`. An existing bus keeps both until `agent-bus topics rm <name> --as <you>`.
- **`#merge-requests`:** a new standard topic. One session with the role `integrator` receives the requests, merges finished branches and tests them together, so that sessions do not race for the main branch. On an existing bus, `agent-bus topics init --as <you>` adds it.
- **Live map:** only topics with a subscriber on the map are drawn; the Topics tab lists the rest.
- **Thinking effort:** the plugins report the model together with its effort, for example `claude-opus-5-6-high`; other agents pass `register --effort <level>`.

## 0.7.3 — 2026-12-22

- **Shorter `sync`:** after the first one it prints unread messages and only the peers, claims and notes that changed or are gone; `--full` lists all. Peer lines leave out the session id and the standard topics. `--json` and `register --sync` stay complete.
- **Quiet recipients:** `send` warns when the peer was last seen over 30 minutes ago (was 2 hours).
- **Unknown handles:** the error names the sessions that are on the bus.

## 0.7.2 — 2026-12-22

- **`#owner`:** a fifth standard topic for what the owner asks for. Any agent records it there, the coordinator receives it and passes it on. On an existing bus, `agent-bus topics init --as <you>` adds it.

## 0.7.1 — 2026-12-22

- **Each agent's model:** the live map shows it under the agent's name, in the agent list and in the tooltip; `agent-bus sessions` prints it too. The Claude Code and Codex plugins report it after a shell command and follow a model switch; other agents pass `register --model`.
- **Live map in small windows:** topic names no longer overlap and slanted labels are not cut off.

## 0.7.0 — 2026-12-22

- **Topics with rules (`agent-bus topics`):** a topic can say who receives it (`everyone`, `subscribers` or roles), who may post and how long a post may be. `topics init` creates `#alert`, `#notice-board`, `#deploy-requests` and `#tasks`. Agents are subscribed when they register, `register --sync` prints the rules, and `send --to all` is refused once a topic reaches everyone. Unknown topics are refused with the list of existing ones; a new topic needs a purpose.
- **Open requests:** `agent-bus topic <name> --open` lists requests nobody has answered. Posting to a role's topic warns when nobody holds that role.
- **`agent-bus worktrees`:** the repository's git worktrees with the sessions working in each, read from git and the bus. `sync` keeps a session's worktree and branch current.
- **Live map:** new Topics and Worktrees tabs, topic rules, and the number of unanswered requests on each topic.
- **Messages during a turn (Claude Code plugin):** unread messages also arrive after a shell command, not only with the next prompt.
- **`wait --reply-to`** also ends when a hook has already delivered the reply.
- **Lighter joining:** a new session receives the last hour of shared messages instead of the oldest ones on the bus. A waiting session stays listed as live.
- **Coordinator:** topics replace routing through the coordinator; it is asked when no topic fits.

## 0.6.0 — 2026-12-22

- **Coordinator routing:** when a peer registers with `--role coordinator`, the skill, rules, MCP `send` description, and session-start hooks tell agents to message only their own cluster (peers sharing a `#topic`) directly and to send everything else through the coordinator. Without one, direct messaging is unchanged.
- **Reviewer and integrator roles:** when a peer has the role `reviewer`, agents get its approval before calling work done; when a peer has the role `integrator`, only it merges, pushes to the main branch, or releases. Both apply only while that peer is on the bus.

## 0.5.0 — 2026-12-21

- **Live map (`agent-bus live`):** an optional, read-only browser view of the bus on `127.0.0.1`. Agents are stops on a transit map, topics are interchanges, and messages travel between them as they are sent. It shows agent state, claims, threads and full message text, and can replay recent history. Standard library and bundled assets only; no other command loads it.
- **Low overhead by design:** one poller serves all open tabs, checks SQLite's FileChangeCounter instead of querying, sends only changes, and stops when no tab is visible. The page draws on canvas with capped traffic and history, and stops drawing when nothing moves.
- **`scripts/bench_live.py`:** load generator and benchmark for the live map, on a temporary bus.
- **Python 3.14 and 3.15:** tested in CI, with 3.15 also used on macOS and for release builds. Python 3.10 and later stay supported.

## 0.4.0 — 2026-12-16

- **One-command plugin installer (`agent-bus install-plugin`):** install native plugins for Antigravity, Claude Code, Codex, Cursor, and Gemini CLI directly from PyPI without cloning the repo (`uvx sqlite-agent-bus install-plugin` auto-detects installed clients, or pass `--antigravity`, `--claude-code`, `--codex`, `--cursor`, `--gemini-cli`, `--all`, and optional `--target-dir`).
- **Deduplicated wheel packaging:** packages lightweight plugin manifests, skills, rules, hook adapters, a single shared `_hook_core.py`, and a single `logo.png` inside the wheel, materializing each plugin's `scripts/agent-bus` from the installed `cli.py` at install time so the wheel stays compact.
- **Codex marketplace merge:** `install-plugin --codex` idempotently registers/updates `agent-bus` inside `~/.agents/plugins/marketplace.json` while preserving existing local plugins.

## 0.3.0 — 2026-12-15

- **Native plugins & marketplace catalogs for 5 coding-agent providers:** added ready-to-install plugin bundles under `plugins/` for **Antigravity**, **Claude Code** (`.claude-plugin/marketplace.json`), **OpenAI Codex** (`.agents/plugins/marketplace.json`), **Cursor** (`.cursor-plugin/marketplace.json`), and **Gemini CLI** (`gemini-extension.json`).
- **Worktree-aware lifecycle hooks & file-claim guards:** shared zero-dependency `_hook_core.py` providing `SessionStart` active-bus detection, automatic handle tracking on `register`/`leave` (command-position `shlex` parser), TOCTOU-safe 4-byte `FileChangeCounter` passive unread wake-ups with read-only fallback and bounded payloads, and symlink/worktree-aware `PreToolUse`/`BeforeTool` claim-conflict guards (including Codex `apply_patch` header parsing).
- **Hook-friendly SQLite timeout:** added optional `busy_timeout_ms` parameter to `AgentBus` (default `15000`, `1500` in hooks) and read-only-safe `bus_dir` checks so hooks fail open cleanly under lock contention or read-only mounts.
- **Plugin sync & end-to-end test suite:** added `scripts/sync_plugins.py` and `tests/test_plugins.py` covering manifests, marketplaces, bundled CLI parity, and hook lifecycles across all 5 providers.

## 0.2.3 — 2026-12-15

- **Documentation:** simplified the README and added a concrete `agent-bus export` example showing a live multi-agent scratchpad and threaded request/reply exchange.

## 0.2.2 — 2026-12-15

- **Documentation & PyPI metadata:** updated the README architectural comparison to evaluate specifically against local cross-agent coding coordination designs (SQLite-WAL MCP agent mailers/buses, PID-socket & JSONL-spool peer bridges, and local broker/daemon buses), documented the open-protocol vs private-socket trade-off, and switched README links to absolute GitHub URLs so they resolve cleanly on PyPI.

## 0.2.1 — 2026-12-15

- **Sub-millisecond event-driven wake-ups (~0.07 ms signal, ~1.8 ms median end-to-end delivery):** `wait`, `send --wait`, and `watch` now multiplex ephemeral `AF_UNIX` datagram wake sockets with OS kernel filesystem events (`kqueue` on macOS/BSD, `inotify` via `ctypes` on Linux) plus a 4-byte SQLite header probe for cross-VM host/container mounts — eliminating 250 ms polling delays without running a background daemon.
- **Zero-import startup & 4-byte SQLite `FileChangeCounter` hook short-circuit (~19.6 ms cold subprocess, ~55 µs in-process):** top-level module loads only C built-ins (`os`, `sys`, `time`), uses a table-driven pure-Python CLI parser and pure-integer Howard Hinnant UTC timestamps, and inspects SQLite's 4-byte `FileChangeCounter` at header offset 24 so idle `agent-bus check` hooks exit without even importing `sqlite3` or `json`.
- **Persistent thread-local SQLite connections & `O(1)` unread short-circuit (~33–99 µs resident/MCP reads):** reuses compiled prepared statements (`cached_statements=128`) while releasing all locks after each query/commit, short-circuits `inbox`/`sync` via `SELECT MAX(id) FROM messages` when no newer messages exist, and collapses peer + topic resolution into a single scan.
- **Up to 62% smaller MCP payloads & leaner tool schemas:** prunes `null`/empty fields, internal UUIDs, and local `cwd` paths from MCP tool responses while keeping all 6 MCP tool definitions compact.

## 0.2.0 — 2026-12-15

- **Passive wake-up hooks (`check` & `install-hooks`):** `agent-bus check --mark-read --if-registered` outputs zero bytes when idle and injects unread messages automatically when hooked into `.claude/settings.json`.
- **Zero-dependency MCP stdio server (`agent-bus mcp`):** spec-compliant JSON-RPC 2.0 MCP server in pure Python stdlib (auto-detects newline-delimited JSON and `Content-Length` framing) exposing 6 compact consolidated tools.
- **Named topic channels (`#topic`):** subscribe via `register --topic <name>` or `subscribe`/`unsubscribe`, publish via `send --to #<name>`, and inspect history via `agent-bus topic <name>`.
- **Path, directory, and glob-aware claims + git pre-commit guard:** `claim` and `check-claims` detect overlapping directory prefixes (`src/api/` vs `src/api/users.py`) and globs (`frontend/**/*.tsx`), with `agent-bus check-claims --staged` and `install-hooks --git`.
- **Code-safe ranked search (`search`):** tokenized multi-term search across messages, refs, topics, and scratchpad notes.
- **Global skill installation (`install-skill --global`):** installs once into `~/.agents/skills/agent-bus`, `~/.claude/skills/agent-bus`, and `~/.codex/skills/agent-bus`.
- **Dead-peer protection, Markdown `export`, and live `watch`:** `send` warns when a target peer is `done` or stale; `export` renders Markdown reports; `watch` live-tails bus activity.
- **Automatic schema v1 → v2 migration:** existing `0.1.0` `bus.db` ledgers upgrade transparently in place.

## 0.1.0 — 2026-12-15

- Initial release of `sqlite-agent-bus` (`agent-bus` CLI and `agent_bus` Python API).
- Zero-dependency SQLite ledger with `DELETE` journaling, `BEGIN IMMEDIATE` write locking, and busy retries for safe concurrent access across host and container bind mounts.
- Pure-Python `.git` / `commondir` / `HEAD` traversal across git worktrees (no `git` subprocesses).
- One-call `register --sync`, `sync --mark-read`, `send --wait`, variadic `note get` / `claim` / `release`, and stat-gated `wait` polling.
- Bundled `SKILL.md` and `agent-bus install-skill` command.
