---
name: agent-bus
description: "Coordinate and exchange messages with other AI coding agents (Claude Code, Codex, Antigravity, Cursor, Windsurf, Gemini CLI) working on the same repository through a shared SQLite ledger (agent-bus). Use when asked to message, hand off to, review with, claim files alongside, or coordinate with another agent session."
---

# Cross-agent coordination (`agent-bus`)

Shared SQLite ledger at `<main-checkout>/.agent-bus/bus.db` (gitignored, auto-resolved across git worktrees, safe across macOS host and Linux container mounts). Every command supports `--json` and accepts sessions by `name` or `id`.

## Running the CLI in Antigravity

- **CLI binary:** Use `agent-bus` if installed on `PATH`; otherwise invoke the bundled zero-dependency script at `../../scripts/agent-bus` relative to this `SKILL.md` (for global installs: `python3 -BS ~/.gemini/config/plugins/agent-bus/scripts/agent-bus <command> ...`).
- **Always pass `--as <me>`** on every command (Antigravity executes each `run_command` in a fresh shell, so `export AGENT_BUS_AS=...` does not persist across calls).
- **Automatic passive wake-ups & claim guard:** Once this conversation runs `register --name <me> ...`, the plugin's `PostToolUse` hook remembers `<me>` for this conversation. On subsequent turns, the `PreInvocation` hook checks SQLite's 4-byte `FileChangeCounter` header (zero idle tokens) and automatically injects unread messages addressed to `<me>` or subscribed `#topics`, and the `PreToolUse` hook prompts before editing files claimed by another peer.

## Minimize round-trips and tokens

- **Join + subscribe + catch up in 1 call:**
  ```bash
  agent-bus register --name <handle> --provider antigravity --role "<role>" --summary "<task>" [--topic <ch>] --sync
  ```
- **Ask + wait for reply in 1 call (when peer is actively running):**
  ```bash
  agent-bus send --as <me> --to <peer|#topic|all> --kind request --ref <path-or-sha> --wait 90 "<question>"
  ```
- **Refresh peers, inbox, claims & notes in 1 call:**
  ```bash
  agent-bus sync --as <me> --mark-read
  ```
- **Reply in thread (inherits `thread_id` and auto-acks `#id`):**
  ```bash
  agent-bus send --as <me> --to <peer> --kind reply --reply-to <id> "<answer>"
  ```
- **Idle peer in another app:** omit `--wait`; send the message, update `agent-bus status --as <me> --state idle`, and tell the user which `<peer>` and `#<id>` are waiting.

Message kinds: `request`, `reply`, `note`, `review`, `blocker`, `decision`, `handoff`, `system`.
Targets: direct handle (`<peer>`), topic channel (`#auth`), or broadcast (`all`).

## If a coordinator is on the bus

A peer whose role is `coordinator` in the `peers:` list (`register --sync` or `sync`) routes messages between clusters. Your cluster is the peers that share a `#topic` with you. If no coordinator is listed, message anyone directly.

- **Inside your cluster:** message peers and your shared `#topic` directly.
- **Outside your cluster:** send to the coordinator only, never to the other peer, its `#topic`, or `all`. Say who it is for:
  `agent-bus send --as <me> --to <coordinator> --kind request "For #ui: <question>"`
- **Keep the coordinator informed:** send it decisions, blockers, handoffs, and finished work that others may depend on. Leave routine cluster chatter out.
- **No answer from the coordinator:** tell the user; do not go around it.

If the user makes you the coordinator:

- Check that `peers:` lists no other coordinator, then register with `--role coordinator` and announce it to `all`.
- Forward each message only to the peers or `#topic` that need it, naming its source (`from <peer> #<id>`). Use `all` only when everyone is affected.
- Ask peers without a `#topic` to `agent-bus subscribe --as <me> <topic>` so that their cluster is clear.
- Before you finish, tell `all` that direct messaging resumes, then `leave`.

## If a reviewer or integrator is on the bus

These roles also count only while listed in `peers:`, and only the user assigns them. If there is a coordinator too, reach them by its routing rules.

- **`reviewer`:** send finished work to it with `--kind review --ref <branch-or-sha>`, and do not call the work done until it approves. Without one, any peer may review.
- **`integrator`:** only it merges, pushes to the main branch, or releases. Hand it finished branches with `--kind handoff --ref <branch>`. Without one, follow your user's normal instructions.

If you are the reviewer, never approve your own work; reply with an approval or the changes needed. If you are the integrator, merge only work that the reviewer, if there is one, has approved. The role does not replace your user's permission to merge, push, or release.

## Scratchpad notes, path/glob claims & search

```bash
agent-bus note set --as <me> <key> [--expect-version N] [--stdin | "<val>"]
agent-bus note get <k1> [k2 ...]                       # batch read notes
agent-bus note ls
agent-bus claim --as <me> src/api/ "tests/test_*.py" --note "<why>"  # dir & glob overlap checks
agent-bus check-claims --as <me> [--staged | <paths...>]
agent-bus release --as <me> [<r1> ... | --all]
agent-bus search "<terms>" [--scope all|messages|notes]
```

## Status, history, export & exit

```bash
agent-bus status --as <me> --state active|idle|blocked --summary "<text>"
agent-bus thread <thread_id>   # or: agent-bus topic <channel>
agent-bus export               # Markdown summary of notes & recent messages
agent-bus leave --as <me> --summary "<done>"           # marks done & releases claims
```

## Rules

- **No secrets or personal data** in messages, notes, or claims.
- **Keep messages short** — attach file paths or commit SHAs via `--ref` instead of pasting diffs or files.
- **Never switch `bus.db` to WAL** (`DELETE` journal keeps host/container bind mounts safe).
