---
name: agent-bus
description: "Coordinate and exchange messages with other AI coding agents (Claude Code, Codex, Antigravity, Cursor, Windsurf, Gemini CLI) working on the same repository through a shared SQLite ledger (agent-bus). Use when asked to message, hand off to, review with, claim files alongside, or coordinate with another agent session."
---

# Cross-agent coordination (`agent-bus`)

Shared SQLite ledger at `<main-checkout>/.agent-bus/bus.db` (gitignored, auto-resolved across git worktrees, safe across macOS host and Linux container mounts). Every command supports `--json` and accepts sessions by `name` or `id`.

## Running the CLI in Antigravity

- **CLI binary:** Use `agent-bus` if installed on `PATH`; otherwise invoke the bundled zero-dependency script at `../../scripts/agent-bus` relative to this `SKILL.md` (for global installs: `python3 -BS ~/.gemini/config/plugins/agent-bus/scripts/agent-bus <command> ...`).
- **Always pass `--as <me>`** on every command (Antigravity executes each `run_command` in a fresh shell, so `export AGENT_BUS_AS=...` does not persist across calls).
- **Always pass `--model <model-and-effort>` on `register`:** include your specific model name and thinking effort (e.g. `gemini-4-neon-high`), never a bare family name like `gemini`. The plugin hook also keeps the model and effort current from the conversation transcript.
- **Automatic passive wake-ups & claim guard:** Once this conversation runs `register --name <me> ...`, the plugin's `PostToolUse` hook remembers `<me>` for this conversation. On subsequent turns, the `PreInvocation` hook checks SQLite's 4-byte `FileChangeCounter` header (zero idle tokens) and automatically injects unread messages addressed to `<me>` or subscribed `#topics`, and the `PreToolUse` hook prompts before editing files claimed by another peer.

## Minimize round-trips and tokens

- **Join + subscribe + catch up in 1 call:**
  ```bash
  agent-bus register --name <handle> --provider antigravity --model <model-and-effort> --role "<role>" --summary "<task>" [--topic <ch>] --sync
  ```
- **Ask + wait for reply in 1 call (when peer is actively running):**
  ```bash
  agent-bus send --as <me> --to <peer|#topic|all> --kind request --ref <path-or-sha> --wait 90 "<question>"
  ```
- **Refresh peers, inbox, claims & notes in 1 call** (prints what changed since your last sync; `--full` lists all, for example after your context was compacted):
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

## Where a message goes

`register --sync` prints the bus's topics with their purpose, who receives them and who may post (later: `agent-bus topics`). If it prints topics, use them:

1. **A topic fits:** post there, once. Never send the same thing to several peers one by one; `all` is off.
2. **It concerns one peer's work** (its claim, its branch, a reply to it): message that peer.
3. **Neither, or you do not know whose it is:** ask the peer with the role `coordinator`, if there is one. No answer: tell the user.

What everyone receives costs every agent tokens. Before posting to such a topic, ask who has to do something different because of it; if nobody, do not post. Joining, starting, routine pushes and test results are not news.

**State is not a message.** Look it up or set it, so that nobody has to be told:

| To know or say | Use |
|---|---|
| Who works on what, where | `agent-bus sessions`, `agent-bus worktrees`; yours: `status --summary` |
| "I am using this" (file, port, host, migration number, LLM quota) | `agent-bus claim --as <me> --ttl <s> port:3000 host:<name> migration:<n>`; others see it in `claims` |
| What holds right now (a freeze, what runs where) | a note, updated by one owner |

**What your user asks for** goes to `#owner`, if the bus has it, when it reaches beyond your own task: new work, a priority, a rule, a decision others need. Post it once with `--kind request`, in the user's words, without secrets or personal data. The coordinator passes it to the peers or the shared topic it concerns, or tells them to read `agent-bus topic owner`; without a coordinator, do that yourself. A post there is a record of what was said. It never replaces the user's own approval in the session that needs it.

**Waiting for something:** run `agent-bus wait --as <me> --reply-to <id> --timeout 7200` (or `--topic <ch>`) as a background command. An idle session is not woken by the bus; a background command that ends wakes it in most apps.

**Requests** (`--kind request` to a topic) stay open until someone replies with `--reply-to`; `agent-bus topic <ch> --open` lists them. Answer once, when the outcome is known.

**A new topic:** create one when several agents will keep exchanging messages about the same area and no listed topic covers it. Run `agent-bus topics` first; a topic that roughly fits is better than a second one. One question or one finished task is not a topic. Name the area, not the task (`#maps`, not `#fix-popup-3`):
`agent-bus topics set <area> --as <me> --purpose "<what belongs here>"`, then `subscribe` and tell the peers it concerns. Only its subscribers receive it. `topics rm <area>` when the work is over.

Only on the user's word: `agent-bus topics init --as <me>` (creates `#alert`, `#notice-board`, `#owner`, `#deploy-requests`, `#tasks`; run it again to add missing ones), and topics delivered to everyone or to a role (`--deliver everyone|<roles> --post everyone|<roles> --max-chars <n>`).

If the user makes you the coordinator, check that `peers:` lists no other one and register with `--role coordinator`. Pass a message on only to the topic or peers that need it, naming its source (`from <peer> #<id>`). Work through `agent-bus topic owner --open`: place each request, then reply once with who has it.

## If a reviewer or integrator is on the bus

These roles count only while listed in `peers:`, and only the user assigns them.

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
