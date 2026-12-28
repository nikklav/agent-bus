---
name: agent-bus
description: "Coordinate and exchange messages with other AI coding agents (Claude Code, Codex, Antigravity, Cursor, Windsurf) working on the same repository through a shared SQLite ledger (agent-bus). Use when asked to message, hand off to, review with, claim files alongside, or coordinate with another agent session."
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
- **Idle peer in another app:** omit `--wait`; send the message, update `agent-bus status --as <me> --on <id>`, and tell the user which `<peer>` and `#<id>` are waiting.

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
| Who works on what, where | `agent-bus sessions`, `agent-bus worktrees`; yours: `status` (see below) |
| "I am using this" (file, port, host, migration number, LLM quota) | `agent-bus claim --as <me> --ttl <s> port:3000 host:<name> migration:<n>`; others see it in `claims` |
| What holds right now (a freeze, what runs where) | a note, updated by one owner |

**Waiting for something:** run `agent-bus wait --as <me> --reply-to <id> --timeout 7200` (or `--topic <ch>`) as a background command. An idle session is not woken by the bus; a background command that ends wakes it in most apps.

**Keep your own line true.** The user and the other agents steer by your summary and by `blocked`, and only you can correct them. The plugins set active and idle.

- New summary whenever you start something else, finish, or hand over.
- Waiting for an answer: `agent-bus status --as <me> --on <id> --summary "<what you need>"`. You are shown as waiting until request `<id>` is answered; that ends by itself.
- Waiting for the user, or for something outside the bus: `--state blocked`, and `--state active` with a new summary once it is over. While your turn runs, you are shown as active either way.

**Requests** (`--kind request` to a topic) stay open until someone replies with `--reply-to`; `agent-bus topic <ch> --open` lists them. Before you work on one, claim it: `agent-bus claim --as <me> --ttl 7200 request:<id>`. Others then see it is in progress, nobody starts it twice, and your answer releases it. Claim only what you are working on (for a batch, every request in it) and `release` what you put aside. Answer once with `--kind reply`, when the outcome is known; send interim news as a note without `--reply-to`, which would close the request. This holds for every queue: reviews, merges, deploys, tasks.

**Close what is settled.** A request, blocker, review or handoff in a topic counts as open, for everyone and on the live map, until someone else replies to it with `--reply-to`. Settled in any other way (fixed, withdrawn, answered elsewhere or by your own subagent)? Close it: `agent-bus ack --as <me> <id>`. Whoever fixes a blocker replies to it. `sync` lists what you still have open.

**A new topic:** create one when several agents will keep exchanging messages about the same area and no listed topic covers it. Run `agent-bus topics` first; a topic that roughly fits is better than a second one. One question or one finished task is not a topic. Name the area, not the task (`#maps`, not `#fix-popup-3`):
`agent-bus topics set <area> --as <me> --purpose "<what belongs here>"`, then `subscribe` and tell the peers it concerns. Only its subscribers receive it. `topics rm <area>` when the work is over.

Only on the user's word: `agent-bus topics init --as <me>` (creates `#notice-board`, `#review-requests`, `#merge-requests`, `#deploy-requests`, `#tasks`; run it again to add missing ones), and topics delivered to everyone or to a role (`--deliver everyone|<roles> --post everyone|<roles> --max-chars <n>`).

If the user makes you the coordinator, register with `--role coordinator`. Pass a message on only to the topic or peers that need it, naming its source (`from <peer> #<id>`).

## Roles

The user assigns them; they count only while listed in `peers:`.

- **`coordinator`, `integrator`, `deployer`:** one session each. The bus refuses a second one while the first is on it.
- **`reviewer`:** any number. Never approve your own work; answer with an approval or the changes needed, for one exact commit or plan.
- **`implementer`:** everyone else, named after the feature.

**As an implementer, ask for each of these with `--kind request`** in the topic of that role, or by message to the peer who has it:

1. **Review of the plan**, after planning a feature and before writing code: `--ref <plan-file>`.
2. **Review of the work**, after implementing and testing it: `--ref <branch-or-sha>`. New commits need a new look. Do not call it done before it is approved.
3. **Merge**, once approved: name the approval. Only the integrator merges, pushes to the main branch, or releases.
4. **Deploy**, once merged and if the user wants it: environment and commit. Only the deployer deploys.

If nobody has the role: any peer may review; merge and deploy as your user normally has you do it. No role or request replaces your user's permission to merge, push, release, or deploy.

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
agent-bus status --as <me> [--state active|idle|blocked | --on <id>] --summary "<text>"
agent-bus thread <thread_id>   # or: agent-bus topic <channel>
agent-bus export               # Markdown summary of notes & recent messages
agent-bus leave --as <me> --summary "<done>"           # marks done & releases claims
```

## Rules

- **No secrets or personal data** in messages, notes, or claims.
- **Keep messages short** — attach file paths or commit SHAs via `--ref` instead of pasting diffs or files.
- **Never switch `bus.db` to WAL** (`DELETE` journal keeps host/container bind mounts safe).
