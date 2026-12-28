#!/usr/bin/env -S python3 -S
"""Cross-agent communication and coordination ledger backed by SQLite.

Shared across coding assistants (Claude Code, Antigravity, Codex, Cursor, etc.),
git worktrees, and both sides of host / container bind mounts.

Performance & storage architecture:
  - Top-level module loads only C built-ins (``os``, ``sys``, ``time``); ``sqlite3``,
    ``json``, sockets, and kernel watchers load lazily so idle hook checks exit in
    microseconds without touching SQLite when SQLite's 4-byte FileChangeCounter
    at header offset 24 is unchanged.
  - Persistent thread-local SQLite connections keep compiled prepared statements
    warm across calls while releasing all locks immediately after each query/commit.
  - Event-driven wake-ups multiplex ephemeral ``AF_UNIX`` datagram sockets with
    OS kernel filesystem events (``kqueue`` on macOS/BSD, ``inotify`` on Linux)
    plus a 4-byte FileChangeCounter probe for cross-VM host/container mounts.
  - Uses SQLite rollback journaling (``journal_mode=DELETE``) with
    ``BEGIN IMMEDIATE`` and busy retries rather than WAL so macOS host and Linux
    container VirtioFS mounts share ``bus.db`` without ``-shm`` mmap corruption.
"""

from __future__ import annotations

import os
import sys
import time

__version__ = "0.10.1"

_ASCII_LOWER_ALNUM = frozenset("abcdefghijklmnopqrstuvwxyz0123456789")
_NAME_CHARS = _ASCII_LOWER_ALNUM | frozenset("_-")
_TOPIC_CHARS = _ASCII_LOWER_ALNUM | frozenset("._/-")
_SCHEME_CHARS = _ASCII_LOWER_ALNUM | frozenset("_-")
_SQLITE_MAGIC = b"SQLite format 3\x00"

VALID_STATUSES = ("active", "idle", "blocked", "done")
# Only hooks set the status "limited"; the reason then precedes the summary.
LIMIT_SEPARATOR = " | "
VALID_KINDS = (
    "note",
    "request",
    "reply",
    "review",
    "blocker",
    "decision",
    "handoff",
    "system",
)
DEFAULT_CLAIM_TTL = 1800
STALE_WARN_SECONDS = 7200
QUIET_WARN_SECONDS = 1800
BUSY_RETRIES = 25
SCHEMA_VERSION = 5
HEARTBEAT_SKIP_SECONDS = 30.0
# How long a session's own words stand before it is asked whether they still hold.
SUMMARY_OLD_SECONDS = 1800.0
BLOCKED_OLD_SECONDS = 600.0
# A waiting session stays listed as a live peer (sessions go stale after 2 h).
WAIT_HEARTBEAT_SECONDS = 900.0
# A new session is caught up on recent shared messages, not on the whole history.
NEW_SESSION_CATCHUP_SECONDS = 3600.0
_MAX_MCP_FRAME_BYTES = 64 * 1024 * 1024
_LIBC_INOTIFY = None
_LIBC_CHECKED = False

_EMBEDDED_SKILL_MD = """---
name: agent-bus
description: "Coordinate and exchange messages with other AI coding agents (Claude Code, Codex, Antigravity, Cursor, Windsurf) working on the same repository through a shared SQLite ledger (agent-bus). Use when asked to message, hand off to, review with, or coordinate alongside another agent session."
---

# Cross-agent coordination (`agent-bus`)

Shared SQLite ledger at `<main-checkout>/.agent-bus/bus.db` (gitignored, auto-resolved across git worktrees, safe across macOS host and Linux container mounts). Every command supports `--json`, accepts sessions by `name` or `id`, and defaults `--as` to `$AGENT_BUS_AS`.

## Minimize round-trips and tokens

- **Join + subscribe + catch up in 1 call:**
  `agent-bus register --name <handle> --provider <app> --model <model-and-effort> --role "<role>" --summary "<task>" [--topic <ch>] --sync`
  Always include your specific model and thinking effort in `--model` (or pass `--effort <level>`), e.g. `gemini-4-neon-high` or `claude-opus-5-6-high`, never a bare family name like `gemini` or `claude`.
- **Ask + wait for reply in 1 call (when peer is actively running):**
  `agent-bus send --as <me> --to <peer|#topic|all> --kind request --ref <path-or-sha> --wait 90 "<question>"`
- **Refresh everything in 1 call:** `agent-bus sync --as <me> --mark-read` (unread messages, and what changed since your last sync; `--full` lists all, for example after your context was compacted)
- **Reply in thread (inherits `thread_id` and auto-acks `#id`):**
  `agent-bus send --as <me> --to <peer> --kind reply --reply-to <id> "<answer>"`
- **Idle peer in another app:** omit `--wait`; send the message, set `agent-bus status --as <me> --on <id>`, and tell the user which `<peer>` and `#<id>` are waiting.

Kinds: `request`, `reply`, `note`, `review`, `blocker`, `decision`, `handoff`, `system`. Address DMs (`<peer>`), topics (`#auth`), or everyone (`all`, only on a bus without shared topics).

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

## Scratchpad, path/glob claims & search

```bash
agent-bus note set --as <me> <key> [--expect-version N] [--stdin | "<val>"]
agent-bus note get <k1> [k2 ...]                       # batch read notes
agent-bus claim --as <me> src/api/ "tests/test_*.py" --note "<why>"  # dir & glob overlap checks
agent-bus check-claims --as <me> [--staged | <paths...>]
agent-bus release --as <me> [<r1> ... | --all]
agent-bus search "<terms>" [--scope all|messages|notes]
```

## Status, history & exit

```bash
agent-bus status --as <me> [--state active|idle|blocked | --on <id>] --summary "<text>"
agent-bus thread <thread_id>   # or: agent-bus topic <channel>
agent-bus leave --as <me> --summary "<done>"           # releases claims
```

## Rules

- **No secrets or personal data** in messages, notes, or claims.
- **Keep messages short** — attach file paths or commit SHAs via `--ref` instead of pasting diffs or files.
- **Never switch `bus.db` to WAL** (DELETE journal keeps host/container bind mounts safe).
"""

# Without hooks nothing reports the end of a turn, so there "active" is the default.
_UNBLOCK_SQL = """
    UPDATE sessions
    SET status = CASE
            WHEN status != 'blocked' THEN status
            WHEN turn_managed THEN 'idle' ELSE 'active' END,
        blocked_at = '', blocked_on = 0
"""
_ADDED_SESSION_COLUMNS = (
    ("turn_managed", "INTEGER NOT NULL DEFAULT 0"),
    ("host_pid", "TEXT NOT NULL DEFAULT ''"),
    ("summary_at", "TEXT NOT NULL DEFAULT ''"),
    ("blocked_at", "TEXT NOT NULL DEFAULT ''"),
    ("blocked_on", "INTEGER NOT NULL DEFAULT 0"),
    ("reminded_at", "TEXT NOT NULL DEFAULT ''"),
    ("acted_at", "TEXT NOT NULL DEFAULT ''"),
)

SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS sessions (
        id TEXT PRIMARY KEY,
        name TEXT UNIQUE NOT NULL,
        provider TEXT NOT NULL,
        model TEXT NOT NULL DEFAULT '',
        role TEXT NOT NULL DEFAULT '',
        cwd TEXT NOT NULL DEFAULT '',
        branch TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT 'active',
        summary TEXT NOT NULL DEFAULT '',
        last_seen_msg_id INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        heartbeat_at TEXT NOT NULL,
        turn_managed INTEGER NOT NULL DEFAULT 0,
        host_pid TEXT NOT NULL DEFAULT '',
        summary_at TEXT NOT NULL DEFAULT '',
        blocked_at TEXT NOT NULL DEFAULT '',
        blocked_on INTEGER NOT NULL DEFAULT 0,
        reminded_at TEXT NOT NULL DEFAULT '',
        acted_at TEXT NOT NULL DEFAULT ''
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        thread_id TEXT NOT NULL,
        topic TEXT NOT NULL DEFAULT '',
        reply_to INTEGER REFERENCES messages(id) ON DELETE SET NULL,
        from_session TEXT NOT NULL REFERENCES sessions(id),
        to_session TEXT REFERENCES sessions(id),
        kind TEXT NOT NULL DEFAULT 'note',
        subject TEXT NOT NULL DEFAULT '',
        body TEXT NOT NULL,
        refs_json TEXT NOT NULL DEFAULT '[]',
        created_at TEXT NOT NULL,
        acked_at TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_messages_to_id ON messages(to_session, id)",
    "CREATE INDEX IF NOT EXISTS idx_messages_thread_id ON messages(thread_id, id)",
    "CREATE INDEX IF NOT EXISTS idx_messages_topic_id ON messages(topic, id)",
    """
    CREATE TABLE IF NOT EXISTS subscriptions (
        session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
        topic TEXT NOT NULL,
        created_at TEXT NOT NULL,
        PRIMARY KEY (session_id, topic)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_subscriptions_topic ON subscriptions(topic)",
    """
    CREATE TABLE IF NOT EXISTS notes (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL,
        updated_by TEXT NOT NULL,
        version INTEGER NOT NULL DEFAULT 1,
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS claims (
        resource TEXT PRIMARY KEY,
        session_id TEXT NOT NULL REFERENCES sessions(id),
        note TEXT NOT NULL DEFAULT '',
        claimed_at TEXT NOT NULL,
        expires_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS topics (
        name TEXT PRIMARY KEY,
        purpose TEXT NOT NULL DEFAULT '',
        deliver TEXT NOT NULL DEFAULT 'subscribers',
        post TEXT NOT NULL DEFAULT 'everyone',
        max_chars INTEGER NOT NULL DEFAULT 0,
        updated_by TEXT NOT NULL DEFAULT '',
        updated_at TEXT NOT NULL
    )
    """,
)

# ``topics init``: name -> (purpose, deliver, post, max_chars).
STANDARD_TOPICS: dict[str, tuple[str, str, str, int]] = {
    "notice-board": (
        "What others must act on or wait for: something broken, a freeze, a deploy",
        "everyone",
        "everyone",
        400,
    ),
    "review-requests": (
        "Ask for a review of a plan or of finished work (--kind request); a reviewer "
        "answers in the thread",
        "reviewer",
        "everyone",
        1200,
    ),
    "merge-requests": (
        "Ask for a finished branch to be merged (--kind request); the integrator "
        "answers in the thread",
        "integrator",
        "everyone",
        1200,
    ),
    "deploy-requests": (
        "Ask for a deploy (--kind request); the deployer answers in the thread",
        "deployer",
        "everyone",
        1200,
    ),
    "tasks": (
        "Work to pick up, hand over or report as finished or blocked",
        "coordinator",
        "everyone",
        800,
    ),
}
OPEN_KINDS = ("request", "review", "blocker", "handoff")

# Roles that one session holds at a time. A successor may take the role once the
# holder is out of usage or silent for longer than the 2 hours agents `wait`.
SINGLE_ROLES = ("coordinator", "integrator", "deployer")
ROLE_SILENT_SECONDS = 3 * 3600

# Whether session `s` receives message `m`. A reply always reaches the author of
# the message it answers, wherever it is posted.
_REACHES_SQL = """
(
    m.to_session = s.id
    OR (m.to_session IS NULL AND m.topic = '')
    OR (m.topic != '' AND EXISTS (
        SELECT 1 FROM subscriptions sub
        WHERE sub.session_id = s.id AND sub.topic = m.topic
    ))
    OR EXISTS (
        SELECT 1 FROM messages asked
        WHERE asked.id = m.reply_to AND asked.from_session = s.id
    )
)
"""
VISIBILITY_SQL = f"EXISTS (SELECT 1 FROM sessions s WHERE s.id = ? AND {_REACHES_SQL})"


# ---------------------------------------------------------------------------
# Pure-arithmetic UTC ISO-8601 timestamps & zero-import helpers
# ---------------------------------------------------------------------------


def _now_ns() -> int:
    return time.time_ns()


def _iso_from_ns(ns: int | None = None) -> str:
    """Format epoch nanoseconds as ``YYYY-MM-DDTHH:MM:SS.ffffffZ`` using integer math."""
    val = time.time_ns() if ns is None else ns
    total_sec, ns_rem = divmod(val, 1_000_000_000)
    us = ns_rem // 1000
    days, day_sec = divmod(total_sec, 86400)
    hh, rem = divmod(day_sec, 3600)
    mm, ss = divmod(rem, 60)
    # Howard Hinnant's civil_from_days algorithm (proleptic Gregorian calendar).
    z = days + 719468
    era = (z if z >= 0 else z - 146096) // 146097
    doe = z - era * 146097
    yoe = (doe - doe // 1460 + doe // 36524 - doe // 146096) // 365
    y = yoe + era * 400
    doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
    mp = (5 * doy + 2) // 153
    d = doy - (153 * mp + 2) // 5 + 1
    m = mp + (3 if mp < 10 else -9)
    if m <= 2:
        y += 1
    return f"{y:04d}-{m:02d}-{d:02d}T{hh:02d}:{mm:02d}:{ss:02d}.{us:06d}Z"


def _iso(offset_seconds: float = 0.0) -> str:
    if offset_seconds == 0.0:
        return _iso_from_ns()
    return _iso_from_ns(time.time_ns() + int(offset_seconds * 1_000_000_000))


def _parse_iso_epoch(ts: str) -> float:
    """Parse ``YYYY-MM-DDTHH:MM:SS[.ffffff]Z`` into epoch seconds without strptime."""
    if len(ts) < 20 or ts[4] != "-" or ts[7] != "-" or ts[10] != "T" or ts[-1] != "Z":
        raise ValueError(f"invalid ISO timestamp {ts!r}")
    y = int(ts[0:4])
    m = int(ts[5:7])
    d = int(ts[8:10])
    hh = int(ts[11:13])
    mm = int(ts[14:16])
    ss = int(ts[17:19])
    us = int(ts[20:-1].ljust(6, "0")[:6]) if len(ts) > 20 and ts[19] == "." else 0
    if not (
        1 <= m <= 12
        and 1 <= d <= 31
        and 0 <= hh < 24
        and 0 <= mm < 60
        and 0 <= ss <= 60
    ):
        raise ValueError(f"out-of-range ISO timestamp {ts!r}")
    y_adj = y - (1 if m <= 2 else 0)
    era = (y_adj if y_adj >= 0 else y_adj - 399) // 400
    yoe = y_adj - era * 400
    doy = (153 * (m + (9 if m <= 2 else -3)) + 2) // 5 + d - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    days = era * 146097 + doe - 719468
    return days * 86400 + hh * 3600 + mm * 60 + ss + us * 1e-6


def _age_str(ts: str, now_s: float | None = None) -> str:
    try:
        cur = time.time() if now_s is None else now_s
        secs = max(0, int(cur - _parse_iso_epoch(ts)))
    except ValueError:
        return "?"
    if secs < 60:
        return f"{secs}s"
    if secs < 3600:
        return f"{secs // 60}m"
    if secs < 86400:
        return f"{secs // 3600}h"
    return f"{secs // 86400}d"


def _check_pos_limit(limit: int) -> int:
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        raise ValueError(f"limit must be an integer >= 1 (got {limit!r})")
    return limit


def _check_finite_nonneg(val: float, name: str, *, allow_zero: bool = True) -> float:
    f = float(val)
    if f != f or f == float("inf") or f == float("-inf"):
        raise ValueError(f"{name} must be finite (got {val!r})")
    if allow_zero and f < 0.0:
        raise ValueError(f"{name} must be >= 0 (got {val!r})")
    if not allow_zero and f <= 0.0:
        raise ValueError(f"{name} must be > 0 (got {val!r})")
    return f


def _token_hex(nbytes: int = 4) -> str:
    return os.urandom(nbytes).hex()


def _fnv1a_64_hex(data: bytes) -> str:
    h = 0xCBF29CE484222325
    for b in data:
        h ^= b
        h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return f"{h:016x}"


def _read_db_change_sig(db_path: str) -> tuple[int, int, int, int] | None:
    """Read ``(st_ino, st_mtime_ns, file_change_counter, st_size)`` in ~2 µs without sqlite3.

    Returns ``None`` if a journal/WAL file is active or header bytes 18-19 indicate WAL mode,
    forcing callers to fall through to full SQLite connection handling.
    """
    if os.path.exists(db_path + "-journal") or os.path.exists(db_path + "-wal"):
        return None
    try:
        fd = os.open(db_path, os.O_RDONLY)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if st.st_size < 100:
            return None
        raw = os.pread(fd, 28, 0)
        if len(raw) < 28 or raw[:16] != _SQLITE_MAGIC:
            return None
        # Header bytes 18 (write version) and 19 (read version): 2 == WAL mode, where offset 24 is not updated.
        if raw[18] == 2 or raw[19] == 2:
            return None
        counter = int.from_bytes(raw[24:28], "big")
        return (st.st_ino, st.st_mtime_ns, counter, st.st_size)
    except OSError:
        return None
    finally:
        os.close(fd)


def _stamp_file_path(bus_dir: str, session_ref: str) -> str:
    safe = "".join(
        ch if ch in _NAME_CHARS else "_" for ch in session_ref.strip().lower()
    )
    return os.path.join(bus_dir, f".seen-{safe}")


def _read_seen_stamp(
    bus_dir: str, session_ref: str
) -> tuple[int, int, int, int] | None:
    path = _stamp_file_path(bus_dir, session_ref)
    try:
        with open(path, encoding="ascii") as fh:
            parts = fh.read().strip().split(":")
        if len(parts) == 4:
            return (int(parts[0]), int(parts[1]), int(parts[2]), int(parts[3]))
    except (OSError, ValueError):
        pass
    return None


def _write_seen_stamp(
    bus_dir: str, session_ref: str, sig: tuple[int, int, int, int]
) -> None:
    path = _stamp_file_path(bus_dir, session_ref)
    tmp = f"{path}.{os.getpid()}.{_token_hex(3)}"
    try:
        with open(tmp, "w", encoding="ascii") as fh:
            fh.write(f"{sig[0]}:{sig[1]}:{sig[2]}:{sig[3]}")
        os.replace(tmp, path)
    except OSError:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def _find_git_dirs(start_dir: str | None = None) -> tuple[str | None, str | None]:
    """Return ``(git_dir, common_git_dir)`` without spawning a git subprocess."""
    cur = os.path.abspath(start_dir or os.getcwd())
    while True:
        dot_git = os.path.join(cur, ".git")
        if os.path.isdir(dot_git):
            return dot_git, dot_git
        if os.path.isfile(dot_git):
            try:
                with open(dot_git, encoding="utf-8") as fh:
                    first = fh.readline().strip()
            except OSError:
                return None, None
            if first.startswith("gitdir:"):
                raw = first[7:].strip()
                git_dir = (
                    os.path.normpath(os.path.join(cur, raw))
                    if not os.path.isabs(raw)
                    else os.path.normpath(raw)
                )
                common_dir = git_dir
                commondir_file = os.path.join(git_dir, "commondir")
                if os.path.isfile(commondir_file):
                    try:
                        with open(commondir_file, encoding="utf-8") as fh:
                            cd = fh.readline().strip()
                        if cd:
                            common_dir = (
                                os.path.normpath(os.path.join(git_dir, cd))
                                if not os.path.isabs(cd)
                                else os.path.normpath(cd)
                            )
                    except OSError:
                        pass
                return git_dir, common_dir
        parent = os.path.dirname(cur)
        if parent == cur:
            return None, None
        cur = parent


def resolve_bus_dir(override: str | None = None) -> str:
    """Resolve the shared ledger directory across main checkout and worktrees."""
    if override:
        return os.path.abspath(os.path.expanduser(override))
    env_dir = os.environ.get("AGENT_BUS_DIR")
    if env_dir:
        return os.path.abspath(os.path.expanduser(env_dir))
    _, common_git = _find_git_dirs()
    if common_git:
        return os.path.join(os.path.dirname(common_git), ".agent-bus")
    return os.path.join(os.getcwd(), ".agent-bus")


def _linked_worktree(bus_dir: str) -> tuple[str, str] | None:
    """Return ``(root, branch)`` when the cwd is a linked worktree of this bus's repo."""
    git_dir, common = _find_git_dirs()
    if not git_dir or not common or git_dir == common:
        return None
    if os.path.join(os.path.dirname(common), ".agent-bus") != bus_dir:
        return None
    root = _worktree_root(git_dir)
    return (root, _branch_of(git_dir)) if root else None


def _worktree_root(git_dir: str) -> str:
    try:
        with open(os.path.join(git_dir, "gitdir"), encoding="utf-8") as fh:
            return os.path.dirname(fh.readline().strip())
    except OSError:
        return ""


def _git_worktrees(bus_dir: str) -> list[dict]:
    """Return path, branch and existence of the repo's checkouts, main one first."""
    common = os.path.join(os.path.dirname(bus_dir), ".git")
    if not os.path.isdir(common):
        return []
    found = [(os.path.dirname(common), _branch_of(common))]
    admin = os.path.join(common, "worktrees")
    for entry in sorted(os.listdir(admin)) if os.path.isdir(admin) else ():
        git_dir = os.path.join(admin, entry)
        root = _worktree_root(git_dir)
        if root:
            found.append((root, _branch_of(git_dir)))
    return [
        {"path": root, "branch": branch, "exists": os.path.isdir(root)}
        for root, branch in found
    ]


def _worktree_of(roots, cwd: str) -> str:
    """Return the innermost root that contains ``cwd``, or an empty string."""
    homes = [r for r in roots if cwd == r or cwd.startswith(r + os.sep)]
    return max(homes, key=len, default="")


def _git_branch() -> str:
    git_dir, _ = _find_git_dirs()
    return _branch_of(git_dir) if git_dir else ""


def _branch_of(git_dir: str) -> str:
    head_path = os.path.join(git_dir, "HEAD")
    try:
        with open(head_path, encoding="utf-8") as fh:
            line = fh.readline().strip()
    except OSError:
        return ""
    if line.startswith("ref: refs/heads/"):
        return line[16:]
    if line.startswith("ref: "):
        return line[5:]
    return "HEAD" if line else ""


def _validate_name(name: str, *, label: str = "session name") -> str:
    cleaned = name.strip().lower()
    if (
        not cleaned
        or len(cleaned) > 48
        or cleaned == "all"
        or cleaned[0] not in _ASCII_LOWER_ALNUM
        or not all(ch in _NAME_CHARS for ch in cleaned)
    ):
        raise ValueError(
            f"invalid {label} {name!r}: use 1-48 chars [a-z0-9_-] starting with [a-z0-9], not 'all'"
        )
    return cleaned


def _validate_topic(raw: str) -> str:
    cleaned = raw.strip().lower()
    if cleaned.startswith("#"):
        cleaned = cleaned[1:]
    elif cleaned.startswith("topic:"):
        cleaned = cleaned[6:]
    if (
        not cleaned
        or len(cleaned) > 48
        or cleaned[0] not in _ASCII_LOWER_ALNUM
        or not all(ch in _TOPIC_CHARS for ch in cleaned)
    ):
        raise ValueError(
            f"invalid topic {raw!r}: use 1-48 chars [a-z0-9._/-] starting with [a-z0-9]"
        )
    return cleaned


def _validate_audience(raw: str, *, allow_subscribers: bool) -> str:
    """Return ``everyone``, ``subscribers`` or a sorted comma list of roles."""
    parts = sorted({p.strip().lower() for p in raw.split(",") if p.strip()})
    if not parts:
        raise ValueError("pass 'everyone' or one or more roles")
    if len(parts) > 1 and ("everyone" in parts or "subscribers" in parts):
        raise ValueError("'everyone' and 'subscribers' cannot be combined with roles")
    if parts == ["subscribers"] and not allow_subscribers:
        raise ValueError("'subscribers' only applies to --deliver")
    return ",".join(parts)


def _in_audience(audience: str, role: str) -> bool:
    return audience == "everyone" or role.strip().lower() in audience.split(",")


def _parse_topic_target(to_ref: str) -> str | None:
    cleaned = to_ref.strip()
    if cleaned.startswith("#") or cleaned.lower().startswith("topic:"):
        return _validate_topic(cleaned)
    return None


# ---------------------------------------------------------------------------
# Exact path, directory & glob lease intersection (zero regex compilation)
# ---------------------------------------------------------------------------


def _has_glob(val: str) -> bool:
    # Only '*' and '?' are wildcards; '[' and ']' are literal (e.g. Next.js app/[id]/page.tsx).
    return "*" in val or "?" in val


def _norm_rel_posix(raw: str) -> str:
    parts: list[str] = []
    for seg in raw.split("/"):
        if not seg or seg == ".":
            continue
        if seg == "..":
            if parts and parts[-1] != "..":
                parts.pop()
            else:
                parts.append("..")
        else:
            parts.append(seg)
    return "/".join(parts) or "."


def _norm_file_val(raw: str) -> str:
    val = raw.strip().replace("\\", "/")
    while val.startswith("./"):
        val = val[2:]
    val = val.rstrip("/")
    if not val:
        return "."
    return _norm_rel_posix(val)


def _split_resource_ex(res: str) -> tuple[str, str, bool]:
    """Return ``(scheme, normalized_value, explicit_trailing_slash)``."""
    cleaned = res.strip()
    raw_rest = cleaned
    scheme_out = "file"
    if ":" in cleaned:
        scheme, _, rest = cleaned.partition(":")
        sl = scheme.lower()
        if sl and "a" <= sl[0] <= "z" and all(ch in _SCHEME_CHARS for ch in sl):
            if sl == "file":
                raw_rest = rest.strip()
            else:
                return sl, rest.strip(), False
    had_slash = bool(raw_rest) and raw_rest[-1] in ("/", "\\")
    return scheme_out, _norm_file_val(raw_rest), had_slash


def _split_resource(res: str) -> tuple[str, str]:
    scheme, val, _ = _split_resource_ex(res)
    return scheme, val


def _validate_claim_target(res: str) -> str:
    cleaned = res.strip()
    if not cleaned:
        raise ValueError("resource cannot be empty")
    scheme, val, _ = _split_resource_ex(cleaned)
    if scheme == "file" and val == ".":
        raise ValueError(
            f"refusing root-wide file claim {res!r}; claim a specific path, directory, or glob (e.g. '**')"
        )
    if not val:
        raise ValueError(f"invalid empty resource target in {res!r}")
    if scheme == "request":
        # One spelling per message, so that answering it finds the claim.
        number = val.removeprefix("#")
        if not (number.isascii() and number.isdigit()):
            raise ValueError(f"{res!r} must name a message, for example request:12")
        return f"request:{int(number)}"
    return cleaned


def _is_dir_target(val: str, had_trailing_slash: bool) -> bool:
    if had_trailing_slash:
        return True
    if _has_glob(val):
        return False
    base = val.rsplit("/", 1)[-1]
    return "." not in base


def _tokenize_glob(pat: str) -> tuple[str, ...]:
    """Tokenize pattern into ``'**/``, ``'**'``, ``'*'``, ``'?'``, or single chars, collapsing runs."""
    toks: list[str] = []
    i = 0
    n = len(pat)
    while i < n:
        ch = pat[i]
        if ch == "*":
            j = i
            while j < n and pat[j] == "*":
                j += 1
            count = j - i
            if count >= 2:
                if j < n and pat[j] == "/":
                    if not toks or toks[-1] != "**/":
                        toks.append("**/")
                    i = j + 1
                    continue
                if not toks or toks[-1] != "**":
                    toks.append("**")
                i = j
                continue
            if not toks or toks[-1] not in ("*", "**"):
                toks.append("*")
            i = j
            continue
        toks.append(ch)
        i += 1
    return tuple(toks)


def _globs_intersect(p1: str, p2: str) -> bool:
    """Decide exact intersection of two glob patterns (``*``, ``**``, ``**/``, ``?``) via 2D DP."""
    t1 = _tokenize_glob(p1)
    t2 = _tokenize_glob(p2)
    memo: dict[tuple[tuple[str, ...], tuple[str, ...]], bool] = {}

    def dp(a: tuple[str, ...], b: tuple[str, ...]) -> bool:
        key = (a, b)
        if key in memo:
            return memo[key]
        memo[key] = False
        res = _step(a, b)
        memo[key] = res
        return res

    def _step(a: tuple[str, ...], b: tuple[str, ...]) -> bool:
        if not a and not b:
            return True
        if a and a[0] == "**/":
            return dp(a[1:], b) or dp(("**", "/") + a[1:], b)
        if b and b[0] == "**/":
            return dp(a, b[1:]) or dp(a, ("**", "/") + b[1:])
        if a and a[0] == "**":
            if dp(a[1:], b):
                return True
            if not b:
                return False
            if b[0] in ("*", "**"):
                return dp(a, b[1:]) or dp(a[1:], b)
            return dp(a, b[1:])
        if b and b[0] == "**":
            return _step(b, a)
        if a and a[0] == "*":
            if dp(a[1:], b):
                return True
            if not b or b[0] == "/":
                return False
            return dp(a, b[1:])
        if b and b[0] == "*":
            return _step(b, a)
        if not a or not b:
            return False
        ta, tb = a[0], b[0]
        if ta == "/" or tb == "/":
            return ta == "/" and tb == "/" and dp(a[1:], b[1:])
        if ta == "?" or tb == "?" or ta == tb:
            return dp(a[1:], b[1:])
        return False

    return dp(t1, t2)


def resources_overlap(res_a: str, res_b: str) -> bool:
    """Return True if two resource claims conflict (exact, directory prefix, or glob intersection)."""
    kind_a, val_a, slash_a = _split_resource_ex(res_a)
    kind_b, val_b, slash_b = _split_resource_ex(res_b)
    if kind_a != kind_b:
        return False
    if val_a == val_b:
        return True
    glob_a = _has_glob(val_a)
    glob_b = _has_glob(val_b)
    if kind_a != "file":
        if glob_a or glob_b:
            return _globs_intersect(val_a, val_b)
        return False
    if not glob_a and not glob_b:
        if val_a == "." or val_b == ".":
            return True
        return val_a.startswith(val_b + "/") or val_b.startswith(val_a + "/")
    # At least one side is a glob: expand directory targets (e.g. 'frontend/components/') to 'dir/**'.
    pats_a = (
        (val_a, f"{val_a}/**")
        if (not glob_a and _is_dir_target(val_a, slash_a))
        else (val_a,)
    )
    pats_b = (
        (val_b, f"{val_b}/**")
        if (not glob_b and _is_dir_target(val_b, slash_b))
        else (val_b,)
    )
    for pa in pats_a:
        for pb in pats_b:
            if _globs_intersect(pa, pb):
                return True
    return False


def _dump_json(obj: object) -> str:
    import json

    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


# ---------------------------------------------------------------------------
# Sub-millisecond event-driven wake-up multiplexer (AF_UNIX + kqueue/inotify)
# ---------------------------------------------------------------------------


def _wait_dir_for_db(db_path: str) -> str:
    real = os.path.realpath(db_path).encode("utf-8", "surrogateescape")
    uid = os.getuid() if hasattr(os, "getuid") else 0
    base_tmp = "/tmp" if os.path.isdir("/tmp") else os.path.dirname(db_path)
    return os.path.join(base_tmp, f"ab-{uid}-{_fnv1a_64_hex(real)}")


def _is_safe_wait_dir(wait_dir: str) -> bool:
    import stat

    try:
        st = os.lstat(wait_dir)
    except OSError:
        return False
    if not stat.S_ISDIR(st.st_mode):
        return False
    if hasattr(os, "getuid") and st.st_uid != os.getuid():
        return False
    return True


def _ensure_safe_wait_dir(wait_dir: str) -> bool:
    os.makedirs(wait_dir, mode=0o700, exist_ok=True)
    return _is_safe_wait_dir(wait_dir)


def _notify_waiters(wait_dir: str) -> None:
    """Wake local waiting processes in ~60 microseconds via 1-byte AF_UNIX datagrams."""
    if not _is_safe_wait_dir(wait_dir):
        return
    try:
        entries = [e.path for e in os.scandir(wait_dir) if e.name.endswith(".sock")]
    except OSError:
        return
    if not entries:
        return
    import socket

    if not hasattr(socket, "AF_UNIX"):
        return
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    sock.setblocking(False)
    try:
        for target in entries:
            try:
                sock.sendto(b"\x01", target)
            except (ConnectionRefusedError, FileNotFoundError):
                try:
                    os.unlink(target)
                except OSError:
                    pass
            except OSError:
                pass
    finally:
        sock.close()


def _get_linux_libc():
    global _LIBC_INOTIFY, _LIBC_CHECKED
    if _LIBC_CHECKED:
        return _LIBC_INOTIFY
    _LIBC_CHECKED = True
    if not sys.platform.startswith("linux"):
        return None
    import ctypes

    for lib_name in (None, "libc.so.6"):
        try:
            libc = ctypes.CDLL(lib_name, use_errno=True)
            if hasattr(libc, "inotify_init1") and hasattr(libc, "inotify_add_watch"):
                _LIBC_INOTIFY = libc
                break
        except OSError:
            continue
    return _LIBC_INOTIFY


class _WaitMultiplexer:
    """Multiplex AF_UNIX wake datagrams with OS kernel filesystem notifications."""

    def __init__(self, bus_dir: str, db_path: str, wait_dir: str) -> None:
        import select
        import socket

        self._select = select
        self._bus_dir = bus_dir
        self._db_path = db_path
        self._wait_dir = wait_dir
        self._sock = None
        self._sock_path: str | None = None
        self._kq = None
        self._dir_fd: int | None = None
        self._db_fd: int | None = None
        self._inotify_fd: int | None = None
        self._poller = None

        if hasattr(socket, "AF_UNIX"):
            sock_name = f"w-{os.getpid()}-{_token_hex(4)}.sock"
            sock_path = os.path.join(wait_dir, sock_name)
            s = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
            s.setblocking(False)
            try:
                for _ in range(2):
                    if not _ensure_safe_wait_dir(wait_dir):
                        break
                    try:
                        s.bind(sock_path)
                        self._sock = s
                        self._sock_path = sock_path
                        break
                    except FileNotFoundError:
                        continue
                if self._sock is None:
                    s.close()
            except OSError:
                s.close()

        if hasattr(select, "kqueue"):
            kq = None
            try:
                kq = select.kqueue()
                evs = []
                if self._sock is not None:
                    evs.append(
                        select.kevent(
                            self._sock.fileno(),
                            filter=select.KQ_FILTER_READ,
                            flags=select.KQ_EV_ADD | select.KQ_EV_CLEAR,
                        )
                    )
                if os.path.isdir(bus_dir):
                    self._dir_fd = os.open(bus_dir, os.O_RDONLY)
                    evs.append(
                        select.kevent(
                            self._dir_fd,
                            filter=select.KQ_FILTER_VNODE,
                            flags=select.KQ_EV_ADD | select.KQ_EV_CLEAR,
                            fflags=(
                                select.KQ_NOTE_WRITE
                                | select.KQ_NOTE_EXTEND
                                | select.KQ_NOTE_ATTRIB
                                | select.KQ_NOTE_RENAME
                                | select.KQ_NOTE_DELETE
                            ),
                        )
                    )
                if os.path.isfile(db_path):
                    self._db_fd = os.open(db_path, os.O_RDONLY)
                    evs.append(
                        select.kevent(
                            self._db_fd,
                            filter=select.KQ_FILTER_VNODE,
                            flags=select.KQ_EV_ADD | select.KQ_EV_CLEAR,
                            fflags=(
                                select.KQ_NOTE_WRITE
                                | select.KQ_NOTE_EXTEND
                                | select.KQ_NOTE_ATTRIB
                                | select.KQ_NOTE_RENAME
                                | select.KQ_NOTE_DELETE
                            ),
                        )
                    )
                if evs:
                    kq.control(evs, 0, 0)
                self._kq = kq
            except OSError:
                if kq is not None:
                    try:
                        kq.close()
                    except OSError:
                        pass
        else:
            libc = _get_linux_libc()
            if libc is not None and hasattr(select, "poll"):
                try:
                    ifd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
                    if ifd >= 0:
                        self._inotify_fd = ifd
                        if os.path.isdir(bus_dir):
                            # IN_MODIFY|IN_ATTRIB|IN_CLOSE_WRITE|IN_MOVED_TO|IN_CREATE|IN_DELETE
                            libc.inotify_add_watch(
                                ifd,
                                os.fsencode(bus_dir),
                                0x0002 | 0x0004 | 0x0008 | 0x0080 | 0x0100 | 0x0200,
                            )
                except OSError:
                    pass
            if hasattr(select, "poll"):
                poller = select.poll()
                if self._sock is not None:
                    poller.register(self._sock.fileno(), select.POLLIN)
                if self._inotify_fd is not None:
                    poller.register(self._inotify_fd, select.POLLIN)
                self._poller = poller

    def wait(self, max_wait: float) -> None:
        # kqueue wakes on both AF_UNIX and VirtioFS writes; Linux caps at 25ms for host->guest VirtioFS mounts.
        cap = 0.5 if self._kq is not None else 0.025
        slice_s = min(max_wait, cap)
        if slice_s <= 0:
            return
        if self._kq is not None:
            try:
                self._kq.control(None, 8, slice_s)
            except OSError:
                time.sleep(slice_s)
        elif self._poller is not None:
            try:
                self._poller.poll(max(1, int(slice_s * 1000)))
            except OSError:
                time.sleep(slice_s)
        elif self._sock is not None:
            try:
                self._select.select([self._sock], [], [], slice_s)
            except OSError:
                time.sleep(slice_s)
        else:
            time.sleep(slice_s)

        if self._sock is not None:
            while True:
                try:
                    self._sock.recv(64)
                except OSError:
                    break
        if self._inotify_fd is not None:
            while True:
                try:
                    if not os.read(self._inotify_fd, 4096):
                        break
                except OSError:
                    break

    def close(self) -> None:
        for fd in (self._db_fd, self._dir_fd, self._inotify_fd):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
        self._db_fd = self._dir_fd = self._inotify_fd = None
        if self._kq is not None:
            try:
                self._kq.close()
            except OSError:
                pass
            self._kq = None
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
        if self._sock_path is not None:
            try:
                os.unlink(self._sock_path)
            except OSError:
                pass
            try:
                os.rmdir(self._wait_dir)
            except OSError:
                pass
            self._sock_path = None

    def __enter__(self) -> _WaitMultiplexer:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()


# ---------------------------------------------------------------------------
# Skill & hook installers
# ---------------------------------------------------------------------------


def _load_skill_text() -> str:
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = (
        os.path.join(here, "SKILL.md"),
        os.path.normpath(
            os.path.join(here, "..", "..", "skills", "agent-bus", "SKILL.md")
        ),
    )
    for path in candidates:
        if os.path.isfile(path):
            with open(path, encoding="utf-8") as fh:
                return fh.read()
    return _EMBEDDED_SKILL_MD


def _ensure_rel_symlink(target_dir: str, link_parent: str, link_name: str) -> str:
    os.makedirs(link_parent, exist_ok=True)
    link_path = os.path.join(link_parent, link_name)
    rel_target = os.path.relpath(target_dir, link_parent)
    if os.path.islink(link_path):
        if os.readlink(link_path) != rel_target:
            os.unlink(link_path)
            os.symlink(rel_target, link_path)
    elif not os.path.exists(link_path):
        os.symlink(rel_target, link_path)
    return link_path


def install_skill(
    *,
    repo_dir: str | None = None,
    global_install: bool = False,
    link_claude: bool = True,
    update_gitignore: bool = True,
) -> dict:
    """Install the agent-bus SKILL.md into a repository or globally (~/.agents/skills)."""
    if global_install:
        root = os.path.expanduser("~")
    elif repo_dir:
        root = os.path.abspath(os.path.expanduser(repo_dir))
    else:
        _, common_git = _find_git_dirs()
        root = os.path.dirname(common_git) if common_git else os.getcwd()

    skill_text = _load_skill_text()
    skill_dir = os.path.join(root, ".agents", "skills", "agent-bus")
    os.makedirs(skill_dir, exist_ok=True)
    skill_path = os.path.join(skill_dir, "SKILL.md")
    with open(skill_path, "w", encoding="utf-8") as fh:
        fh.write(skill_text)

    claude_link: str | None = None
    if link_claude:
        claude_skills = os.path.join(root, ".claude", "skills")
        claude_link = _ensure_rel_symlink(skill_dir, claude_skills, "agent-bus")

    codex_link: str | None = None
    codex_root = os.path.join(root, ".codex")
    if global_install and os.path.isdir(codex_root):
        codex_link = _ensure_rel_symlink(
            skill_dir, os.path.join(codex_root, "skills"), "agent-bus"
        )

    gitignore_updated = False
    if update_gitignore and not global_install:
        gi_path = os.path.join(root, ".gitignore")
        existing = ""
        if os.path.isfile(gi_path):
            with open(gi_path, encoding="utf-8") as fh:
                existing = fh.read()
        lines = {line.strip() for line in existing.splitlines()}
        if "/.agent-bus/" not in lines and ".agent-bus/" not in lines:
            prefix = "" if (not existing or existing.endswith("\n")) else "\n"
            with open(gi_path, "a", encoding="utf-8") as fh:
                fh.write(
                    f"{prefix}\n# Cross-agent coordination ledger (agent-bus)\n/.agent-bus/\n"
                )
            gitignore_updated = True

    return {
        "root": root,
        "repo_dir": root,
        "global": global_install,
        "skill_path": skill_path,
        "claude_link": claude_link,
        "codex_link": codex_link,
        "gitignore_updated": gitignore_updated,
    }


def install_hooks(
    *,
    repo_dir: str | None = None,
    global_install: bool = False,
    git_pre_commit: bool = False,
    as_session: str | None = None,
) -> dict:
    """Install passive wake-up hooks (.claude/settings.json) and optional git pre-commit guard."""
    import json

    if global_install:
        root = os.path.expanduser("~")
        git_dir = common_git = None
    elif repo_dir:
        root = os.path.abspath(os.path.expanduser(repo_dir))
        git_dir, common_git = _find_git_dirs(root)
    else:
        git_dir, common_git = _find_git_dirs()
        root = os.path.dirname(common_git) if common_git else os.getcwd()

    clean_as = _validate_name(as_session) if as_session and as_session.strip() else None

    claude_dir = os.path.join(root, ".claude")
    os.makedirs(claude_dir, exist_ok=True)
    settings_path = os.path.join(claude_dir, "settings.json")
    settings: dict = {}
    if os.path.isfile(settings_path):
        with open(settings_path, encoding="utf-8") as fh:
            raw = fh.read().strip()
            if raw:
                loaded = json.loads(raw)
                if isinstance(loaded, dict):
                    settings = loaded

    if not isinstance(settings.get("hooks"), dict):
        settings["hooks"] = {}
    hooks = settings["hooks"]
    as_flag = f" --as {clean_as}" if clean_as else ""
    hook_cmd = f"agent-bus check{as_flag} --mark-read --if-registered"
    claude_added = False
    for event in ("UserPromptSubmit",):
        if not isinstance(hooks.get(event), list):
            hooks[event] = []
        entries = hooks[event]
        already = False
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            h_list = entry.get("hooks")
            if not isinstance(h_list, list):
                continue
            for h in h_list:
                if (
                    isinstance(h, dict)
                    and str(h.get("command", "")).strip() == hook_cmd
                ):
                    already = True
                    break
                if (
                    isinstance(h, dict)
                    and "agent-bus check" in str(h.get("command", ""))
                    and clean_as
                ):
                    h["command"] = hook_cmd
                    already = True
                    claude_added = True
                    break
                if (
                    isinstance(h, dict)
                    and "agent-bus check" in str(h.get("command", ""))
                    and not clean_as
                ):
                    already = True
                    break
        if not already:
            entries.append(
                {
                    "hooks": [
                        {
                            "type": "command",
                            "command": hook_cmd,
                        }
                    ]
                }
            )
            claude_added = True

    if claude_added or not os.path.isfile(settings_path):
        with open(settings_path, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(settings, ensure_ascii=False, indent=2) + "\n")

    git_hook_path: str | None = None
    git_hook_added = False
    if git_pre_commit and not global_install:
        # Git executes hooks from $GIT_COMMON_DIR/hooks across all worktrees.
        target_git_dir = common_git or git_dir or os.path.join(root, ".git")
        if not os.path.isdir(target_git_dir):
            raise ValueError(f"no .git directory found at {target_git_dir}")
        hooks_dir = os.path.join(target_git_dir, "hooks")
        os.makedirs(hooks_dir, exist_ok=True)
        git_hook_path = os.path.join(hooks_dir, "pre-commit")
        guard_line = "agent-bus check-claims --staged"
        existing_hook = ""
        if os.path.isfile(git_hook_path):
            with open(git_hook_path, encoding="utf-8") as fh:
                existing_hook = fh.read()
        if "agent-bus check-claims" not in existing_hook:
            if not existing_hook:
                content = f"#!/bin/sh\nset -e\n{guard_line}\n"
            else:
                sep = "" if existing_hook.endswith("\n") else "\n"
                content = f"{existing_hook}{sep}{guard_line}\n"
            with open(git_hook_path, "w", encoding="utf-8") as fh:
                fh.write(content)
            os.chmod(git_hook_path, 0o755)
            git_hook_added = True

    return {
        "root": root,
        "global": global_install,
        "claude_settings": settings_path,
        "claude_hook_added": claude_added,
        "git_hook_path": git_hook_path,
        "git_hook_added": git_hook_added,
    }


PLUGIN_CLIENTS = ("antigravity", "claude-code", "codex", "cursor")
_LOGO_CLIENTS = frozenset({"antigravity", "codex"})


def _locate_plugin_assets_root() -> tuple[str, str, str]:
    """Return ``(plugins_base_dir, hook_core_path, logo_path)``.

    Works both from an installed wheel (``agent_bus/plugin_assets/``) and from
    a source checkout (``plugins/`` + ``scripts/_hook_core.py``).
    """
    pkg_dir = os.path.dirname(os.path.abspath(__file__))
    packaged = os.path.join(pkg_dir, "plugin_assets")
    if os.path.isdir(packaged):
        core_path = os.path.join(packaged, "_hook_core.py")
        logo_path = os.path.join(packaged, "logo.png")
        if os.path.isfile(core_path):
            return packaged, core_path, logo_path

    repo_root = os.path.normpath(os.path.join(pkg_dir, "..", ".."))
    repo_plugins = os.path.join(repo_root, "plugins")
    repo_core = os.path.join(repo_root, "scripts", "_hook_core.py")
    repo_logo = os.path.join(repo_plugins, "antigravity", "assets", "logo.png")
    if os.path.isdir(repo_plugins) and os.path.isfile(repo_core):
        return repo_plugins, repo_core, repo_logo

    raise FileNotFoundError(
        "plugin assets are not bundled in standalone cli.py; "
        "run 'uvx sqlite-agent-bus install-plugin ...' instead"
    )


def _detect_installed_plugin_clients(home_dir: str) -> list[str]:
    import shutil

    found: list[str] = []
    if os.path.isdir(os.path.join(home_dir, ".gemini", "antigravity")) or os.path.isdir(
        os.path.join(home_dir, ".gemini", "config", "plugins")
    ):
        found.append("antigravity")
    if os.path.isdir(os.path.join(home_dir, ".claude")) or shutil.which("claude"):
        found.append("claude-code")
    if os.path.isdir(os.path.join(home_dir, ".codex")) or os.path.isdir(
        os.path.join(home_dir, ".agents")
    ):
        found.append("codex")
    if os.path.isdir(os.path.join(home_dir, ".cursor")):
        found.append("cursor")
    return found


def _default_plugin_dest(client: str, home_dir: str) -> str:
    if client == "antigravity":
        return os.path.join(home_dir, ".gemini", "config", "plugins", "agent-bus")
    if client == "claude-code":
        return os.path.join(home_dir, ".claude", "plugins", "local", "agent-bus")
    if client == "codex":
        return os.path.join(home_dir, ".agents", "plugins", "agent-bus")
    if client == "cursor":
        return os.path.join(home_dir, ".cursor", "plugins", "local", "agent-bus")
    raise ValueError(f"unknown plugin client {client!r}")


def _update_codex_marketplace(plugins_parent: str, plugin_dir: str) -> str:
    """Idempotently register agent-bus in a Codex marketplace.json."""
    import json

    mkt_path = os.path.join(plugins_parent, "marketplace.json")
    data: dict = {}
    if os.path.isfile(mkt_path):
        with open(mkt_path, encoding="utf-8") as fh:
            raw = fh.read().strip()
            if raw:
                loaded = json.loads(raw)
                if isinstance(loaded, dict):
                    data = loaded

    if not data.get("name"):
        data["name"] = "local-plugins"
    if not isinstance(data.get("interface"), dict):
        data["interface"] = {"displayName": "Local Plugins"}
    if not isinstance(data.get("plugins"), list):
        data["plugins"] = []

    rel_path = os.path.relpath(plugin_dir, plugins_parent).replace(os.sep, "/")
    if not rel_path.startswith("./") and not rel_path.startswith("../"):
        rel_path = f"./{rel_path}"

    entry = {
        "name": "agent-bus",
        "source": {"source": "local", "path": rel_path},
        "policy": {"installation": "AVAILABLE", "authentication": "ON_INSTALL"},
        "category": "Developer Tools",
    }

    plugins_list: list = data["plugins"]
    replaced = False
    for idx, existing in enumerate(plugins_list):
        if isinstance(existing, dict) and existing.get("name") == "agent-bus":
            plugins_list[idx] = entry
            replaced = True
            break
    if not replaced:
        plugins_list.append(entry)

    os.makedirs(plugins_parent, exist_ok=True)
    with open(mkt_path, "w", encoding="utf-8") as fh:
        fh.write(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    return mkt_path


def _copy_if_different(src_f: str, dst_f: str) -> None:
    import shutil

    if os.path.exists(dst_f) and os.path.realpath(src_f) == os.path.realpath(dst_f):
        return
    shutil.copyfile(src_f, dst_f)


def _copy_plugin_bundle(
    client: str,
    src_dir: str,
    dest_dir: str,
    *,
    cli_path: str,
    core_path: str,
    logo_path: str,
) -> list[str]:
    written: list[str] = []
    os.makedirs(dest_dir, exist_ok=True)

    for root, dirs, files in os.walk(src_dir):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
        rel_root = os.path.relpath(root, src_dir)
        out_root = dest_dir if rel_root == "." else os.path.join(dest_dir, rel_root)
        os.makedirs(out_root, exist_ok=True)
        for fname in files:
            if fname.endswith((".pyc", ".pyo")):
                continue
            src_f = os.path.join(root, fname)
            dst_f = os.path.join(out_root, fname)
            _copy_if_different(src_f, dst_f)
            written.append(dst_f)

    scripts_dir = os.path.join(dest_dir, "scripts")
    os.makedirs(scripts_dir, exist_ok=True)

    cli_dst = os.path.join(scripts_dir, "agent-bus")
    _copy_if_different(cli_path, cli_dst)
    os.chmod(cli_dst, 0o755)
    written.append(cli_dst)

    core_dst = os.path.join(scripts_dir, "_hook_core.py")
    _copy_if_different(core_path, core_dst)
    written.append(core_dst)

    hook_dst = os.path.join(scripts_dir, "hook.py")
    if os.path.isfile(hook_dst):
        os.chmod(hook_dst, 0o755)

    if client in _LOGO_CLIENTS and os.path.isfile(logo_path):
        assets_dir = os.path.join(dest_dir, "assets")
        os.makedirs(assets_dir, exist_ok=True)
        logo_dst = os.path.join(assets_dir, "logo.png")
        _copy_if_different(logo_path, logo_dst)
        written.append(logo_dst)

    return written


def install_plugin(
    *,
    clients: list[str] | None = None,
    install_all: bool = False,
    target_dir: str | None = None,
    home_dir: str | None = None,
) -> dict:
    """Install native agent-bus plugin bundles for Antigravity, Claude Code, Codex, and/or Cursor."""
    home = os.path.abspath(os.path.expanduser(home_dir or "~"))
    assets_root, core_path, logo_path = _locate_plugin_assets_root()
    cli_path = os.path.abspath(__file__)

    selected: list[str] = []
    if install_all:
        selected = list(PLUGIN_CLIENTS)
    elif clients:
        for raw in clients:
            c = raw.strip().lower()
            if c == "claude":
                c = "claude-code"
            if c not in PLUGIN_CLIENTS:
                raise ValueError(
                    f"unknown plugin client {raw!r}; choose from: {', '.join(PLUGIN_CLIENTS)}"
                )
            if c not in selected:
                selected.append(c)
    else:
        selected = _detect_installed_plugin_clients(home)
        if not selected:
            raise ValueError(
                "no supported coding-agent directories detected; pass one or more of "
                "--antigravity, --claude-code, --codex, --cursor, or --all"
            )

    if target_dir and len(selected) != 1:
        raise ValueError(
            "--target-dir can only be used when installing a single client"
        )

    installed: list[dict] = []
    for client in selected:
        src_dir = os.path.join(assets_root, client)
        if not os.path.isdir(src_dir):
            raise FileNotFoundError(f"missing bundled plugin assets for {client!r}")
        dest = (
            os.path.abspath(os.path.expanduser(target_dir))
            if target_dir
            else _default_plugin_dest(client, home)
        )
        _copy_plugin_bundle(
            client,
            src_dir,
            dest,
            cli_path=cli_path,
            core_path=core_path,
            logo_path=logo_path,
        )
        rec: dict[str, str] = {"client": client, "path": dest}
        if client == "codex" and not target_dir:
            mkt = _update_codex_marketplace(os.path.dirname(dest), dest)
            rec["marketplace"] = mkt
        if client == "cursor":
            rec["note"] = (
                "Reload Cursor window (Cmd+Shift+P -> Developer: Reload Window)"
            )
        elif client == "claude-code":
            rec["note"] = (
                f"Run `claude --plugin-dir {dest}` or in Claude Code run "
                "`/plugin marketplace add nikklav/agent-bus` then `/plugin install agent-bus@agent-bus`"
            )
        elif client == "codex":
            rec["note"] = "Open Codex and approve agent-bus hooks when prompted"
        installed.append(rec)

    return {"version": __version__, "installed": installed}


def _staged_git_files(cwd: str | None = None) -> list[str]:
    import subprocess

    proc = subprocess.run(
        ["git", "diff", "--cached", "--name-only"],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=True,
        timeout=5,
    )
    return [line.strip() for line in proc.stdout.splitlines() if line.strip()]


# ---------------------------------------------------------------------------
# Core SQLite coordination engine
# ---------------------------------------------------------------------------


class AgentBus:
    """SQLite-backed coordination store with thread-local persistent connections."""

    def __init__(
        self, bus_dir: str | os.PathLike[str], *, busy_timeout_ms: int = 15000
    ) -> None:
        import threading

        self.bus_dir = os.fspath(bus_dir)
        self.db_path = os.path.join(self.bus_dir, "bus.db")
        self._busy_timeout_ms = max(100, int(busy_timeout_ms))
        self._wait_dir = _wait_dir_for_db(self.db_path)
        self._local = threading.local()
        self._conn_lock = threading.Lock()
        self._gen = 0
        self._all_conns: list = []

    def close(self) -> None:
        if not hasattr(self, "_conn_lock"):
            return
        with self._conn_lock:
            self._gen += 1
            conns = list(self._all_conns)
            self._all_conns.clear()
        for conn in conns:
            try:
                conn.close()
            except Exception:
                pass
        if hasattr(self, "_local"):
            self._local.__dict__.clear()

    def __enter__(self) -> AgentBus:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def _connect(self):
        """Open a fresh standalone SQLite connection (caller owns closing it)."""
        import sqlite3

        if not os.path.isdir(self.bus_dir):
            os.makedirs(self.bus_dir, exist_ok=True)
        # check_same_thread=False allows main-thread close() to tear down worker-thread connections cleanly;
        # each connection remains strictly thread-isolated in self._local during queries.
        conn = sqlite3.connect(
            self.db_path,
            timeout=self._busy_timeout_ms / 1000.0,
            isolation_level=None,
            cached_statements=128,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(f"PRAGMA busy_timeout = {self._busy_timeout_ms}")
        conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    def _get_conn(self):
        """Return this thread's persistent SQLite connection, reopening if recreated or closed."""
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            if getattr(self._local, "gen", -1) != self._gen:
                self._local.conn = None
                self._local.ino = None
                conn = None
            else:
                try:
                    cur_ino = os.stat(self.db_path).st_ino
                except OSError:
                    cur_ino = None
                if cur_ino is not None and cur_ino == getattr(self._local, "ino", None):
                    return conn
                self._drop_thread_conn()

        conn = self._connect()
        try:
            self._ensure_schema(conn)
            ino = os.stat(self.db_path).st_ino
        except BaseException:
            try:
                conn.close()
            except Exception:
                pass
            raise
        with self._conn_lock:
            self._local.conn = conn
            self._local.ino = ino
            self._local.gen = self._gen
            self._all_conns.append(conn)
        return conn

    def _drop_thread_conn(self) -> None:
        conn = getattr(self._local, "conn", None)
        self._local.conn = None
        self._local.ino = None
        if conn is not None:
            with self._conn_lock:
                try:
                    self._all_conns.remove(conn)
                except ValueError:
                    pass
            try:
                conn.close()
            except Exception:
                pass

    @staticmethod
    def _ensure_schema(conn) -> None:
        import sqlite3

        # Always guarantee DELETE journal mode on new connections (in case an external tool set WAL).
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        if str(mode).lower() != "delete":
            conn.execute("PRAGMA journal_mode = DELETE")
        ver = conn.execute("PRAGMA user_version").fetchone()[0]
        if ver >= SCHEMA_VERSION:
            return
        conn.execute("BEGIN IMMEDIATE")
        try:
            cur_ver = conn.execute("PRAGMA user_version").fetchone()[0]
            if cur_ver < SCHEMA_VERSION:
                msg_cols = {
                    r["name"]
                    for r in conn.execute("PRAGMA table_info(messages)").fetchall()
                }
                if msg_cols and "topic" not in msg_cols:
                    conn.execute(
                        "ALTER TABLE messages ADD COLUMN topic TEXT NOT NULL DEFAULT ''"
                    )
                sess_cols = {
                    r["name"]
                    for r in conn.execute("PRAGMA table_info(sessions)").fetchall()
                }
                for col, decl in _ADDED_SESSION_COLUMNS:
                    if sess_cols and col not in sess_cols:
                        conn.execute(f"ALTER TABLE sessions ADD COLUMN {col} {decl}")
                for stmt in SCHEMA_STATEMENTS:
                    conn.execute(stmt)
                conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    def _run_write(self, fn):
        import sqlite3

        last_err: Exception | None = None
        for attempt in range(BUSY_RETRIES):
            conn = None
            try:
                conn = self._get_conn()
                conn.execute("BEGIN IMMEDIATE")
                result = fn(conn)
                conn.execute("COMMIT")
                return result
            except sqlite3.OperationalError as exc:
                if conn is not None and conn.in_transaction:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        self._drop_thread_conn()
                msg = str(exc).lower()
                if "locked" in msg or "busy" in msg:
                    last_err = exc
                    time.sleep(0.005 * (attempt + 1))
                    continue
                self._drop_thread_conn()
                raise
            except BaseException:
                if conn is not None and conn.in_transaction:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        self._drop_thread_conn()
                raise
        raise RuntimeError(f"agent-bus database stayed locked: {last_err}")

    def _run_read(self, fn):
        import sqlite3

        last_err: Exception | None = None
        for attempt in range(BUSY_RETRIES):
            try:
                conn = self._get_conn()
                return fn(conn)
            except sqlite3.OperationalError as exc:
                msg = str(exc).lower()
                if "locked" in msg or "busy" in msg:
                    last_err = exc
                    time.sleep(0.005 * (attempt + 1))
                    continue
                self._drop_thread_conn()
                raise
        raise RuntimeError(f"agent-bus database stayed locked: {last_err}")

    def _db_signature(self) -> tuple[int, int, int, int] | None:
        return _read_db_change_sig(self.db_path)

    @staticmethod
    def _resolve_session(conn, ref: str):
        key = ref.strip()
        row = conn.execute(
            "SELECT * FROM sessions WHERE id = ? OR name = ?",
            (key, key.lower()),
        ).fetchone()
        if row is None:
            names = [
                r[0]
                for r in conn.execute(
                    "SELECT name FROM sessions WHERE status != 'done' "
                    "AND heartbeat_at >= ? ORDER BY heartbeat_at DESC LIMIT 15",
                    (_iso_from_ns(_now_ns() - STALE_WARN_SECONDS * 1_000_000_000),),
                )
            ]
            here = f"; on the bus: {', '.join(names)}" if names else ""
            raise KeyError(f"unknown session {ref!r} — register first{here}")
        return row

    @staticmethod
    def _hydrate_rows(rows) -> list[dict]:
        import json

        out: list[dict] = []
        for row in rows:
            d = dict(row)
            topic = d.get("topic") or ""
            if topic:
                d["to_name"] = f"#{topic}"
            else:
                d["to_name"] = d["to_name"] or "all"
            raw_refs = d.pop("refs_json", "[]")
            d["refs"] = (
                [] if (not raw_refs or raw_refs == "[]") else json.loads(raw_refs)
            )
            out.append(d)
        return out

    @staticmethod
    def _session_topics_map(conn, session_ids: list[str]) -> dict[str, list[str]]:
        if not session_ids:
            return {}
        placeholders = ",".join("?" for _ in session_ids)
        rows = conn.execute(
            f"SELECT session_id, topic FROM subscriptions WHERE session_id IN ({placeholders}) ORDER BY topic ASC",
            session_ids,
        ).fetchall()
        out: dict[str, list[str]] = {sid: [] for sid in session_ids}
        for r in rows:
            out[r["session_id"]].append(r["topic"])
        return out

    def _register_in_tx(
        self,
        conn,
        *,
        name: str,
        provider: str,
        role: str,
        model: str,
        summary: str,
        session_id: str | None,
        cwd: str,
        branch: str,
        topics: list[str] | None,
        now: str,
    ):
        clean_topics = [_validate_topic(t) for t in (topics or []) if t.strip()]
        self._require_known(conn, clean_topics)
        explicit_sid = (
            _validate_name(session_id, label="session id")
            if session_id is not None
            else None
        )
        predecessors = self._require_free_role(conn, role, name)
        existing = conn.execute(
            "SELECT * FROM sessions WHERE name = ?", (name,)
        ).fetchone()
        if existing is not None:
            sid = existing["id"]
            if explicit_sid is not None and explicit_sid != sid:
                raise ValueError(f"session name {name!r} already belongs to id {sid!r}")
            # Whoever registers may be a new process under an old name, so its hooks
            # must report the turn and the process again.
            conn.execute(
                """
                UPDATE sessions
                SET provider = ?, model = ?, role = ?, cwd = ?, branch = ?,
                    status = 'active', summary = ?, heartbeat_at = ?, summary_at = ?,
                    blocked_at = '', blocked_on = 0, reminded_at = '',
                    turn_managed = 0, host_pid = ''
                WHERE id = ?
                """,
                (
                    provider,
                    model.strip() or existing["model"],
                    role.strip(),
                    cwd,
                    branch,
                    summary.strip(),
                    now,
                    now,
                    sid,
                ),
            )
        else:
            # Ensure new name does not shadow an existing session's id.
            id_clash = conn.execute(
                "SELECT name FROM sessions WHERE id = ?", (name,)
            ).fetchone()
            if id_clash is not None:
                raise ValueError(
                    f"session name {name!r} collides with existing session id of {id_clash['name']!r}"
                )
            sid = explicit_sid if explicit_sid is not None else f"s-{_token_hex(4)}"
            owner = conn.execute(
                "SELECT id, name FROM sessions WHERE id = ? OR name = ?",
                (sid, sid),
            ).fetchone()
            if owner is not None:
                raise ValueError(
                    f"session id {sid!r} already belongs to name {owner['name']!r} ({owner['id']})"
                )
            seen = conn.execute(
                "SELECT COALESCE(MAX(id), 0) FROM messages WHERE created_at < ?",
                (_iso(-NEW_SESSION_CATCHUP_SECONDS),),
            ).fetchone()[0]
            conn.execute(
                """
                INSERT INTO sessions (
                    id, name, provider, model, role, cwd, branch,
                    status, summary, last_seen_msg_id, created_at, heartbeat_at, summary_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'active', ?, ?, ?, ?, ?)
                """,
                (
                    sid,
                    name,
                    provider,
                    model.strip(),
                    role.strip(),
                    cwd,
                    branch,
                    summary.strip(),
                    seen,
                    now,
                    now,
                    now,
                ),
            )
        old_role = existing["role"] if existing is not None else ""
        for row in conn.execute("SELECT name, deliver FROM topics").fetchall():
            if _in_audience(row["deliver"], role):
                clean_topics.append(row["name"])
            elif _in_audience(row["deliver"], old_role):
                conn.execute(
                    "DELETE FROM subscriptions WHERE session_id = ? AND topic = ?",
                    (sid, row["name"]),
                )
        for topic in clean_topics:
            conn.execute(
                "INSERT OR IGNORE INTO subscriptions (session_id, topic, created_at) VALUES (?, ?, ?)",
                (sid, topic, now),
            )
        for old in predecessors:
            self._take_role(conn, old, sid, name, now)
        return conn.execute("SELECT * FROM sessions WHERE id = ?", (sid,)).fetchone()

    @staticmethod
    def _require_free_role(conn, role: str, name: str) -> list:
        """Refuse a second holder of a single role; return those who may be replaced."""
        wanted = role.strip().lower()
        if wanted not in SINGLE_ROLES:
            return []
        holders = conn.execute(
            "SELECT * FROM sessions WHERE LOWER(role) = ? AND name != ? AND status != 'done'",
            (wanted, name),
        ).fetchall()
        cutoff = _iso(-ROLE_SILENT_SECONDS)
        for s in holders:
            if s["status"] != "limited" and s["heartbeat_at"] >= cutoff:
                raise PermissionError(
                    f"{s['name']} is the {wanted}, and a bus has only one; "
                    "register without that role, or have it leave first if the user "
                    "wants you to replace it"
                )
        return holders

    @staticmethod
    def _take_role(conn, old, sid: str, name: str, now: str) -> None:
        """End the role of ``old``, with its queue and requests, and tell it so."""
        conn.execute("UPDATE sessions SET role = '' WHERE id = ?", (old["id"],))
        for row in conn.execute("SELECT name, deliver FROM topics").fetchall():
            if row["deliver"] != "everyone" and _in_audience(
                row["deliver"], old["role"]
            ):
                conn.execute(
                    "DELETE FROM subscriptions WHERE session_id = ? AND topic = ?",
                    (old["id"], row["name"]),
                )
        conn.execute(
            "DELETE FROM claims WHERE session_id = ? AND resource LIKE 'request:%'",
            (old["id"],),
        )
        conn.execute(
            """
            INSERT INTO messages (thread_id, from_session, to_session, kind, body, created_at)
            VALUES (?, ?, ?, 'system', ?, ?)
            """,
            (
                f"t-{_token_hex(4)}",
                sid,
                old["id"],
                f"{name} is the {old['role'].strip().lower()} now; you no longer have "
                "this role. Leave its queue and its work to them.",
                now,
            ),
        )

    @staticmethod
    def _format_model(model: str, effort: str = "") -> str:
        base = model.strip()
        eff = effort.strip()
        if not base or not eff:
            return base
        bl, el = base.lower(), eff.lower()
        if (
            bl.endswith(f"-{el}")
            or bl.endswith(f"/{el}")
            or bl.endswith(f" ({el})")
            or bl.endswith(f" {el}")
        ):
            return base
        return f"{base}-{eff}"

    def register(
        self,
        *,
        name: str,
        provider: str,
        role: str = "",
        model: str = "",
        effort: str = "",
        summary: str = "",
        session_id: str | None = None,
        cwd: str | None = None,
        branch: str | None = None,
        topics: list[str] | None = None,
    ) -> dict:
        clean_name = _validate_name(name)
        clean_provider = provider.strip().lower()
        if not clean_provider:
            raise ValueError("provider is required")
        formatted_model = self._format_model(model, effort)
        now = _iso()
        resolved_cwd = cwd if cwd is not None else os.getcwd()
        resolved_branch = branch if branch is not None else _git_branch()

        def _op(conn) -> dict:
            row = self._register_in_tx(
                conn,
                name=clean_name,
                provider=clean_provider,
                role=role,
                model=formatted_model,
                summary=summary,
                session_id=session_id,
                cwd=resolved_cwd,
                branch=resolved_branch,
                topics=topics,
                now=now,
            )
            d = dict(row)
            d["topics"] = self._session_topics_map(conn, [d["id"]]).get(d["id"], [])
            return d

        return self._run_write(_op)

    def register_and_sync(
        self,
        *,
        name: str,
        provider: str,
        role: str = "",
        model: str = "",
        effort: str = "",
        summary: str = "",
        session_id: str | None = None,
        cwd: str | None = None,
        branch: str | None = None,
        topics: list[str] | None = None,
        mark_read: bool = True,
        stale_minutes: int = 120,
        limit: int = 20,
    ) -> dict:
        """Register or refresh a session and return its sync snapshot in one transaction."""
        _check_pos_limit(limit)
        clean_name = _validate_name(name)
        clean_provider = provider.strip().lower()
        if not clean_provider:
            raise ValueError("provider is required")
        formatted_model = self._format_model(model, effort)
        now_ns = _now_ns()
        now = _iso_from_ns(now_ns)
        cutoff = _iso_from_ns(now_ns - stale_minutes * 60 * 1_000_000_000)
        resolved_cwd = cwd if cwd is not None else os.getcwd()
        resolved_branch = branch if branch is not None else _git_branch()

        def _op(conn) -> dict:
            me = self._register_in_tx(
                conn,
                name=clean_name,
                provider=clean_provider,
                role=role,
                model=formatted_model,
                summary=summary,
                session_id=session_id,
                cwd=resolved_cwd,
                branch=resolved_branch,
                topics=topics,
                now=now,
            )
            snap, max_id = self._read_sync_snapshot(
                conn, me, now=now, cutoff=cutoff, limit=limit
            )
            snap["topic_rules"] = self._topic_rows(conn)
            if mark_read and max_id > me["last_seen_msg_id"]:
                conn.execute(
                    "UPDATE sessions SET last_seen_msg_id = MAX(last_seen_msg_id, ?) WHERE id = ?",
                    (max_id, me["id"]),
                )
                snap["session"]["last_seen_msg_id"] = max_id
            return snap

        return self._run_write(_op)

    def subscribe(self, *, session_ref: str, topics: list[str]) -> list[str]:
        clean = list(dict.fromkeys(_validate_topic(t) for t in topics if t.strip()))
        if not clean:
            raise ValueError("at least one topic is required")
        now = _iso()

        def _op(conn) -> list[str]:
            me = self._resolve_session(conn, session_ref)
            self._require_known(conn, clean)
            for topic in clean:
                conn.execute(
                    "INSERT OR IGNORE INTO subscriptions (session_id, topic, created_at) VALUES (?, ?, ?)",
                    (me["id"], topic, now),
                )
            conn.execute(
                "UPDATE sessions SET heartbeat_at = ? WHERE id = ?", (now, me["id"])
            )
            return self._session_topics_map(conn, [me["id"]]).get(me["id"], [])

        return self._run_write(_op)

    def unsubscribe(
        self,
        *,
        session_ref: str,
        topics: list[str] | None = None,
        unsubscribe_all: bool = False,
    ) -> list[str]:
        clean = list(
            dict.fromkeys(_validate_topic(t) for t in (topics or []) if t.strip())
        )
        now = _iso()

        def _op(conn) -> list[str]:
            me = self._resolve_session(conn, session_ref)
            required = {
                r["name"]
                for r in conn.execute(
                    "SELECT name FROM topics WHERE deliver = 'everyone'"
                ).fetchall()
            }
            if unsubscribe_all:
                conn.execute(
                    """
                    DELETE FROM subscriptions WHERE session_id = ?
                      AND topic NOT IN (SELECT name FROM topics WHERE deliver = 'everyone')
                    """,
                    (me["id"],),
                )
            else:
                if not clean:
                    raise ValueError("pass topic(s) or --all")
                kept = [t for t in clean if t in required]
                if kept:
                    raise ValueError(f"#{kept[0]} is delivered to everyone")
                placeholders = ",".join("?" for _ in clean)
                conn.execute(
                    f"DELETE FROM subscriptions WHERE session_id = ? AND topic IN ({placeholders})",
                    [me["id"], *clean],
                )
            conn.execute(
                "UPDATE sessions SET heartbeat_at = ? WHERE id = ?", (now, me["id"])
            )
            return self._session_topics_map(conn, [me["id"]]).get(me["id"], [])

        return self._run_write(_op)

    @staticmethod
    def _topic_rows(conn) -> list[dict]:
        return [
            dict(r)
            for r in conn.execute(
                "SELECT name, purpose, deliver, post, max_chars FROM topics ORDER BY name"
            ).fetchall()
        ]

    def _require_known(self, conn, topics: list[str]) -> None:
        """Refuse unknown topics on a bus that keeps a topic list."""
        listed = self._topic_rows(conn)
        known = {t["name"] for t in listed}
        for topic in topics if listed else ():
            if topic not in known:
                raise ValueError(
                    f"no topic #{topic}; use one that fits: "
                    + "; ".join(f"#{t['name']} ({t['purpose']})" for t in listed)
                    + f". If none does: agent-bus topics set {topic} --purpose '<text>'"
                )

    def list_topics(self) -> list[dict]:
        return self._run_read(self._topic_rows)

    def topic_set(
        self,
        *,
        session_ref: str,
        name: str,
        purpose: str | None = None,
        deliver: str | None = None,
        post: str | None = None,
        max_chars: int | None = None,
    ) -> dict:
        """Create a topic or change the given rules of an existing one."""
        clean = _validate_topic(name)
        if deliver is not None:
            deliver = _validate_audience(deliver, allow_subscribers=True)
        if post is not None:
            post = _validate_audience(post, allow_subscribers=False)
        if max_chars is not None and max_chars < 0:
            raise ValueError("max_chars cannot be negative")

        def _op(conn) -> dict:
            me = self._resolve_session(conn, session_ref)
            old = conn.execute(
                "SELECT * FROM topics WHERE name = ?", (clean,)
            ).fetchone()

            if old is None and not (purpose or "").strip():
                raise ValueError("a new topic needs a --purpose")

            def pick(new, key, default):
                return new if new is not None else (old[key] if old else default)

            self._store_topic(
                conn,
                clean,
                pick(purpose, "purpose", ""),
                pick(deliver, "deliver", "subscribers"),
                pick(post, "post", "everyone"),
                pick(max_chars, "max_chars", 0),
                me["name"],
            )
            return next(r for r in self._topic_rows(conn) if r["name"] == clean)

        return self._run_write(_op)

    @staticmethod
    def _store_topic(conn, name, purpose, deliver, post, max_chars, by) -> None:
        """Write one topic's rules and bring live sessions' subscriptions in line."""
        now = _iso()
        old = conn.execute(
            "SELECT deliver FROM topics WHERE name = ?", (name,)
        ).fetchone()
        conn.execute(
            """
            INSERT INTO topics (name, purpose, deliver, post, max_chars, updated_by, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(name) DO UPDATE SET purpose = excluded.purpose,
                deliver = excluded.deliver, post = excluded.post,
                max_chars = excluded.max_chars, updated_by = excluded.updated_by,
                updated_at = excluded.updated_at
            """,
            (name, purpose.strip(), deliver, post, max_chars, by, now),
        )
        for s in conn.execute(
            "SELECT id, role FROM sessions WHERE status != 'done'"
        ).fetchall():
            if _in_audience(deliver, s["role"]):
                conn.execute(
                    "INSERT OR IGNORE INTO subscriptions (session_id, topic, created_at) VALUES (?, ?, ?)",
                    (s["id"], name, now),
                )
            elif old is not None and _in_audience(old["deliver"], s["role"]):
                conn.execute(
                    "DELETE FROM subscriptions WHERE session_id = ? AND topic = ?",
                    (s["id"], name),
                )

    def topics_init(self, *, session_ref: str) -> list[str]:
        """Create the missing standard topics; existing ones keep their rules."""

        def _op(conn) -> list[str]:
            me = self._resolve_session(conn, session_ref)
            have = {r["name"] for r in self._topic_rows(conn)}
            added = [n for n in STANDARD_TOPICS if n not in have]
            for name in added:
                self._store_topic(conn, name, *STANDARD_TOPICS[name], me["name"])
            return added

        return self._run_write(_op)

    def topic_remove(self, *, session_ref: str, name: str) -> bool:
        """Drop a topic's rules; its messages and subscriptions stay."""
        clean = _validate_topic(name)

        def _op(conn) -> bool:
            self._resolve_session(conn, session_ref)
            return (
                conn.execute("DELETE FROM topics WHERE name = ?", (clean,)).rowcount > 0
            )

        return self._run_write(_op)

    def set_model(self, *, session_ref: str, model: str) -> None:
        self._run_write(
            lambda conn: conn.execute(
                "UPDATE sessions SET model = ? WHERE name = ? AND model != ?",
                (model, session_ref, model),
            )
        )

    def set_turn(
        self,
        *,
        session_ref: str,
        status: str,
        reason: str = "",
        host_pid: str | None = None,
        remind: bool = False,
    ) -> str:
        """Record what an app's hooks report: a turn runs ("active"), it ended
        ("idle"), or it ended because the usage limit is reached ("limited").

        While limited, ``reason`` stands in front of the summary. The next turn ends
        that. ``blocked`` is the agent's own word: it gives way to a running turn and
        is back when the turn ends, until the agent or an answer takes it back.

        With ``remind``, returns the question whether the agent's words still hold,
        or "" when it is not due.
        """

        def _op(conn) -> str:
            row = conn.execute(
                "SELECT * FROM sessions WHERE name = ? AND status != 'done'",
                (session_ref,),
            ).fetchone()
            if row is None:
                return ""
            now_ns = _now_ns()
            now = _iso_from_ns(now_ns)
            old, summary, new = row["status"], row["summary"], status
            blocked_at = row["blocked_at"]
            if old == "limited" and status != "idle" and LIMIT_SEPARATOR in summary:
                summary = summary.partition(LIMIT_SEPARATOR)[2]
            if status == "limited":
                summary = f"{reason}{LIMIT_SEPARATOR}{summary}"
            elif status == "idle" and old == "limited":
                new = old
            elif old == "blocked" and not blocked_at:
                # Set by a CLI from before schema 5, which could not end a block
                # that turns bring back.
                new = old
            elif status == "idle" and blocked_at:
                new = "blocked"
            next_pid = row["host_pid"] if host_pid is None else host_pid
            conn.execute(
                "UPDATE sessions SET status = ?, summary = ?, heartbeat_at = ?, "
                "acted_at = ?, turn_managed = 1, host_pid = ? WHERE name = ?",
                (new, summary, now, now, next_pid, session_ref),
            )
            if not remind:
                return ""
            return self._reminder(conn, {**dict(row), "summary": summary}, now_ns)

        return self._run_write(_op)

    @staticmethod
    def _reminder(conn, me, now_ns: int) -> str:
        """Ask a session whether what it says about itself still holds, or return "".

        Each pause is twice the last one while the words stay the same, so a
        statement that remains true costs little. A block on a request is asked about
        too: its addressee may have left, or answered somewhere else.
        """
        blocked, on = bool(me["blocked_at"]), me["blocked_on"]
        # Timestamps have one fixed format, so they compare as text.
        said = max(me["summary_at"], me["blocked_at"])
        now_s = now_ns * 1e-9
        if said:
            wait = BLOCKED_OLD_SECONDS if blocked and not on else SUMMARY_OLD_SECONDS
            said_s = _parse_iso_epoch(said)
            if me["reminded_at"] > said:
                wait = 2 * (_parse_iso_epoch(me["reminded_at"]) - said_s)
            if now_s - said_s < wait:
                return ""
        elif me["reminded_at"]:
            return ""  # said before the bus kept the time: one question is enough
        conn.execute(
            "UPDATE sessions SET reminded_at = ? WHERE id = ?",
            (_iso_from_ns(now_ns), me["id"]),
        )
        text = me["summary"]
        quote = f': "{text[:160]}{"..." if len(text) > 160 else ""}"' if text else ""
        command = f"agent-bus status --as {me['name']}"
        if blocked:
            age = _age_str(me["blocked_at"], now_s)
            state = f"waiting for #{on}" if on else "blocked"
            return (
                f"[agent-bus] Others see you as {state} for {age}{quote}. If that is "
                f'over: {command} --state active --summary "<what you do now>"'
            )
        if not text:
            return (
                "[agent-bus] You have no summary on the bus. Say what you do: "
                f'{command} --summary "<what you do now>"'
            )
        age = f" is {_age_str(said, now_s)} old" if said else ""
        return (
            f"[agent-bus] Your summary on the bus{age}{quote}. If it no longer fits: "
            f'{command} --summary "<what you do now>"'
        )

    def touch_active(self, *, session_ref: str) -> None:
        """Refresh heartbeat_at while a session is already active, without changing status."""
        self._run_write(
            lambda conn: conn.execute(
                "UPDATE sessions SET heartbeat_at = ?1, acted_at = ?1, turn_managed = 1 "
                "WHERE name = ?2 AND status = 'active'",
                (_iso(), session_ref),
            )
        )

    def list_worktrees(self) -> list[dict]:
        """Return the repo's git worktrees with the live sessions working in each."""
        trees = _git_worktrees(self.bus_dir)
        by_root: dict[str, list[dict]] = {w["path"]: [] for w in trees}
        for s in self.list_sessions():
            home = _worktree_of(by_root, s["cwd"])
            if home:
                by_root[home].append(
                    {
                        k: s[k]
                        for k in (
                            *("name", "status", "blocked_on"),
                            *("summary", "summary_at", "acted_at", "heartbeat_at"),
                        )
                    }
                )
        return [{**w, "sessions": by_root[w["path"]]} for w in trees]

    def update_status(
        self,
        *,
        session_ref: str,
        status: str | None = None,
        summary: str | None = None,
        branch: str | None = None,
        blocked_on: int | None = None,
    ) -> dict:
        """Set what a session says about itself.

        ``blocked_on`` names the open request it waits for: the session is then
        blocked until that is answered.
        """
        if status is not None and status not in VALID_STATUSES:
            raise ValueError(f"invalid status {status!r}; choose from {VALID_STATUSES}")
        if blocked_on is not None:
            if status not in (None, "blocked"):
                raise ValueError(f"a session waiting for a message is not {status}")
            status = "blocked"
        now = _iso()
        detected_branch = branch if branch is not None else _git_branch()

        def _op(conn) -> dict:
            row = self._resolve_session(conn, session_ref)
            new_status = status if status is not None else row["status"]
            if row["status"] == "done" and new_status != "done":
                # Coming back claims the role again, like registering does.
                for old in self._require_free_role(conn, row["role"], row["name"]):
                    self._take_role(conn, old, row["id"], row["name"], now)
            new_summary = summary.strip() if summary is not None else row["summary"]
            new_branch = detected_branch or row["branch"]
            blocked_at, on = row["blocked_at"], row["blocked_on"]
            if status == "blocked":
                if blocked_on is not None:
                    self._require_open_request(conn, blocked_on)
                blocked_at, on = now, blocked_on or 0
            elif status is not None:
                blocked_at, on = "", 0
            conn.execute(
                """
                UPDATE sessions
                SET status = ?, summary = ?, branch = ?, heartbeat_at = ?,
                    summary_at = ?, blocked_at = ?, blocked_on = ?
                WHERE id = ?
                """,
                (
                    new_status,
                    new_summary,
                    new_branch,
                    now,
                    row["summary_at"] if summary is None else now,
                    blocked_at,
                    on,
                    row["id"],
                ),
            )
            return dict(
                conn.execute(
                    "SELECT * FROM sessions WHERE id = ?", (row["id"],)
                ).fetchone()
            )

        return self._run_write(_op)

    def leave(self, *, session_ref: str, summary: str | None = None) -> dict:
        now = _iso()

        def _op(conn) -> dict:
            row = self._resolve_session(conn, session_ref)
            new_summary = summary.strip() if summary is not None else row["summary"]
            conn.execute(
                "UPDATE sessions SET status = 'done', summary = ?, heartbeat_at = ?, "
                "turn_managed = 0, host_pid = '', blocked_at = '', blocked_on = 0, "
                "summary_at = ? WHERE id = ?",
                (
                    new_summary,
                    now,
                    row["summary_at"] if summary is None else now,
                    row["id"],
                ),
            )
            released = conn.execute(
                "DELETE FROM claims WHERE session_id = ?", (row["id"],)
            ).rowcount
            updated = dict(
                conn.execute(
                    "SELECT * FROM sessions WHERE id = ?", (row["id"],)
                ).fetchone()
            )
            updated["released_claims"] = released
            return updated

        return self._run_write(_op)

    def list_sessions(
        self, *, include_all: bool = False, stale_minutes: int = 120
    ) -> list[dict]:
        cutoff = _iso(-stale_minutes * 60.0)

        def _op(conn) -> list[dict]:
            unread_subquery = f"""
                (SELECT COUNT(*)
                 FROM messages m
                 WHERE m.id > s.last_seen_msg_id
                   AND m.from_session != s.id
                   AND {_REACHES_SQL}
                ) AS unread,
                (SELECT COALESCE(GROUP_CONCAT(topic, ','), '')
                 FROM (SELECT topic FROM subscriptions sub WHERE sub.session_id = s.id ORDER BY topic ASC)
                ) AS topics_csv
            """
            if include_all:
                rows = conn.execute(
                    f"SELECT s.*, {unread_subquery} FROM sessions s ORDER BY s.heartbeat_at DESC"
                ).fetchall()
            else:
                rows = conn.execute(
                    f"""
                    SELECT s.*, {unread_subquery}
                    FROM sessions s
                    WHERE s.status != 'done' AND s.heartbeat_at >= ?
                    ORDER BY s.heartbeat_at DESC
                    """,
                    (cutoff,),
                ).fetchall()
            out: list[dict] = []
            for r in rows:
                d = dict(r)
                csv = d.pop("topics_csv", "")
                d["topics"] = csv.split(",") if csv else []
                out.append(d)
            return out

        return self._run_read(_op)

    def send(
        self,
        *,
        from_ref: str,
        to_ref: str,
        body: str,
        kind: str = "note",
        subject: str = "",
        thread_id: str | None = None,
        reply_to: int | None = None,
        refs: list[str] | None = None,
    ) -> dict:
        if kind not in VALID_KINDS:
            raise ValueError(f"invalid kind {kind!r}; choose from {VALID_KINDS}")
        if not body.strip():
            raise ValueError("message body cannot be empty")
        now_ns = _now_ns()
        now_s = now_ns * 1e-9
        now = _iso_from_ns(now_ns)
        refs_json = _dump_json(refs) if refs else "[]"

        def _op(conn) -> dict:
            sender = self._resolve_session(conn, from_ref)
            to_clean = to_ref.strip()
            target_id: str | None = None
            target_name: str
            topic_val = ""
            target_warning: str | None = None

            parsed_topic = _parse_topic_target(to_clean)
            if parsed_topic is not None:
                topic_val = parsed_topic
                target_name = f"#{parsed_topic}"
                target_warning = self._check_topic_post(
                    conn, parsed_topic, sender["role"], body, now_ns
                )
            elif to_clean.lower() in ("all", "*"):
                shared = [
                    f"#{t['name']} ({t['purpose']})"
                    for t in self._topic_rows(conn)
                    if t["deliver"] == "everyone"
                ]
                if shared:
                    raise ValueError(
                        f"'all' is off on this bus; everyone gets {', '.join(shared)}"
                    )
                target_name = "all"
            else:
                target = self._resolve_session(conn, to_clean)
                target_id = target["id"]
                target_name = target["name"]
                if target["status"] == "done":
                    target_warning = f"peer {target_name!r} has left (status=done)"
                elif target["status"] == "limited":
                    reason = target["summary"].partition(LIMIT_SEPARATOR)[0]
                    target_warning = f"{target_name} is out of usage and reads this once it can run again: {reason}"
                else:
                    try:
                        age_s = now_s - _parse_iso_epoch(target["heartbeat_at"])
                        if age_s > QUIET_WARN_SECONDS:
                            seen = _age_str(target["heartbeat_at"], now_s)
                            target_warning = f"{target_name} was last seen {seen} ago and may not read this until its user opens it"
                    except ValueError:
                        pass

            resolved_thread = thread_id.strip() if thread_id else ""
            acked_at = None
            # A post about a blocker is often its solution, sent without --reply-to.
            still_open = [
                o["id"]
                for o in self._open_in_topics(conn, "blocker")
                if _names_message(body, o["id"])
            ]
            if reply_to is not None:
                parent = conn.execute(
                    "SELECT thread_id, topic, from_session, to_session, kind, acked_at, reply_to "
                    "FROM messages WHERE id = ?",
                    (reply_to,),
                ).fetchone()
                if parent is None:
                    raise KeyError(f"reply_to message {reply_to} does not exist")
                if not resolved_thread:
                    resolved_thread = parent["thread_id"]
                if parent["from_session"] != sender["id"] and (
                    parent["to_session"] is None or parent["to_session"] == sender["id"]
                ):
                    # An answer where the request was posted, or to its author, asks for
                    # nothing itself. It is stored as closed, so a closed reply was an
                    # answer, and work sent back after one asks again and stays open.
                    parent_asks = parent["kind"] == "request" or (
                        parent["kind"] in OPEN_KINDS
                        and (parent["reply_to"] is None or parent["acked_at"] is None)
                    )
                    same_place = (
                        topic_val == parent["topic"]
                        if topic_val
                        else target_id == parent["from_session"]
                    )
                    if kind in ("review", "handoff") and parent_asks and same_place:
                        acked_at = now
                    self._close_message(conn, reply_to, now)
                    still_open = [i for i in still_open if i != reply_to]
                elif (
                    parent["from_session"] == sender["id"]
                    and parent["kind"] in OPEN_KINDS
                    and parent["acked_at"] is None
                    and reply_to not in still_open
                ):
                    still_open.append(reply_to)
            if not resolved_thread:
                resolved_thread = f"t-{_token_hex(4)}"

            cur = conn.execute(
                """
                INSERT INTO messages (
                    thread_id, topic, reply_to, from_session, to_session,
                    kind, subject, body, refs_json, created_at, acked_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    resolved_thread,
                    topic_val,
                    reply_to,
                    sender["id"],
                    target_id,
                    kind,
                    subject.strip(),
                    body,
                    refs_json,
                    now,
                    acked_at,
                ),
            )
            msg_id = cur.lastrowid
            conn.execute(
                "UPDATE sessions SET heartbeat_at = ?1, acted_at = ?1 WHERE id = ?2",
                (now, sender["id"]),
            )
            msg = {
                "id": msg_id,
                "thread_id": resolved_thread,
                "topic": topic_val,
                "reply_to": reply_to,
                "from_session": sender["id"],
                "to_session": target_id,
                "kind": kind,
                "subject": subject.strip(),
                "body": body,
                "created_at": now,
                "acked_at": acked_at,
                "from_name": sender["name"],
                "from_provider": sender["provider"],
                "to_name": target_name,
                "to_provider": None if target_id is None else target["provider"],
                "refs": list(refs) if refs else [],
            }
            if target_warning:
                msg["target_warning"] = target_warning
            if still_open:
                msg["still_open"] = still_open
            # Hooks ask where the agent is sure to read it; without them, ask here.
            if not sender["turn_managed"]:
                reminder = self._reminder(conn, sender, now_ns)
                if reminder:
                    msg["reminder"] = reminder
            return msg

        sent = self._run_write(_op)
        _notify_waiters(self._wait_dir)
        return sent

    def _check_topic_post(
        self, conn, topic: str, role: str, body: str, now_ns: int
    ) -> str | None:
        """Enforce a topic's rules; return a warning when nobody will receive the post."""
        self._require_known(conn, [topic])
        row = conn.execute("SELECT * FROM topics WHERE name = ?", (topic,)).fetchone()
        if row is None:
            return None
        if not _in_audience(row["post"], role):
            raise PermissionError(f"only {row['post']} may post to #{topic}")
        if row["max_chars"] and len(body) > row["max_chars"]:
            raise ValueError(
                f"#{topic} takes up to {row['max_chars']} characters, got {len(body)}; "
                "put the detail in a file, note or commit and pass it with --ref"
            )
        if row["deliver"] in ("everyone", "subscribers"):
            return None
        cutoff = _iso_from_ns(now_ns - STALE_WARN_SECONDS * 1_000_000_000)
        live = conn.execute(
            "SELECT role FROM sessions WHERE status != 'done' AND heartbeat_at >= ?",
            (cutoff,),
        ).fetchall()
        if any(_in_audience(row["deliver"], s["role"]) for s in live):
            return None
        return f"no {row['deliver']} is on the bus to receive #{topic}; tell the user"

    @staticmethod
    def _hydrate_message(conn, msg_id: int) -> dict:
        row = conn.execute(
            """
            SELECT m.*,
                   sf.name AS from_name, sf.provider AS from_provider,
                   st.name AS to_name, st.provider AS to_provider
            FROM messages m
            JOIN sessions sf ON sf.id = m.from_session
            LEFT JOIN sessions st ON st.id = m.to_session
            WHERE m.id = ?
            """,
            (msg_id,),
        ).fetchone()
        return AgentBus._hydrate_rows([row])[0]

    def inbox(
        self,
        *,
        session_ref: str,
        unread_only: bool = False,
        since_id: int | None = None,
        from_ref: str | None = None,
        thread_id: str | None = None,
        topic: str | None = None,
        reply_to: int | None = None,
        limit: int = 20,
        mark_read: bool = False,
        include_self: bool = False,
    ) -> list[dict]:
        _check_pos_limit(limit)
        now = _iso()

        def _query(conn):
            me = self._resolve_session(conn, session_ref)
            floor = (
                since_id
                if since_id is not None
                else (me["last_seen_msg_id"] if unread_only else 0)
            )
            # O(1) B-tree rightmost-leaf short-circuit when no newer message exists at all.
            if floor > 0:
                max_row = conn.execute("SELECT MAX(id) FROM messages").fetchone()
                if (max_row[0] or 0) <= floor:
                    return me, [], me["last_seen_msg_id"]

            clauses = [VISIBILITY_SQL]
            params: list[object] = [me["id"]]

            if not include_self:
                clauses.append("m.from_session != ?")
                params.append(me["id"])

            if floor > 0:
                clauses.append("m.id > ?")
                params.append(floor)

            if from_ref:
                peer = self._resolve_session(conn, from_ref)
                clauses.append("m.from_session = ?")
                params.append(peer["id"])

            if thread_id:
                clauses.append("m.thread_id = ?")
                params.append(thread_id.strip())

            if topic:
                clauses.append("m.topic = ?")
                params.append(_validate_topic(topic))

            if reply_to is not None:
                clauses.append("m.reply_to = ?")
                params.append(reply_to)

            sql = f"""
                SELECT m.*,
                       sf.name AS from_name, sf.provider AS from_provider,
                       st.name AS to_name, st.provider AS to_provider
                FROM messages m
                JOIN sessions sf ON sf.id = m.from_session
                LEFT JOIN sessions st ON st.id = m.to_session
                WHERE {" AND ".join(clauses)}
                ORDER BY m.id ASC
                LIMIT ?
            """
            params.append(limit)
            rows = conn.execute(sql, params).fetchall()
            msgs = self._hydrate_rows(rows)
            max_id = msgs[-1]["id"] if msgs else me["last_seen_msg_id"]
            return me, msgs, max_id

        me, msgs, max_id = self._run_read(_query)
        filtered = (
            from_ref is not None
            or thread_id is not None
            or topic is not None
            or reply_to is not None
        )
        if mark_read and max_id > me["last_seen_msg_id"]:
            returned_ids = {m["id"] for m in msgs}

            def _advance(conn) -> None:
                if filtered:
                    between = conn.execute(
                        f"""
                        SELECT m.id FROM messages m
                        WHERE m.id > ? AND m.id < ?
                          AND m.from_session != ?
                          AND {VISIBILITY_SQL}
                        """,
                        (
                            me["last_seen_msg_id"],
                            max_id,
                            me["id"],
                            me["id"],
                        ),
                    ).fetchall()
                    if any(r["id"] not in returned_ids for r in between):
                        return
                conn.execute(
                    "UPDATE sessions SET last_seen_msg_id = MAX(last_seen_msg_id, ?), heartbeat_at = ? WHERE id = ?",
                    (max_id, now, me["id"]),
                )

            self._run_write(_advance)
        return msgs

    def check(
        self,
        *,
        session_ref: str | None,
        mark_read: bool = False,
        if_registered: bool = False,
        limit: int = 20,
    ) -> list[dict]:
        """Zero-overhead unread check for shell/IDE hooks using SQLite's 4-byte FileChangeCounter."""
        _check_pos_limit(limit)
        ref = (session_ref or "").strip()
        if not ref:
            if if_registered:
                return []
            raise ValueError("pass --as <session> or set AGENT_BUS_AS")
        if not os.path.isfile(self.db_path):
            return []

        sig_before = _read_db_change_sig(self.db_path)
        if sig_before is not None and _read_seen_stamp(self.bus_dir, ref) == sig_before:
            return []

        try:
            msgs = self.inbox(
                session_ref=ref,
                unread_only=True,
                limit=limit,
                mark_read=mark_read,
            )
        except KeyError:
            if if_registered:
                return []
            raise

        # TOCTOU-safe stamp recording:
        # 1. If 0 unread messages were found, only stamp sig_before if bus.db signature is still sig_before.
        if not msgs:
            if (
                sig_before is not None
                and _read_db_change_sig(self.bus_dir and self.db_path) == sig_before
            ):
                _write_seen_stamp(self.bus_dir, ref, sig_before)
        # 2. If all unread messages were marked read, verify no newer message arrived at sig_cand before stamping.
        elif mark_read and len(msgs) < limit:
            seen_up_to = msgs[-1]["id"]
            sig_cand = _read_db_change_sig(self.db_path)
            if sig_cand is not None:
                max_db_id = self._run_read(
                    lambda conn: (
                        conn.execute("SELECT MAX(id) FROM messages").fetchone()[0] or 0
                    )
                )
                if (
                    max_db_id <= seen_up_to
                    and _read_db_change_sig(self.db_path) == sig_cand
                ):
                    _write_seen_stamp(self.bus_dir, ref, sig_cand)
        return msgs

    def wait_for_messages(
        self,
        *,
        session_ref: str,
        timeout: float = 120.0,
        poll_interval: float = 0.25,
        since_id: int | None = None,
        from_ref: str | None = None,
        thread_id: str | None = None,
        topic: str | None = None,
        reply_to: int | None = None,
        mark_read: bool = True,
    ) -> list[dict]:
        """Block until a matching message arrives (sub-millisecond event wake-up) or timeout elapses."""
        timeout_s = _check_finite_nonneg(timeout, "timeout", allow_zero=True)
        poll_s = _check_finite_nonneg(poll_interval, "poll_interval", allow_zero=False)

        def _beat() -> float:
            now = _iso()

            def _op(conn) -> None:
                me = self._resolve_session(conn, session_ref)
                conn.execute(
                    "UPDATE sessions SET heartbeat_at = ? WHERE id = ?", (now, me["id"])
                )

            self._run_write(_op)
            return time.monotonic()

        # A reply may already have been read by a hook; it still ends the wait.
        unread_only = since_id is None and reply_to is None

        # Capture signature BEFORE initial inbox read so no message arriving in the window is missed.
        last_sig = self._db_signature()
        msgs = self.inbox(
            session_ref=session_ref,
            unread_only=unread_only,
            since_id=since_id,
            from_ref=from_ref,
            thread_id=thread_id,
            topic=topic,
            reply_to=reply_to,
            mark_read=mark_read,
        )
        if msgs or timeout_s <= 0:
            return msgs

        deadline = time.monotonic() + timeout_s
        last_query = last_beat = time.monotonic()

        with _WaitMultiplexer(self.bus_dir, self.db_path, self._wait_dir) as mux:
            sig = self._db_signature()
            if sig is None or sig != last_sig:
                msgs = self.inbox(
                    session_ref=session_ref,
                    unread_only=unread_only,
                    since_id=since_id,
                    from_ref=from_ref,
                    thread_id=thread_id,
                    topic=topic,
                    reply_to=reply_to,
                    mark_read=mark_read,
                )
                if msgs:
                    return msgs
                last_sig = self._db_signature()
                last_query = time.monotonic()

            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return []
                mux.wait(min(poll_s, remaining))
                now_mono = time.monotonic()
                if now_mono - last_beat >= WAIT_HEARTBEAT_SECONDS:
                    last_beat = _beat()
                sig = self._db_signature()
                if sig is None or sig != last_sig or (now_mono - last_query) >= 1.0:
                    msgs = self.inbox(
                        session_ref=session_ref,
                        unread_only=unread_only,
                        since_id=since_id,
                        from_ref=from_ref,
                        thread_id=thread_id,
                        topic=topic,
                        reply_to=reply_to,
                        mark_read=mark_read,
                    )
                    if msgs:
                        return msgs
                    last_sig = self._db_signature()
                    last_query = time.monotonic()

    @staticmethod
    def _close_message(conn, message_id: int, now: str) -> None:
        """Mark a message as answered; end the claim on it and the wait for it."""
        conn.execute(
            "UPDATE messages SET acked_at = COALESCE(acked_at, ?) WHERE id = ?",
            (now, message_id),
        )
        conn.execute(
            "DELETE FROM claims WHERE resource = ?", (f"request:{message_id}",)
        )
        conn.execute(f"{_UNBLOCK_SQL} WHERE blocked_on = ?", (message_id,))

    def ack(self, *, session_ref: str, message_id: int) -> dict:
        now = _iso()

        def _op(conn) -> dict:
            me = self._resolve_session(conn, session_ref)
            msg = conn.execute(
                "SELECT * FROM messages WHERE id = ?", (message_id,)
            ).fetchone()
            if msg is None:
                raise KeyError(f"message {message_id} not found")
            if me["id"] not in (msg["to_session"], msg["from_session"]) and (
                msg["to_session"] is not None
            ):
                raise PermissionError(
                    f"message {message_id} is addressed to {msg['to_session']}, not {me['name']}"
                )
            self._close_message(conn, message_id, now)
            # Only advance last_seen_msg_id if no earlier unread visible message would be skipped.
            skipped = None
            if message_id > me["last_seen_msg_id"]:
                skipped = conn.execute(
                    f"""
                    SELECT 1 FROM messages m
                    WHERE m.id > ? AND m.id < ?
                      AND m.from_session != ?
                      AND {VISIBILITY_SQL}
                    LIMIT 1
                    """,
                    (
                        me["last_seen_msg_id"],
                        message_id,
                        me["id"],
                        me["id"],
                    ),
                ).fetchone()
            if skipped is None:
                conn.execute(
                    "UPDATE sessions SET last_seen_msg_id = MAX(last_seen_msg_id, ?), heartbeat_at = ? WHERE id = ?",
                    (message_id, now, me["id"]),
                )
            else:
                conn.execute(
                    "UPDATE sessions SET heartbeat_at = ? WHERE id = ?",
                    (now, me["id"]),
                )
            return self._hydrate_message(conn, message_id)

        return self._run_write(_op)

    def get_thread(self, thread_id: str) -> list[dict]:
        def _op(conn) -> list[dict]:
            rows = conn.execute(
                """
                SELECT m.*,
                       sf.name AS from_name, sf.provider AS from_provider,
                       st.name AS to_name, st.provider AS to_provider
                FROM messages m
                JOIN sessions sf ON sf.id = m.from_session
                LEFT JOIN sessions st ON st.id = m.to_session
                WHERE m.thread_id = ?
                ORDER BY m.id ASC
                """,
                (thread_id.strip(),),
            ).fetchall()
            return self._hydrate_rows(rows)

        return self._run_read(_op)

    def get_topic(
        self, topic: str, *, limit: int = 50, open_only: bool = False
    ) -> list[dict]:
        """Return a topic's latest messages, or only its unanswered requests.

        ``taken_by`` names the session that holds the ``request:<id>`` claim.
        """
        _check_pos_limit(limit)
        now = _iso()
        clean = _validate_topic(topic)
        open_sql = ""
        if open_only:
            kinds = ", ".join(f"'{k}'" for k in OPEN_KINDS)
            open_sql = f"AND m.acked_at IS NULL AND m.kind IN ({kinds})"

        def _op(conn) -> list[dict]:
            rows = conn.execute(
                f"""
                SELECT m.*,
                       sf.name AS from_name, sf.provider AS from_provider,
                       st.name AS to_name, st.provider AS to_provider,
                       (SELECT s.name FROM claims c
                        JOIN sessions s ON s.id = c.session_id
                        WHERE c.resource = 'request:' || m.id
                          AND c.expires_at > ?) AS taken_by
                FROM messages m
                JOIN sessions sf ON sf.id = m.from_session
                LEFT JOIN sessions st ON st.id = m.to_session
                WHERE m.topic = ? {open_sql}
                ORDER BY m.id DESC
                LIMIT ?
                """,
                (now, clean, limit),
            ).fetchall()
            return self._hydrate_rows(list(reversed(rows)))

        return self._run_read(_op)

    def recent_log(
        self,
        *,
        limit: int = 15,
        kind: str | None = None,
        since_id: int = 0,
        topic: str | None = None,
    ) -> list[dict]:
        _check_pos_limit(limit)

        def _op(conn) -> list[dict]:
            clauses: list[str] = []
            params: list[object] = []
            if since_id > 0:
                clauses.append("m.id > ?")
                params.append(since_id)
            if kind:
                clauses.append("m.kind = ?")
                params.append(kind)
            if topic:
                clauses.append("m.topic = ?")
                params.append(_validate_topic(topic))
            where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            rows = conn.execute(
                f"""
                SELECT m.*,
                       sf.name AS from_name, sf.provider AS from_provider,
                       st.name AS to_name, st.provider AS to_provider
                FROM messages m
                JOIN sessions sf ON sf.id = m.from_session
                LEFT JOIN sessions st ON st.id = m.to_session
                {where}
                ORDER BY m.id DESC
                LIMIT ?
                """,
                [*params, limit],
            ).fetchall()
            return self._hydrate_rows(list(reversed(rows)))

        return self._run_read(_op)

    def search(
        self,
        query: str,
        *,
        scope: str = "all",
        limit: int = 15,
    ) -> dict:
        """Tokenized, punctuation-safe ranked search across messages and notes."""
        _check_pos_limit(limit)
        terms = [t.lower() for t in query.strip().split() if t.strip()]
        if not terms:
            raise ValueError("search query cannot be empty")
        if scope not in ("all", "messages", "notes"):
            raise ValueError(f"invalid scope {scope!r}; choose all, messages, or notes")

        def _escape_like(term: str) -> str:
            return (
                "%"
                + term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                + "%"
            )

        patterns = [_escape_like(t) for t in terms]

        def _op(conn) -> dict:
            matched_msgs: list[dict] = []
            matched_notes: list[dict] = []

            if scope in ("all", "messages"):
                or_clauses = " OR ".join(
                    "(LOWER(m.subject) LIKE ? ESCAPE '\\' OR LOWER(m.body) LIKE ? ESCAPE '\\' "
                    "OR LOWER(m.refs_json) LIKE ? ESCAPE '\\' OR LOWER(m.topic) LIKE ? ESCAPE '\\')"
                    for _ in patterns
                )
                msg_params: list[object] = []
                for pat in patterns:
                    msg_params.extend([pat, pat, pat, pat])
                rows = conn.execute(
                    f"""
                    SELECT m.*,
                           sf.name AS from_name, sf.provider AS from_provider,
                           st.name AS to_name, st.provider AS to_provider
                    FROM messages m
                    JOIN sessions sf ON sf.id = m.from_session
                    LEFT JOIN sessions st ON st.id = m.to_session
                    WHERE {or_clauses}
                    ORDER BY m.id DESC
                    LIMIT 200
                    """,
                    msg_params,
                ).fetchall()
                hydrated = self._hydrate_rows(rows)
                scored_msgs: list[tuple[int, int, dict]] = []
                for d in hydrated:
                    subj_l = d["subject"].lower()
                    body_l = d["body"].lower()
                    refs_l = " ".join(d["refs"]).lower()
                    topic_l = (d.get("topic") or "").lower()
                    hay = f"{subj_l} {body_l} {refs_l} {topic_l}"
                    hits = sum(1 for t in terms if t in hay)
                    boost = sum(
                        2 for t in terms if (t in subj_l or t in refs_l or t == topic_l)
                    )
                    scored_msgs.append((hits * 10 + boost, d["id"], d))
                scored_msgs.sort(key=lambda item: (item[0], item[1]), reverse=True)
                matched_msgs = [item[2] for item in scored_msgs[:limit]]

            if scope in ("all", "notes"):
                or_clauses = " OR ".join(
                    "(LOWER(key) LIKE ? ESCAPE '\\' OR LOWER(value) LIKE ? ESCAPE '\\')"
                    for _ in patterns
                )
                note_params: list[object] = []
                for pat in patterns:
                    note_params.extend([pat, pat])
                nrows = conn.execute(
                    f"SELECT * FROM notes WHERE {or_clauses} ORDER BY updated_at DESC LIMIT 100",
                    note_params,
                ).fetchall()
                scored_notes: list[tuple[int, str, dict]] = []
                for r in nrows:
                    d = dict(r)
                    kl = d["key"].lower()
                    vl = d["value"].lower()
                    hits = sum(1 for t in terms if (t in kl or t in vl))
                    boost = sum(3 for t in terms if t in kl)
                    scored_notes.append((hits * 10 + boost, d["updated_at"], d))
                scored_notes.sort(key=lambda item: (item[0], item[1]), reverse=True)
                matched_notes = [item[2] for item in scored_notes[:limit]]

            return {"messages": matched_msgs, "notes": matched_notes}

        return self._run_read(_op)

    def note_set(
        self,
        *,
        session_ref: str,
        key: str,
        value: str,
        expect_version: int | None = None,
    ) -> dict:
        clean_key = key.strip()
        if not clean_key:
            raise ValueError("note key cannot be empty")
        now = _iso()

        def _op(conn) -> dict:
            me = self._resolve_session(conn, session_ref)
            existing = conn.execute(
                "SELECT * FROM notes WHERE key = ?", (clean_key,)
            ).fetchone()
            if existing is None:
                if expect_version is not None and expect_version != 0:
                    raise ValueError(
                        f"note {clean_key!r} does not exist (expected version {expect_version})"
                    )
                conn.execute(
                    "INSERT INTO notes (key, value, updated_by, version, updated_at) VALUES (?, ?, ?, 1, ?)",
                    (clean_key, value, me["name"], now),
                )
            else:
                if expect_version is not None and existing["version"] != expect_version:
                    raise ValueError(
                        f"version conflict on note {clean_key!r}: current={existing['version']}, expected={expect_version}"
                    )
                conn.execute(
                    "UPDATE notes SET value = ?, updated_by = ?, version = version + 1, updated_at = ? WHERE key = ?",
                    (value, me["name"], now, clean_key),
                )
            conn.execute(
                "UPDATE sessions SET heartbeat_at = ? WHERE id = ?", (now, me["id"])
            )
            return dict(
                conn.execute(
                    "SELECT * FROM notes WHERE key = ?", (clean_key,)
                ).fetchone()
            )

        return self._run_write(_op)

    def note_get(self, key: str) -> dict | None:
        def _op(conn) -> dict | None:
            row = conn.execute(
                "SELECT * FROM notes WHERE key = ?", (key.strip(),)
            ).fetchone()
            return dict(row) if row is not None else None

        return self._run_read(_op)

    def note_get_many(self, keys: list[str]) -> list[dict]:
        clean = list(dict.fromkeys(k.strip() for k in keys if k.strip()))
        if not clean:
            return []

        def _op(conn) -> list[dict]:
            placeholders = ",".join("?" for _ in clean)
            rows = conn.execute(
                f"SELECT * FROM notes WHERE key IN ({placeholders})", clean
            ).fetchall()
            by_key = {r["key"]: dict(r) for r in rows}
            return [by_key[k] for k in clean if k in by_key]

        return self._run_read(_op)

    def note_list(self) -> list[dict]:
        def _op(conn) -> list[dict]:
            rows = conn.execute(
                "SELECT * FROM notes ORDER BY updated_at DESC"
            ).fetchall()
            return [dict(r) for r in rows]

        return self._run_read(_op)

    def note_delete(self, *, session_ref: str, key: str) -> bool:
        now = _iso()

        def _op(conn) -> bool:
            me = self._resolve_session(conn, session_ref)
            deleted = conn.execute(
                "DELETE FROM notes WHERE key = ?", (key.strip(),)
            ).rowcount
            conn.execute(
                "UPDATE sessions SET heartbeat_at = ? WHERE id = ?", (now, me["id"])
            )
            return deleted > 0

        return self._run_write(_op)

    def claim(
        self,
        *,
        session_ref: str,
        resource: str,
        ttl_seconds: int = DEFAULT_CLAIM_TTL,
        note: str = "",
        force: bool = False,
    ) -> dict:
        return self.claim_many(
            session_ref=session_ref,
            resources=[resource],
            ttl_seconds=ttl_seconds,
            note=note,
            force=force,
        )[0]

    def claim_many(
        self,
        *,
        session_ref: str,
        resources: list[str],
        ttl_seconds: int = DEFAULT_CLAIM_TTL,
        note: str = "",
        force: bool = False,
    ) -> list[dict]:
        validated = [_validate_claim_target(r) for r in resources if r and r.strip()]
        if not validated:
            raise ValueError("resource cannot be empty")
        # Deduplicate equivalent canonical targets within the same batch (e.g. 'file:a.py' and 'a.py').
        by_canon: dict[tuple[str, str], str] = {}
        for r in validated:
            ck = _split_resource(r)
            if ck not in by_canon:
                by_canon[ck] = r
        clean_list = list(by_canon.values())

        now_ns = _now_ns()
        now = _iso_from_ns(now_ns)
        expires = _iso_from_ns(now_ns + max(1, ttl_seconds) * 1_000_000_000)

        def _op(conn) -> list[dict]:
            me = self._resolve_session(conn, session_ref)
            conn.execute("DELETE FROM claims WHERE expires_at <= ?", (now,))
            all_claims = conn.execute(
                """
                SELECT c.*, s.name AS holder_name, s.provider AS holder_provider
                FROM claims c
                JOIN sessions s ON s.id = c.session_id
                """
            ).fetchall()
            other_claims = [c for c in all_claims if c["session_id"] != me["id"]]
            own_claims = [c for c in all_claims if c["session_id"] == me["id"]]

            results: list[dict] = []
            for clean_res in clean_list:
                if clean_res.startswith("request:"):
                    self._require_open_request(conn, int(clean_res[8:]))
                conflicts = [
                    c
                    for c in other_claims
                    if resources_overlap(clean_res, c["resource"])
                ]
                if conflicts and not force:
                    c0 = conflicts[0]
                    raise RuntimeError(
                        f"resource {clean_res!r} conflicts with {c0['resource']!r} claimed by "
                        f"{c0['holder_name']} ({c0['holder_provider']}) until {c0['expires_at']}"
                        + (f": {c0['note']}" if c0["note"] else "")
                    )
                if conflicts and force:
                    for c in conflicts:
                        conn.execute(
                            "DELETE FROM claims WHERE resource = ?", (c["resource"],)
                        )
                # Replace any equivalent existing claim held by the same session under another spelling.
                target_canon = _split_resource(clean_res)
                for oc in own_claims:
                    if (
                        oc["resource"] != clean_res
                        and _split_resource(oc["resource"]) == target_canon
                    ):
                        conn.execute(
                            "DELETE FROM claims WHERE resource = ?", (oc["resource"],)
                        )
                conn.execute(
                    """
                    INSERT INTO claims (resource, session_id, note, claimed_at, expires_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(resource) DO UPDATE SET
                        session_id = excluded.session_id,
                        note = excluded.note,
                        claimed_at = excluded.claimed_at,
                        expires_at = excluded.expires_at
                    """,
                    (clean_res, me["id"], note.strip(), now, expires),
                )
                results.append(
                    {
                        "resource": clean_res,
                        "session_id": me["id"],
                        "note": note.strip(),
                        "claimed_at": now,
                        "expires_at": expires,
                        "holder_name": me["name"],
                        "holder_provider": me["provider"],
                    }
                )
            conn.execute(
                "UPDATE sessions SET heartbeat_at = ? WHERE id = ?", (now, me["id"])
            )
            return results

        return self._run_write(_op)

    @staticmethod
    def _open_in_topics(conn, *kinds: str, author: str | None = None) -> list[dict]:
        """Return topic messages of these kinds that are still waiting for an answer."""
        marks = ",".join("?" * len(kinds))
        rows = conn.execute(
            f"""
            SELECT m.id, m.kind, m.topic, m.created_at,
                   (SELECT s.name FROM claims c JOIN sessions s ON s.id = c.session_id
                    WHERE c.resource = 'request:' || m.id AND c.expires_at > ?) AS taken_by
            FROM messages m
            WHERE m.topic != '' AND m.acked_at IS NULL AND m.kind IN ({marks})
              AND (? IS NULL OR m.from_session = ?)
            ORDER BY m.id
            """,
            (_iso(), *kinds, author, author),
        ).fetchall()
        return [dict(r) for r in rows]

    def open_requests_of(self, *, session_ref: str, limit: int = 3) -> list[int]:
        """Return the newest requests of a session that nobody has answered yet."""

        def _op(conn) -> list[int]:
            me = self._resolve_session(conn, session_ref)
            kinds = ",".join("?" * len(OPEN_KINDS))
            rows = conn.execute(
                f"SELECT id FROM messages WHERE from_session = ? AND acked_at IS NULL "
                f"AND kind IN ({kinds}) ORDER BY id DESC LIMIT ?",
                (me["id"], *OPEN_KINDS, limit),
            ).fetchall()
            return [r[0] for r in rows]

        return self._run_read(_op)

    @staticmethod
    def _require_open_request(conn, message_id: int) -> None:
        msg = conn.execute(
            "SELECT kind, acked_at FROM messages WHERE id = ?", (message_id,)
        ).fetchone()
        if msg is None:
            raise KeyError(f"message {message_id} not found")
        if msg["kind"] not in OPEN_KINDS or msg["acked_at"] is not None:
            raise ValueError(f"message {message_id} is not waiting for an answer")

    def check_claims(
        self,
        paths: list[str],
        *,
        exclude_session: str | None = None,
    ) -> list[dict]:
        """Return active claim conflicts for ``paths`` without writing or creating bus.db."""
        clean_paths = list(dict.fromkeys(p.strip() for p in paths if p and p.strip()))
        if not clean_paths or not os.path.isfile(self.db_path):
            return []
        now = _iso()

        def _op(conn) -> list[dict]:
            exclude_id: str | None = None
            if exclude_session and exclude_session.strip():
                try:
                    exclude_id = self._resolve_session(conn, exclude_session)["id"]
                except KeyError:
                    exclude_id = None
            rows = conn.execute(
                """
                SELECT c.*, s.name AS holder_name, s.provider AS holder_provider
                FROM claims c
                JOIN sessions s ON s.id = c.session_id
                WHERE c.expires_at > ?
                ORDER BY c.resource ASC
                """,
                (now,),
            ).fetchall()
            if not rows:
                return []
            conflicts: list[dict] = []
            for p in clean_paths:
                for c in rows:
                    if exclude_id and c["session_id"] == exclude_id:
                        continue
                    if resources_overlap(p, c["resource"]):
                        conflicts.append({"target": p, "claim": dict(c)})
            return conflicts

        return self._run_read(_op)

    def release(
        self,
        *,
        session_ref: str,
        resource: str | None = None,
        resources: list[str] | None = None,
        release_all: bool = False,
    ) -> int:
        now = _iso()
        targets = [r.strip() for r in (resources or []) if r and r.strip()]
        if resource and resource.strip():
            targets.append(resource.strip())

        def _op(conn) -> int:
            me = self._resolve_session(conn, session_ref)
            if release_all:
                count = conn.execute(
                    "DELETE FROM claims WHERE session_id = ?", (me["id"],)
                ).rowcount
            else:
                if not targets:
                    raise ValueError("pass resource(s) or --all")
                target_raw = set(targets)
                target_canons = {_split_resource(t) for t in targets}
                own_rows = conn.execute(
                    "SELECT resource FROM claims WHERE session_id = ?", (me["id"],)
                ).fetchall()
                to_delete = [
                    r["resource"]
                    for r in own_rows
                    if r["resource"] in target_raw
                    or _split_resource(r["resource"]) in target_canons
                ]
                if not to_delete:
                    count = 0
                else:
                    placeholders = ",".join("?" for _ in to_delete)
                    count = conn.execute(
                        f"DELETE FROM claims WHERE session_id = ? AND resource IN ({placeholders})",
                        [me["id"], *to_delete],
                    ).rowcount
            conn.execute(
                "UPDATE sessions SET heartbeat_at = ? WHERE id = ?", (now, me["id"])
            )
            return count

        return self._run_write(_op)

    def list_claims(self) -> list[dict]:
        now = _iso()

        def _op(conn) -> list[dict]:
            rows = conn.execute(
                """
                SELECT c.*, s.name AS holder_name, s.provider AS holder_provider
                FROM claims c
                JOIN sessions s ON s.id = c.session_id
                WHERE c.expires_at > ?
                ORDER BY c.resource ASC
                """,
                (now,),
            ).fetchall()
            return [dict(r) for r in rows]

        return self._run_read(_op)

    def _read_sync_snapshot(
        self,
        conn,
        me,
        *,
        now: str,
        cutoff: str,
        limit: int,
    ) -> tuple[dict, int]:
        peer_rows = conn.execute(
            """
            SELECT s.*,
                   (SELECT COALESCE(GROUP_CONCAT(topic, ','), '')
                    FROM (SELECT topic FROM subscriptions sub WHERE sub.session_id = s.id ORDER BY topic ASC)
                   ) AS topics_csv
            FROM sessions s
            WHERE s.id != ? AND s.status != 'done' AND s.heartbeat_at >= ?
            ORDER BY s.heartbeat_at DESC
            """,
            (me["id"], cutoff),
        ).fetchall()
        peers: list[dict] = []
        for r in peer_rows:
            d = dict(r)
            csv = d.pop("topics_csv", "")
            d["topics"] = csv.split(",") if csv else []
            peers.append(d)

        me_topics = [
            r[0]
            for r in conn.execute(
                "SELECT topic FROM subscriptions WHERE session_id = ? ORDER BY topic ASC",
                (me["id"],),
            ).fetchall()
        ]

        max_msg_id = conn.execute("SELECT MAX(id) FROM messages").fetchone()[0] or 0
        if max_msg_id <= me["last_seen_msg_id"]:
            unread: list[dict] = []
            has_more = False
            max_id = me["last_seen_msg_id"]
        else:
            msg_rows = conn.execute(
                f"""
                SELECT m.*,
                       sf.name AS from_name, sf.provider AS from_provider,
                       st.name AS to_name, st.provider AS to_provider
                FROM messages m
                JOIN sessions sf ON sf.id = m.from_session
                LEFT JOIN sessions st ON st.id = m.to_session
                WHERE {VISIBILITY_SQL}
                  AND m.from_session != ?
                  AND m.id > ?
                ORDER BY m.id ASC
                LIMIT ?
                """,
                (me["id"], me["id"], me["last_seen_msg_id"], limit + 1),
            ).fetchall()
            has_more = len(msg_rows) > limit
            unread = self._hydrate_rows(msg_rows[:limit])
            max_id = unread[-1]["id"] if unread else me["last_seen_msg_id"]

        claim_rows = conn.execute(
            """
            SELECT c.*, s.name AS holder_name, s.provider AS holder_provider
            FROM claims c
            JOIN sessions s ON s.id = c.session_id
            WHERE c.expires_at > ?
            ORDER BY c.resource ASC
            """,
            (now,),
        ).fetchall()
        claims = [dict(r) for r in claim_rows]

        note_rows = conn.execute(
            "SELECT key, value, updated_by, version, updated_at FROM notes ORDER BY updated_at DESC"
        ).fetchall()
        notes = [
            {
                "key": r["key"],
                "version": r["version"],
                "updated_by": r["updated_by"],
                "updated_at": r["updated_at"],
                "preview": (r["value"].splitlines()[0][:80] if r["value"] else ""),
            }
            for r in note_rows
        ]
        me_dict = dict(me)
        me_dict["topics"] = me_topics
        snap = {
            "session": me_dict,
            "peers": peers,
            "unread": unread,
            "has_more_unread": has_more,
            "open_from_me": self._open_in_topics(conn, *OPEN_KINDS, author=me["id"]),
            "claims": claims,
            "notes": notes,
        }
        return snap, max_id

    def sync(
        self,
        *,
        session_ref: str,
        mark_read: bool = False,
        stale_minutes: int = 120,
        limit: int = 20,
    ) -> dict:
        """Return active peers, unread inbox, active claims, and note summaries in one call."""
        _check_pos_limit(limit)
        now_ns = _now_ns()
        now_s = now_ns * 1e-9
        now = _iso_from_ns(now_ns)
        cutoff = _iso_from_ns(now_ns - stale_minutes * 60 * 1_000_000_000)

        def _read_op(conn) -> tuple[dict, int]:
            me = self._resolve_session(conn, session_ref)
            return self._read_sync_snapshot(
                conn, me, now=now, cutoff=cutoff, limit=limit
            )

        snap, max_id = self._run_read(_read_op)
        me_dict = snap["session"]
        needs_cursor = mark_read and max_id > me_dict["last_seen_msg_id"]
        try:
            hb_age = now_s - _parse_iso_epoch(me_dict["heartbeat_at"])
        except ValueError:
            hb_age = HEARTBEAT_SKIP_SECONDS
        needs_hb = hb_age >= HEARTBEAT_SKIP_SECONDS
        # Sessions often register before they enter their worktree.
        here = _linked_worktree(self.bus_dir)
        moved = here is not None and here != (me_dict["cwd"], me_dict["branch"])
        if moved:
            me_dict["cwd"], me_dict["branch"] = here

        if needs_cursor or needs_hb or moved:
            new_seen = max_id if needs_cursor else me_dict["last_seen_msg_id"]

            def _touch(conn) -> None:
                conn.execute(
                    "UPDATE sessions SET last_seen_msg_id = MAX(last_seen_msg_id, ?), heartbeat_at = ?, cwd = ?, branch = ? WHERE id = ?",
                    (
                        new_seen,
                        now,
                        me_dict["cwd"],
                        me_dict["branch"],
                        me_dict["id"],
                    ),
                )

            self._run_write(_touch)
            me_dict["last_seen_msg_id"] = new_seen
            me_dict["heartbeat_at"] = now

        return snap

    def export_markdown(
        self,
        *,
        thread_id: str | None = None,
        topic: str | None = None,
        limit: int = 100,
    ) -> str:
        """Export sessions, scratchpad notes, claims, and messages as Markdown."""
        _check_pos_limit(limit)
        sessions = self.list_sessions(include_all=False)
        claims = self.list_claims()
        notes = self.note_list()
        if thread_id:
            msgs = self.get_thread(thread_id)
            heading = f"Thread `{thread_id}`"
        elif topic:
            clean_t = _validate_topic(topic)
            msgs = self.get_topic(clean_t, limit=limit)
            heading = f"Topic `#{clean_t}`"
        else:
            msgs = self.recent_log(limit=limit)
            heading = f"Messages (latest {len(msgs)})"

        lines: list[str] = ["# Agent Bus Export", ""]
        if sessions:
            lines.append("## Active Sessions")
            now_s = time.time()
            for s in sessions:
                role = f" — {s['role']}" if s.get("role") else ""
                topics = (
                    f" ({', '.join('#' + t for t in s['topics'])})"
                    if s.get("topics")
                    else ""
                )
                lines.append(
                    f"- **{s['name']}** (`{s['id']}`, {s['provider']}, {_state_text(s)})"
                    f"{topics}{role}{_summary_text(s, now_s)}"
                )
            lines.append("")

        if claims:
            lines.append("## Active Claims")
            for c in claims:
                note = f" — {c['note']}" if c.get("note") else ""
                lines.append(
                    f"- `{c['resource']}` held by **{c['holder_name']}** until `{c['expires_at']}`{note}"
                )
            lines.append("")

        if notes and not thread_id:
            lines.append("## Scratchpad Notes")
            for n in notes:
                lines.append(f"### `{n['key']}` (v{n['version']} by {n['updated_by']})")
                lines.append(n["value"])
                lines.append("")

        lines.append(f"## {heading}")
        if not msgs:
            lines.append("_No messages._")
        else:
            for m in msgs:
                subj = f" — **{m['subject']}**" if m.get("subject") else ""
                re_tag = f" (reply to #{m['reply_to']})" if m.get("reply_to") else ""
                ack = " ✓" if m.get("acked_at") else ""
                lines.append(
                    f"- **#{m['id']}** `[{m['kind']}]` **{m['from_name']}** → **{m['to_name']}** "
                    f"`{m['thread_id']}`{re_tag}{ack}{subj}"
                )
                for bline in m["body"].splitlines():
                    lines.append(f"  > {bline}")
                if m.get("refs"):
                    lines.append(
                        f"  - refs: {', '.join('`' + r + '`' for r in m['refs'])}"
                    )
        lines.append("")
        return "\n".join(lines)

    def prune(self, *, days: int = 7) -> dict[str, int]:
        now_ns = _now_ns()
        now = _iso_from_ns(now_ns)
        cutoff = _iso_from_ns(now_ns - max(0, days) * 86400 * 1_000_000_000)

        def _op(conn) -> dict[str, int]:
            expired_claims = conn.execute(
                "DELETE FROM claims WHERE expires_at <= ?", (now,)
            ).rowcount
            conn.execute(
                """
                UPDATE messages SET reply_to = NULL
                WHERE reply_to IN (SELECT id FROM messages WHERE created_at < ?)
                """,
                (cutoff,),
            )
            old_msgs = conn.execute(
                "DELETE FROM messages WHERE created_at < ?", (cutoff,)
            ).rowcount
            conn.execute(
                f"{_UNBLOCK_SQL} WHERE blocked_on > 0 "
                "AND blocked_on NOT IN (SELECT id FROM messages)"
            )
            conn.execute(
                """
                DELETE FROM subscriptions
                WHERE session_id IN (
                    SELECT id FROM sessions
                    WHERE status = 'done'
                      AND heartbeat_at < ?
                      AND id NOT IN (SELECT from_session FROM messages)
                      AND id NOT IN (SELECT to_session FROM messages WHERE to_session IS NOT NULL)
                      AND id NOT IN (SELECT session_id FROM claims)
                )
                """,
                (cutoff,),
            )
            conn.execute(
                """
                DELETE FROM topics
                WHERE deliver = 'subscribers' AND updated_at < ?
                  AND name NOT IN (SELECT topic FROM messages)
                """,
                (cutoff,),
            )
            old_sessions = conn.execute(
                """
                DELETE FROM sessions
                WHERE status = 'done'
                  AND heartbeat_at < ?
                  AND id NOT IN (SELECT from_session FROM messages)
                  AND id NOT IN (SELECT to_session FROM messages WHERE to_session IS NOT NULL)
                  AND id NOT IN (SELECT session_id FROM claims)
                """,
                (cutoff,),
            ).rowcount
            return {
                "expired_claims": expired_claims,
                "messages": old_msgs,
                "sessions": old_sessions,
            }

        return self._run_write(_op)


# ---------------------------------------------------------------------------
# Zero-dependency MCP (Model Context Protocol) stdio server with compact output
# ---------------------------------------------------------------------------

MCP_TOOLS: list[dict] = [
    {
        "name": "bus_register",
        "description": "Join/refresh session on the shared SQLite bus and return peers, unread inbox (marked read), claims, and notes.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "Handle, e.g. claude-api"},
                "provider": {
                    "type": "string",
                    "description": "App, e.g. claude-code, codex",
                },
                "role": {"type": "string"},
                "summary": {"type": "string"},
                "topics": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["name", "provider"],
        },
    },
    {
        "name": "bus_sync",
        "description": "Fetch active peers, unread messages, claims, and notes; optionally update status ('done' leaves & releases claims) or topic subscriptions.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "as_session": {"type": "string"},
                "mark_read": {"type": "boolean", "default": True},
                "limit": {"type": "integer", "default": 20},
                "status": {"type": "string", "enum": list(VALID_STATUSES)},
                "blocked_on": {
                    "type": "integer",
                    "description": "Blocked until this request id is answered",
                },
                "summary": {"type": "string"},
                "subscribe_topics": {"type": "array", "items": {"type": "string"}},
                "unsubscribe_topics": {"type": "array", "items": {"type": "string"}},
            },
        },
    },
    {
        "name": "bus_send",
        "description": "Send message to '#topic', peer, or 'all' (reply_to auto-acks; wait_seconds blocks for reply). "
        "bus_register returns topic_rules: post to the topic that fits before messaging a peer.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "as_session": {"type": "string"},
                "to": {"type": "string"},
                "body": {"type": "string"},
                "kind": {
                    "type": "string",
                    "enum": list(VALID_KINDS),
                    "default": "note",
                },
                "subject": {"type": "string"},
                "reply_to": {"type": "integer"},
                "thread_id": {"type": "string"},
                "refs": {"type": "array", "items": {"type": "string"}},
                "wait_seconds": {"type": "number"},
            },
            "required": ["to", "body"],
        },
    },
    {
        "name": "bus_note",
        "description": "Shared versioned scratchpad (set, get, ls, rm).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["set", "get", "ls", "rm"]},
                "as_session": {"type": "string"},
                "key": {"type": "string"},
                "keys": {"type": "array", "items": {"type": "string"}},
                "value": {"type": "string"},
                "expect_version": {"type": "integer"},
            },
            "required": ["action"],
        },
    },
    {
        "name": "bus_claim",
        "description": "Path/dir/glob-aware resource leases (claim, release, list, check).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["claim", "release", "list", "check"],
                },
                "as_session": {"type": "string"},
                "resources": {"type": "array", "items": {"type": "string"}},
                "release_all": {"type": "boolean"},
                "ttl_seconds": {"type": "integer", "default": DEFAULT_CLAIM_TTL},
                "note": {"type": "string"},
                "force": {"type": "boolean"},
            },
            "required": ["action"],
        },
    },
    {
        "name": "bus_search",
        "description": "Search messages & notes, or read a thread_id / topic.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string"},
                "scope": {
                    "type": "string",
                    "enum": ["all", "messages", "notes"],
                    "default": "all",
                },
                "thread_id": {"type": "string"},
                "topic": {"type": "string"},
                "limit": {"type": "integer", "default": 15},
            },
        },
    },
]

_MCP_DROP_KEYS = frozenset(
    {
        "cwd",
        "created_at",
        "claimed_at",
        "from_session",
        "to_session",
        "from_provider",
        "to_provider",
        "turn_managed",
        "host_pid",
        "reminded_at",
        "acted_at",
    }
)
# Container and payload keys that must stay present even when empty ([] or "").
_MCP_KEEP_KEYS = frozenset(
    {
        "peers",
        "unread",
        "claims",
        "notes",
        "replies",
        "messages",
        "value",
        "body",
        "removed",
        "released",
    }
)


def _compact_mcp(obj: object) -> object:
    """Prune null/empty optional metadata from MCP responses while preserving required container/value keys."""
    if isinstance(obj, list):
        return [_compact_mcp(x) for x in obj]
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if k in _MCP_DROP_KEYS:
                continue
            if k in ("has_more_unread", "blocked_on") and not v:
                continue
            if k not in _MCP_KEEP_KEYS and (
                v is None or v == "" or v == [] or v is False
            ):
                continue
            out[k] = _compact_mcp(v)
        return out
    return obj


def _mcp_req_str(arguments: dict, key: str) -> str:
    val = arguments.get(key)
    if not isinstance(val, str) or not val.strip():
        raise ValueError(f"{key!r} is required and must be a non-empty string")
    return val


def _mcp_opt_str(arguments: dict, key: str, default: str = "") -> str:
    val = arguments.get(key)
    if val is None:
        return default
    if not isinstance(val, str):
        raise ValueError(f"{key!r} must be a string")
    return val


def _mcp_str_list(arguments: dict, key: str) -> list[str]:
    val = arguments.get(key)
    if val is None:
        return []
    if isinstance(val, str):
        return [val] if val.strip() else []
    if isinstance(val, (list, tuple)):
        out: list[str] = []
        for item in val:
            if not isinstance(item, str):
                raise ValueError(f"each item in {key!r} must be a string")
            if item.strip():
                out.append(item)
        return out
    raise ValueError(f"{key!r} must be an array of strings")


def _dispatch_mcp_tool(bus: AgentBus, name: str, arguments: dict) -> str:
    if name == "bus_register":
        snap = bus.register_and_sync(
            name=_mcp_req_str(arguments, "name"),
            provider=_mcp_req_str(arguments, "provider"),
            role=_mcp_opt_str(arguments, "role"),
            summary=_mcp_opt_str(arguments, "summary"),
            topics=_mcp_str_list(arguments, "topics"),
            mark_read=True,
        )
        return _dump_json(_compact_mcp(snap))

    if name == "bus_sync":
        me = _require_me(_mcp_opt_str(arguments, "as_session") or None)
        sub_t = _mcp_str_list(arguments, "subscribe_topics")
        if sub_t:
            bus.subscribe(session_ref=me, topics=sub_t)
        unsub_t = _mcp_str_list(arguments, "unsubscribe_topics")
        if unsub_t:
            bus.unsubscribe(session_ref=me, topics=unsub_t)
        st = _mcp_opt_str(arguments, "status") or None
        summ = arguments.get("summary")
        if summ is not None and not isinstance(summ, str):
            raise ValueError("'summary' must be a string")
        if st == "done":
            return _dump_json(_compact_mcp(bus.leave(session_ref=me, summary=summ)))
        on = arguments.get("blocked_on")
        if st is not None or summ is not None or on is not None:
            bus.update_status(
                session_ref=me,
                status=st,
                summary=summ,
                blocked_on=int(on) if on is not None else None,
            )
        snap = bus.sync(
            session_ref=me,
            mark_read=bool(arguments.get("mark_read", True)),
            limit=int(
                arguments.get("limit") if arguments.get("limit") is not None else 20
            ),
        )
        return _dump_json(_compact_mcp(snap))

    if name == "bus_send":
        me = _require_me(_mcp_opt_str(arguments, "as_session") or None)
        msg = bus.send(
            from_ref=me,
            to_ref=_mcp_req_str(arguments, "to"),
            body=_mcp_req_str(arguments, "body"),
            kind=_mcp_opt_str(arguments, "kind", "note") or "note",
            subject=_mcp_opt_str(arguments, "subject"),
            reply_to=(
                int(arguments["reply_to"])
                if arguments.get("reply_to") is not None
                else None
            ),
            thread_id=_mcp_opt_str(arguments, "thread_id") or None,
            refs=_mcp_str_list(arguments, "refs"),
        )
        wait_s = arguments.get("wait_seconds")
        if wait_s is not None:
            wf = _check_finite_nonneg(float(wait_s), "wait_seconds", allow_zero=True)
            if wf > 0:
                if msg.get("target_warning") and "status=done" in msg["target_warning"]:
                    return _dump_json(_compact_mcp({"sent": msg, "replies": []}))
                replies = bus.wait_for_messages(
                    session_ref=me,
                    reply_to=msg["id"],
                    timeout=wf,
                    mark_read=True,
                )
                return _dump_json(_compact_mcp({"sent": msg, "replies": replies}))
        return _dump_json(_compact_mcp(msg))

    if name == "bus_note":
        act = _mcp_req_str(arguments, "action")
        if act == "ls":
            return _dump_json(_compact_mcp(bus.note_list()))
        if act == "get":
            keys = _mcp_str_list(arguments, "keys")
            single_k = _mcp_opt_str(arguments, "key")
            if single_k:
                keys.insert(0, single_k)
            if not keys:
                raise ValueError("pass 'key' or 'keys' for bus_note get")
            if len(keys) == 1:
                note = bus.note_get(keys[0])
                if note is None:
                    raise KeyError(f"note {keys[0]!r} not found")
                return _dump_json(_compact_mcp(note))
            return _dump_json(_compact_mcp(bus.note_get_many(keys)))
        me = _require_me(_mcp_opt_str(arguments, "as_session") or None)
        key = _mcp_req_str(arguments, "key")
        if act == "set":
            val_arg = arguments.get("value")
            if val_arg is not None and not isinstance(val_arg, str):
                raise ValueError("'value' must be a string")
            return _dump_json(
                _compact_mcp(
                    bus.note_set(
                        session_ref=me,
                        key=key,
                        value="" if val_arg is None else val_arg,
                        expect_version=(
                            int(arguments["expect_version"])
                            if arguments.get("expect_version") is not None
                            else None
                        ),
                    )
                )
            )
        if act == "rm":
            return _dump_json({"removed": bus.note_delete(session_ref=me, key=key)})
        raise ValueError(f"unknown bus_note action {act!r}")

    if name == "bus_claim":
        act = _mcp_req_str(arguments, "action")
        resources = _mcp_str_list(arguments, "resources")
        if act == "list":
            return _dump_json(_compact_mcp(bus.list_claims()))
        if act == "check":
            return _dump_json(
                _compact_mcp(
                    bus.check_claims(
                        resources,
                        exclude_session=_mcp_opt_str(arguments, "as_session") or None,
                    )
                )
            )
        me = _require_me(_mcp_opt_str(arguments, "as_session") or None)
        if act == "claim":
            return _dump_json(
                _compact_mcp(
                    bus.claim_many(
                        session_ref=me,
                        resources=resources,
                        ttl_seconds=int(
                            arguments["ttl_seconds"]
                            if arguments.get("ttl_seconds") is not None
                            else DEFAULT_CLAIM_TTL
                        ),
                        note=_mcp_opt_str(arguments, "note"),
                        force=bool(arguments.get("force", False)),
                    )
                )
            )
        if act == "release":
            count = bus.release(
                session_ref=me,
                resources=resources,
                release_all=bool(arguments.get("release_all", False)),
            )
            return _dump_json({"released": count})
        raise ValueError(f"unknown bus_claim action {act!r}")

    if name == "bus_search":
        lim = int(arguments["limit"] if arguments.get("limit") is not None else 15)
        tid = _mcp_opt_str(arguments, "thread_id")
        if tid:
            return _dump_json(_compact_mcp(bus.get_thread(tid)))
        top = _mcp_opt_str(arguments, "topic")
        if top:
            return _dump_json(_compact_mcp(bus.get_topic(top, limit=lim)))
        return _dump_json(
            _compact_mcp(
                bus.search(
                    _mcp_req_str(arguments, "query"),
                    scope=_mcp_opt_str(arguments, "scope", "all") or "all",
                    limit=lim,
                )
            )
        )

    raise KeyError(f"unknown tool {name!r}")


def handle_mcp_request(bus: AgentBus, req: object) -> dict | list | None:
    """Process one JSON-RPC 2.0 MCP message (or batch); return None for notifications."""
    if isinstance(req, list):
        if not req:
            return {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32600, "message": "Invalid Request: empty batch"},
            }
        batch_out = [
            resp for item in req if (resp := handle_mcp_request(bus, item)) is not None
        ]
        return batch_out if batch_out else None

    if not isinstance(req, dict):
        return {
            "jsonrpc": "2.0",
            "id": None,
            "error": {"code": -32600, "message": "Invalid Request"},
        }

    method = req.get("method")
    if not isinstance(method, str):
        return {
            "jsonrpc": "2.0",
            "id": req.get("id"),
            "error": {"code": -32600, "message": "Invalid Request: missing method"},
        }

    if "id" not in req:
        return None
    req_id = req.get("id")
    raw_params = req.get("params")
    if raw_params is None:
        params: dict = {}
    elif isinstance(raw_params, dict):
        params = raw_params
    else:
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32602, "message": "Invalid params: expected object"},
        }

    if method == "initialize":
        client_ver = str(params.get("protocolVersion") or "2024-11-05")
        proto = (
            client_ver
            if client_ver in ("2024-11-05", "2025-03-26", "2025-06-18")
            else "2024-11-05"
        )
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": proto,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "sqlite-agent-bus", "version": __version__},
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": MCP_TOOLS}}

    if method == "resources/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"resources": []}}

    if method == "prompts/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"prompts": []}}

    if method == "tools/call":
        tool_name = params.get("name")
        if not isinstance(tool_name, str) or not tool_name:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {
                    "code": -32602,
                    "message": "Invalid params: missing tool name",
                },
            }
        raw_args = params.get("arguments")
        if raw_args is None:
            arguments: dict = {}
        elif isinstance(raw_args, dict):
            arguments = raw_args
        else:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {
                    "code": -32602,
                    "message": "Invalid params: arguments must be an object",
                },
            }
        try:
            text = _dispatch_mcp_tool(bus, tool_name, arguments)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": text}],
                    "isError": False,
                },
            }
        except Exception as exc:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": f"error: {exc}"}],
                    "isError": True,
                },
            }

    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {"code": -32601, "message": f"Method not found: {method}"},
    }


def _read_exact(inp, nbytes: int) -> bytes:
    chunks: list[bytes] = []
    remaining = nbytes
    while remaining > 0:
        chunk = inp.read(remaining)
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def serve_mcp(
    bus: AgentBus,
    *,
    in_stream=None,
    out_stream=None,
) -> int:
    """Run the MCP JSON-RPC 2.0 stdio server (auto-detects JSONL and MIME Content-Length framing)."""
    import json

    inp = in_stream if in_stream is not None else sys.stdin.buffer
    out = out_stream if out_stream is not None else sys.stdout.buffer

    while True:
        line = inp.readline()
        if not line:
            return 0
        stripped = line.strip()
        if not stripped:
            continue

        use_headers = False
        header_err: str | None = None
        payload_bytes = b""

        # Any MIME header (Content-Length or Content-Type first) starts a header block; JSON starts with '{' or '['.
        if not stripped.startswith((b"{", b"[")) and b":" in stripped:
            use_headers = True
            headers: list[bytes] = [stripped]
            while True:
                hline = inp.readline()
                if not hline:
                    return 0
                if not hline.strip():
                    break
                headers.append(hline.strip())
            content_len: int | None = None
            for h in headers:
                k, _, v = h.partition(b":")
                if k.strip().lower() == b"content-length":
                    try:
                        content_len = int(v.strip())
                    except ValueError:
                        header_err = "Invalid Content-Length header"
                    break
            if header_err is None:
                if (
                    content_len is None
                    or content_len < 0
                    or content_len > _MAX_MCP_FRAME_BYTES
                ):
                    header_err = f"Invalid or missing Content-Length: {content_len}"
                else:
                    payload_bytes = _read_exact(inp, content_len)
                    if len(payload_bytes) < content_len:
                        return 0
        else:
            payload_bytes = stripped

        if header_err is not None:
            resp: dict | list | None = {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": header_err},
            }
        else:
            try:
                req = json.loads(payload_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                resp = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Parse error: {exc}"},
                }
            else:
                resp = handle_mcp_request(bus, req)

        if resp is not None:
            encoded = _dump_json(resp).encode("utf-8")
            if use_headers:
                out.write(f"Content-Length: {len(encoded)}\r\n\r\n".encode("ascii"))
                out.write(encoded)
            else:
                out.write(encoded + b"\n")
            out.flush()


# ---------------------------------------------------------------------------
# Output formatters & zero-import fast CLI dispatcher
# ---------------------------------------------------------------------------


def _require_me(me: str | None) -> str:
    resolved = (me or os.environ.get("AGENT_BUS_AS") or "").strip()
    if not resolved:
        raise ValueError("pass --as <session> or set AGENT_BUS_AS")
    return resolved


def _read_body(inline: list[str], use_stdin: bool, body_file: str | None) -> str:
    if use_stdin:
        return sys.stdin.read()
    if body_file:
        with open(body_file, encoding="utf-8") as fh:
            return fh.read()
    return " ".join(inline)


def _print_messages(
    msgs: list[dict],
    *,
    as_json: bool,
    viewer_name: str | None = None,
    has_more: bool = False,
) -> None:
    if as_json:
        print(_dump_json(msgs))
        return
    if not msgs:
        print("(none)")
        return
    now_s = time.time()
    for m in msgs:
        if m["to_name"] == "all":
            dest = "->all"
        elif m["to_name"].startswith("#"):
            dest = f"->{m['to_name']}"
        elif viewer_name is None or m["to_name"] != viewer_name:
            dest = f"->{m['to_name']}"
        else:
            dest = ""
        re_tag = f" re:#{m['reply_to']}" if m.get("reply_to") else ""
        ack = " ack" if m.get("acked_at") else ""
        if m.get("taken_by"):
            ack += f" in progress: {m['taken_by']}"
        subj = f" | {m['subject']}" if m.get("subject") else ""
        print(
            f"#{m['id']} {m['kind']} {m['from_name']}{dest} [{m['thread_id']}] "
            f"{_age_str(m['created_at'], now_s)}{re_tag}{ack}{subj}"
        )
        for line in m["body"].splitlines():
            print(f"  {line}")
        if m.get("refs"):
            print(f"  refs: {', '.join(m['refs'])}")
    if has_more:
        print("  (+more unread; pass --limit)")


def _state_text(s: dict) -> str:
    """Return a session's status with the request it waits for.

    Waiting for another agent's answer is routine; "blocked" is left for what
    somebody outside the bus has to clear.
    """
    if not s["blocked_on"]:
        return s["status"]
    if s["status"] == "blocked":
        return f"waiting for #{s['blocked_on']}"
    return f"{s['status']} (waits for #{s['blocked_on']})"


def _summary_is_old(s: dict) -> bool:
    """Return whether a session kept working long after it wrote its summary.

    Its heartbeat does not count: that also moves while it only waits.
    """
    if not (s["summary"] and s["summary_at"] and s["acted_at"]):
        return False
    worked = _parse_iso_epoch(s["acted_at"]) - _parse_iso_epoch(s["summary_at"])
    return worked >= SUMMARY_OLD_SECONDS


def _summary_text(s: dict, now_s: float) -> str:
    """Return a session's summary, with its age when that matters."""
    if not s["summary"]:
        return ""
    old = _summary_is_old(s)
    said = f" (said {_age_str(s['summary_at'], now_s)} ago)" if old else ""
    return f" — {s['summary']}{said}"


def _swap_synced(bus_dir: str, name: str, lines: dict[str, str]) -> dict[str, str]:
    """Remember what this session's sync showed; return what the last one did."""
    path = os.path.join(bus_dir, f".synced-{name}")
    import json

    old: dict[str, str] = {}
    try:
        with open(path, encoding="utf-8") as fh:
            loaded = json.load(fh)
        if isinstance(loaded, dict):
            old = loaded
    except (OSError, ValueError):
        pass
    if lines != old:
        tmp = f"{path}.{os.getpid()}.{_token_hex(3)}"
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                fh.write(_dump_json(lines))
            os.replace(tmp, path)
        except OSError:
            # A stale record would hide changes, so the next sync must print all.
            for leftover in (tmp, path):
                try:
                    os.unlink(leftover)
                except OSError:
                    pass
    return old


def _print_sync(
    snap: dict, *, as_json: bool, bus_dir: str, show_ok: bool = False, full: bool = True
) -> None:
    """Print a snapshot; without ``full`` only what changed since the last one."""
    if as_json:
        print(_dump_json(snap))
        return
    me = snap["session"]
    if show_ok:
        topics = (
            f" {' '.join('#' + t for t in me['topics'])}" if me.get("topics") else ""
        )
        print(f"ok {me['name']} ({me['id']}){topics}")
        if snap.get("topic_rules"):
            print("topics:")
            _print_topics(snap["topic_rules"])
    unread = snap["unread"]
    now_s = time.time()
    # Section -> name -> (text that counts as a change, printed line)
    sections: dict[str, dict[str, tuple[str, str]]] = {
        "peers": {},
        "claims": {},
        "notes": {},
    }
    for p in snap["peers"]:
        own = [f"#{t}" for t in p.get("topics") or [] if t not in STANDARD_TOPICS]
        topics = f" | {' '.join(own)}" if own else ""
        role = f" | {p['role']}" if p.get("role") else ""
        rest = f"{topics}{role}"
        # A peer turns active and idle with every turn, and waits for answers all
        # day; only being stuck is news.
        stuck = "limited" if p["status"] == "limited" else ""
        if p["blocked_at"] and not p["blocked_on"]:
            stuck += "blocked"
        age = _age_str(p["heartbeat_at"], now_s)
        sections["peers"][p["name"]] = (
            f"{stuck}{rest} — {p['summary']}",
            f"  {p['name']} ({p['provider']}) {_state_text(p)} {age}{rest}"
            f"{_summary_text(p, now_s)}",
        )
    for c in snap["claims"]:
        note = f" — {c['note']}" if c.get("note") else ""
        line = f"  {c['resource']} ({c['holder_name']}){note}"
        sections["claims"][c["resource"]] = (line, line)
    for n in snap["notes"]:
        prev = f" — {n['preview']}" if n.get("preview") else ""
        line = f"  {n['key']} v{n['version']} ({n['updated_by']}){prev}"
        sections["notes"][n["key"]] = (line, line)

    old = _swap_synced(
        bus_dir,
        me["name"],
        {f"{s} {k}": v[0] for s, items in sections.items() for k, v in items.items()},
    )
    if full:
        old = {}
    # Repeated at every sync: only its author knows that one is settled.
    waiting = [m for m in snap["open_from_me"] if not m["taken_by"]]
    if waiting:
        print("open from you, nobody on it:")
        for m in waiting:
            age = _age_str(m["created_at"], now_s)
            print(f"  #{m['id']} {m['kind']} in #{m['topic']} {age}")
        print(f"  {_settled_text(me['name'], [m['id'] for m in waiting])}")
    if not (unread or old or waiting or any(sections.values())):
        if not show_ok:
            print("empty")
        return
    same: list[str] = []
    for section, items in sections.items():
        fresh = [v[1] for k, v in items.items() if old.get(f"{section} {k}") != v[0]]
        prefix = f"{section} "
        gone = [
            k[len(prefix) :]
            for k in old
            if k.startswith(prefix) and k[len(prefix) :] not in items
        ]
        if fresh:
            print(f"{section}:")
            print("\n".join(fresh))
        if gone:
            print(f"{section} gone: {', '.join(gone)}")
        if len(items) > len(fresh):
            same.append(f"{len(items) - len(fresh)} {section}")
    if same:
        print(f"unchanged: {', '.join(same)} (--full lists them)")
    if unread:
        print("unread:")
        _print_messages(
            unread,
            as_json=False,
            viewer_name=me["name"],
            has_more=bool(snap.get("has_more_unread")),
        )


def _names_message(text: str, message_id: int) -> bool:
    """Return whether a text mentions ``#<message_id>``."""
    tail = text.split(f"#{message_id}")[1:]
    return any(not after[:1].isdigit() for after in tail)


def _settled_text(name: str, ids: list[int]) -> str:
    """Say how to close items that were settled without an answer to them."""
    which = ids[0] if len(ids) == 1 else "<id>"
    return f"If settled: agent-bus ack --as {name} {which}"


def _print_topics(rows: list[dict]) -> None:
    for t in rows:
        rules = f"delivered to {t['deliver']}"
        if t["post"] != "everyone":
            rules += f", only {t['post']} may post"
        if t["max_chars"]:
            rules += f", max {t['max_chars']} chars"
        print(f"  #{t['name']} ({rules}) — {t['purpose']}")


def _print_worktrees(rows: list[dict]) -> None:
    now_s = time.time()
    for w in sorted(rows, key=lambda w: not w["sessions"]):
        gone = " (folder missing)" if not w["exists"] else ""
        print(f"{w['path']} [{w['branch'] or 'detached'}]{gone}")
        for s in w["sessions"]:
            print(
                f"  {s['name']} {_state_text(s)} {_age_str(s['heartbeat_at'], now_s)}"
                f"{_summary_text(s, now_s)}"
            )
        if not w["sessions"]:
            print("  (no live session)")


def _print_sessions(sessions: list[dict], *, as_json: bool) -> None:
    if as_json:
        print(_dump_json(sessions))
        return
    if not sessions:
        print("(none)")
        return
    now_s = time.time()
    for s in sessions:
        topics = (
            f" | {' '.join('#' + t for t in s['topics'])}" if s.get("topics") else ""
        )
        role = f" | {s['role']}" if s.get("role") else ""
        branch = f" | {s['branch']}" if s.get("branch") else ""
        unread = f" | unread:{s['unread']}" if s.get("unread") else ""
        print(
            f"{s['name']} ({s['id']}) {s['model'] or s['provider']} {_state_text(s)} "
            f"{_age_str(s['heartbeat_at'], now_s)}{topics}{role}{branch}{unread}"
            f"{_summary_text(s, now_s)}"
        )


def build_parser():
    """Build full argparse parser lazily (only loaded on -h / --help or direct API calls)."""
    import argparse

    p = argparse.ArgumentParser(
        prog="agent-bus",
        description="Shared SQLite communication and coordination ledger for cross-provider agents.",
    )
    p.add_argument("--version", action="version", version=f"agent-bus {__version__}")
    p.add_argument(
        "--bus-dir", help="Override ledger directory (default: <main-repo>/.agent-bus)"
    )
    p.add_argument("--json", action="store_true", help="Emit compact JSON output")
    sub = p.add_subparsers(dest="cmd", required=True)

    reg = sub.add_parser("register", help="Register or refresh an agent session")
    reg.add_argument("--name", required=True)
    reg.add_argument("--provider", required=True)
    reg.add_argument("--role", default="")
    reg.add_argument("--model", default="")
    reg.add_argument("--effort", default="")
    reg.add_argument("--summary", default="")
    reg.add_argument("--id", dest="session_id", default=None)
    reg.add_argument("--topic", action="append", default=[])
    reg.add_argument("--sync", action="store_true")
    reg.add_argument("--stale-minutes", type=int, default=120)
    reg.add_argument("--limit", type=int, default=20)

    sub_cmd = sub.add_parser("subscribe", help="Subscribe to named topic channel(s)")
    sub_cmd.add_argument("--as", dest="me", default=None)
    sub_cmd.add_argument("topics", nargs="+")

    unsub_cmd = sub.add_parser("unsubscribe", help="Unsubscribe from topic channel(s)")
    unsub_cmd.add_argument("--as", dest="me", default=None)
    unsub_cmd.add_argument("topics", nargs="*")
    unsub_cmd.add_argument("--all", dest="unsub_all", action="store_true")

    ls = sub.add_parser("sessions", help="List registered sessions")
    ls.add_argument("--all", action="store_true")
    ls.add_argument("--stale-minutes", type=int, default=120)

    sy = sub.add_parser(
        "sync", help="Unread messages, and peers, claims and notes that changed"
    )
    sy.add_argument("--as", dest="me", default=None)
    sy.add_argument("--mark-read", action="store_true")
    sy.add_argument(
        "--full", action="store_true", help="Also list what has not changed"
    )
    sy.add_argument("--stale-minutes", type=int, default=120)
    sy.add_argument("--limit", type=int, default=20)

    chk = sub.add_parser("check", help="Zero-token unread check for hooks")
    chk.add_argument("--as", dest="me", default=None)
    chk.add_argument("--mark-read", action="store_true")
    chk.add_argument("--if-registered", action="store_true")
    chk.add_argument("--limit", type=int, default=20)

    st = sub.add_parser("status", help="Update session status, summary, and heartbeat")
    st.add_argument("--as", dest="me", default=None)
    st.add_argument("--state", choices=VALID_STATUSES, default=None)
    st.add_argument(
        "--on",
        type=int,
        default=None,
        metavar="ID",
        help="blocked until this request is answered",
    )
    st.add_argument("--summary", default=None)

    lv = sub.add_parser("leave", help="Mark session done and release its claims")
    lv.add_argument("--as", dest="me", default=None)
    lv.add_argument("--summary", default=None)

    snd = sub.add_parser("send", help="Send a directed, '#topic', or 'all' message")
    snd.add_argument("--as", dest="me", default=None)
    snd.add_argument("--to", required=True)
    snd.add_argument("--kind", choices=VALID_KINDS, default="note")
    snd.add_argument("--subject", default="")
    snd.add_argument("--thread", default=None)
    snd.add_argument("--reply-to", type=int, default=None)
    snd.add_argument("--ref", action="append", default=[])
    snd.add_argument("--stdin", action="store_true")
    snd.add_argument("--body-file", default=None)
    snd.add_argument("--wait", type=float, default=None)
    snd.add_argument("--poll", type=float, default=0.25)
    snd.add_argument("body", nargs="*")

    inb = sub.add_parser("inbox", help="Read messages addressed to this session")
    inb.add_argument("--as", dest="me", default=None)
    inb.add_argument("--unread", action="store_true")
    inb.add_argument("--since", type=int, default=None)
    inb.add_argument("--from", dest="from_ref", default=None)
    inb.add_argument("--thread", default=None)
    inb.add_argument("--topic", default=None)
    inb.add_argument("--reply-to", type=int, default=None)
    inb.add_argument("--limit", type=int, default=20)
    inb.add_argument("--mark-read", action="store_true")

    wt = sub.add_parser("wait", help="Wait for an incoming message or reply")
    wt.add_argument("--as", dest="me", default=None)
    wt.add_argument("--from", dest="from_ref", default=None)
    wt.add_argument("--thread", default=None)
    wt.add_argument("--topic", default=None)
    wt.add_argument("--reply-to", type=int, default=None)
    wt.add_argument("--since", type=int, default=None)
    wt.add_argument("--timeout", type=float, default=120.0)
    wt.add_argument("--poll", type=float, default=0.25)
    wt.add_argument("--no-mark-read", action="store_true")

    ac = sub.add_parser(
        "ack", help="Close a request or blocker that is settled without a reply"
    )
    ac.add_argument("--as", dest="me", default=None)
    ac.add_argument("message_id", type=int)

    th = sub.add_parser("thread", help="Show all messages in a thread")
    th.add_argument("thread_id")

    tp = sub.add_parser("topic", help="Show messages posted to a topic channel")
    tp.add_argument("topic_name")
    tp.add_argument("--limit", type=int, default=30)
    tp.add_argument(
        "--open", dest="open_only", action="store_true", help="Only unanswered requests"
    )

    tr = sub.add_parser("topics", help="List topics and their rules, or change them")
    tr.add_argument("action", nargs="?", choices=("ls", "init", "set", "rm"))
    tr.add_argument("topic_name", nargs="?")
    tr.add_argument("--as", dest="me", default=None)
    tr.add_argument("--purpose", default=None)
    tr.add_argument(
        "--deliver", default=None, help="everyone, subscribers, or roles (a,b)"
    )
    tr.add_argument("--post", default=None, help="everyone, or roles (a,b)")
    tr.add_argument("--max-chars", type=int, default=None)

    sub.add_parser("worktrees", help="List git worktrees and who works in each")

    lg = sub.add_parser("log", help="Show recent messages across all sessions")
    lg.add_argument("--limit", type=int, default=15)
    lg.add_argument("--kind", choices=VALID_KINDS, default=None)
    lg.add_argument("--topic", default=None)

    sr = sub.add_parser("search", help="Search messages and scratchpad notes")
    sr.add_argument("--scope", choices=("all", "messages", "notes"), default="all")
    sr.add_argument("--limit", type=int, default=15)
    sr.add_argument("query", nargs="+")

    wc = sub.add_parser("watch", help="Live-tail bus activity in a terminal")
    wc.add_argument("--topic", default=None)
    wc.add_argument("--interval", type=float, default=0.5)
    wc.add_argument("--limit", type=int, default=10)
    wc.add_argument("--once", action="store_true")

    lv_ui = sub.add_parser("live", help="Open a read-only live map in the browser")
    lv_ui.add_argument(
        "--port", type=int, help="Port on 127.0.0.1 (default: 8377 or the next free)"
    )
    lv_ui.add_argument(
        "--no-open", action="store_true", help="Print the URL without opening it"
    )

    ex = sub.add_parser("export", help="Export sessions, notes, claims, and messages")
    ex.add_argument("--thread", default=None)
    ex.add_argument("--topic", default=None)
    ex.add_argument("--limit", type=int, default=100)
    ex.add_argument("--output", default=None)

    nt = sub.add_parser("note", help="Read or write shared scratchpad entries")
    nt_sub = nt.add_subparsers(dest="note_cmd", required=True)
    nt_set = nt_sub.add_parser("set")
    nt_set.add_argument("--as", dest="me", default=None)
    nt_set.add_argument("key")
    nt_set.add_argument("--expect-version", type=int, default=None)
    nt_set.add_argument("--stdin", action="store_true")
    nt_set.add_argument("--body-file", default=None)
    nt_set.add_argument("value", nargs="*")
    nt_get = nt_sub.add_parser("get")
    nt_get.add_argument("keys", nargs="+")
    nt_sub.add_parser("ls")
    nt_rm = nt_sub.add_parser("rm")
    nt_rm.add_argument("--as", dest="me", default=None)
    nt_rm.add_argument("key")

    cl = sub.add_parser("claim", help="Claim file/glob, test DB, or scope leases")
    cl.add_argument("--as", dest="me", default=None)
    cl.add_argument("resources", nargs="+")
    cl.add_argument("--ttl", type=int, default=DEFAULT_CLAIM_TTL)
    cl.add_argument("--note", default="")
    cl.add_argument("--force", action="store_true")

    rl = sub.add_parser("release", help="Release claimed resource(s)")
    rl.add_argument("--as", dest="me", default=None)
    rl.add_argument("resources", nargs="*")
    rl.add_argument("--all", dest="release_all", action="store_true")

    sub.add_parser("claims", help="List active resource claims")

    cc = sub.add_parser("check-claims", help="Check paths against active peer claims")
    cc.add_argument("--as", dest="me", default=None)
    cc.add_argument("--staged", action="store_true")
    cc.add_argument("paths", nargs="*")

    pr = sub.add_parser("prune", help="Prune expired claims and old messages")
    pr.add_argument("--days", type=int, default=7)

    sub.add_parser("mcp", help="Run zero-dependency MCP stdio server")

    isk = sub.add_parser("install-skill", help="Install agent-bus SKILL.md")
    isk.add_argument("--repo-dir", default=None)
    isk.add_argument("--global", dest="global_install", action="store_true")
    isk.add_argument("--no-claude-link", action="store_true")
    isk.add_argument("--no-gitignore", action="store_true")

    ihk = sub.add_parser("install-hooks", help="Install passive wake-up & git hooks")
    ihk.add_argument("--repo-dir", default=None)
    ihk.add_argument("--global", dest="global_install", action="store_true")
    ihk.add_argument("--git", action="store_true")
    ihk.add_argument("--as", dest="me", default=None)

    ipl = sub.add_parser(
        "install-plugin",
        help="Install native plugin bundle(s) for Antigravity, Claude Code, Codex, or Cursor",
    )
    ipl.add_argument("--antigravity", action="store_true")
    ipl.add_argument(
        "--claude-code", "--claude", dest="claude_code", action="store_true"
    )
    ipl.add_argument("--codex", action="store_true")
    ipl.add_argument("--cursor", action="store_true")
    ipl.add_argument("--all", dest="install_all", action="store_true")
    ipl.add_argument("--target-dir", default=None)

    return p


class _FastArgs:
    __slots__ = ("__dict__",)

    def __init__(self, **kw) -> None:
        self.__dict__.update(kw)


class _CliUsageError(Exception):
    pass


# Per-command option specs: flag -> (attr_name, kind) where kind is 'bool'|'str'|'int'|'float'|'list'
_CMD_SPECS: dict[str, tuple[dict[str, tuple[str, str]], dict[str, object]]] = {
    "register": (
        {
            "--name": ("name", "str"),
            "--provider": ("provider", "str"),
            "--role": ("role", "str"),
            "--model": ("model", "str"),
            "--effort": ("effort", "str"),
            "--summary": ("summary", "str"),
            "--id": ("session_id", "str"),
            "--topic": ("topic", "list"),
            "--sync": ("sync", "bool"),
            "--stale-minutes": ("stale_minutes", "int"),
            "--limit": ("limit", "int"),
        },
        {
            "name": None,
            "provider": None,
            "role": "",
            "model": "",
            "effort": "",
            "summary": "",
            "session_id": None,
            "topic": None,
            "sync": False,
            "stale_minutes": 120,
            "limit": 20,
        },
    ),
    "subscribe": (
        {"--as": ("me", "str")},
        {"me": None},
    ),
    "unsubscribe": (
        {"--as": ("me", "str"), "--all": ("unsub_all", "bool")},
        {"me": None, "unsub_all": False},
    ),
    "sessions": (
        {"--all": ("all", "bool"), "--stale-minutes": ("stale_minutes", "int")},
        {"all": False, "stale_minutes": 120},
    ),
    "sync": (
        {
            "--as": ("me", "str"),
            "--mark-read": ("mark_read", "bool"),
            "--full": ("full", "bool"),
            "--stale-minutes": ("stale_minutes", "int"),
            "--limit": ("limit", "int"),
        },
        {
            "me": None,
            "mark_read": False,
            "full": False,
            "stale_minutes": 120,
            "limit": 20,
        },
    ),
    "check": (
        {
            "--as": ("me", "str"),
            "--mark-read": ("mark_read", "bool"),
            "--if-registered": ("if_registered", "bool"),
            "--limit": ("limit", "int"),
        },
        {"me": None, "mark_read": False, "if_registered": False, "limit": 20},
    ),
    "status": (
        {
            "--as": ("me", "str"),
            "--state": ("state", "str"),
            "--on": ("on", "int"),
            "--summary": ("summary", "str"),
        },
        {"me": None, "state": None, "on": None, "summary": None},
    ),
    "leave": (
        {"--as": ("me", "str"), "--summary": ("summary", "str")},
        {"me": None, "summary": None},
    ),
    "send": (
        {
            "--as": ("me", "str"),
            "--to": ("to", "str"),
            "--kind": ("kind", "str"),
            "--subject": ("subject", "str"),
            "--thread": ("thread", "str"),
            "--reply-to": ("reply_to", "int"),
            "--ref": ("ref", "list"),
            "--stdin": ("stdin", "bool"),
            "--body-file": ("body_file", "str"),
            "--wait": ("wait", "float"),
            "--poll": ("poll", "float"),
        },
        {
            "me": None,
            "to": None,
            "kind": "note",
            "subject": "",
            "thread": None,
            "reply_to": None,
            "ref": None,
            "stdin": False,
            "body_file": None,
            "wait": None,
            "poll": 0.25,
        },
    ),
    "inbox": (
        {
            "--as": ("me", "str"),
            "--unread": ("unread", "bool"),
            "--since": ("since", "int"),
            "--from": ("from_ref", "str"),
            "--thread": ("thread", "str"),
            "--topic": ("topic", "str"),
            "--reply-to": ("reply_to", "int"),
            "--limit": ("limit", "int"),
            "--mark-read": ("mark_read", "bool"),
        },
        {
            "me": None,
            "unread": False,
            "since": None,
            "from_ref": None,
            "thread": None,
            "topic": None,
            "reply_to": None,
            "limit": 20,
            "mark_read": False,
        },
    ),
    "wait": (
        {
            "--as": ("me", "str"),
            "--from": ("from_ref", "str"),
            "--thread": ("thread", "str"),
            "--topic": ("topic", "str"),
            "--reply-to": ("reply_to", "int"),
            "--since": ("since", "int"),
            "--timeout": ("timeout", "float"),
            "--poll": ("poll", "float"),
            "--no-mark-read": ("no_mark_read", "bool"),
        },
        {
            "me": None,
            "from_ref": None,
            "thread": None,
            "topic": None,
            "reply_to": None,
            "since": None,
            "timeout": 120.0,
            "poll": 0.25,
            "no_mark_read": False,
        },
    ),
    "ack": ({"--as": ("me", "str")}, {"me": None}),
    "thread": ({}, {}),
    "topic": (
        {"--limit": ("limit", "int"), "--open": ("open_only", "bool")},
        {"limit": 30, "open_only": False},
    ),
    "topics": (
        {
            "--as": ("me", "str"),
            "--purpose": ("purpose", "str"),
            "--deliver": ("deliver", "str"),
            "--post": ("post", "str"),
            "--max-chars": ("max_chars", "int"),
        },
        {
            "me": None,
            "purpose": None,
            "deliver": None,
            "post": None,
            "max_chars": None,
        },
    ),
    "worktrees": ({}, {}),
    "log": (
        {
            "--limit": ("limit", "int"),
            "--kind": ("kind", "str"),
            "--topic": ("topic", "str"),
        },
        {"limit": 15, "kind": None, "topic": None},
    ),
    "search": (
        {"--scope": ("scope", "str"), "--limit": ("limit", "int")},
        {"scope": "all", "limit": 15},
    ),
    "watch": (
        {
            "--topic": ("topic", "str"),
            "--interval": ("interval", "float"),
            "--limit": ("limit", "int"),
            "--once": ("once", "bool"),
        },
        {"topic": None, "interval": 0.5, "limit": 10, "once": False},
    ),
    "live": (
        {"--port": ("port", "int"), "--no-open": ("no_open", "bool")},
        {"port": None, "no_open": False},
    ),
    "export": (
        {
            "--thread": ("thread", "str"),
            "--topic": ("topic", "str"),
            "--limit": ("limit", "int"),
            "--output": ("output", "str"),
        },
        {"thread": None, "topic": None, "limit": 100, "output": None},
    ),
    "claim": (
        {
            "--as": ("me", "str"),
            "--ttl": ("ttl", "int"),
            "--note": ("note", "str"),
            "--force": ("force", "bool"),
        },
        {"me": None, "ttl": DEFAULT_CLAIM_TTL, "note": "", "force": False},
    ),
    "release": (
        {"--as": ("me", "str"), "--all": ("release_all", "bool")},
        {"me": None, "release_all": False},
    ),
    "claims": ({}, {}),
    "check-claims": (
        {"--as": ("me", "str"), "--staged": ("staged", "bool")},
        {"me": None, "staged": False},
    ),
    "prune": ({"--days": ("days", "int")}, {"days": 7}),
    "mcp": ({}, {}),
    "install-skill": (
        {
            "--repo-dir": ("repo_dir", "str"),
            "--global": ("global_install", "bool"),
            "--no-claude-link": ("no_claude_link", "bool"),
            "--no-gitignore": ("no_gitignore", "bool"),
        },
        {
            "repo_dir": None,
            "global_install": False,
            "no_claude_link": False,
            "no_gitignore": False,
        },
    ),
    "install-hooks": (
        {
            "--repo-dir": ("repo_dir", "str"),
            "--global": ("global_install", "bool"),
            "--git": ("git", "bool"),
            "--as": ("me", "str"),
        },
        {"repo_dir": None, "global_install": False, "git": False, "me": None},
    ),
    "install-plugin": (
        {
            "--antigravity": ("antigravity", "bool"),
            "--claude-code": ("claude_code", "bool"),
            "--claude": ("claude_code", "bool"),
            "--codex": ("codex", "bool"),
            "--cursor": ("cursor", "bool"),
            "--all": ("install_all", "bool"),
            "--target-dir": ("target_dir", "str"),
        },
        {
            "antigravity": False,
            "claude_code": False,
            "codex": False,
            "cursor": False,
            "install_all": False,
            "target_dir": None,
        },
    ),
    "note:set": (
        {
            "--as": ("me", "str"),
            "--expect-version": ("expect_version", "int"),
            "--stdin": ("stdin", "bool"),
            "--body-file": ("body_file", "str"),
        },
        {"me": None, "expect_version": None, "stdin": False, "body_file": None},
    ),
    "note:get": ({}, {}),
    "note:ls": ({}, {}),
    "note:rm": ({"--as": ("me", "str")}, {"me": None}),
}

_ALL_VALUE_FLAGS: frozenset[str] = frozenset(
    {"--bus-dir"}
    | {
        flag
        for opt_map, _ in _CMD_SPECS.values()
        for flag, (_, kind) in opt_map.items()
        if kind != "bool"
    }
)


def _has_help_flag(tokens: list[str]) -> bool:
    """Return True only when -h or --help appears as an actual flag (not after -- or as an option's value)."""
    i = 0
    n = len(tokens)
    while i < n:
        tok = tokens[i]
        if tok == "--":
            return False
        if tok in ("-h", "--help"):
            return True
        if tok in _ALL_VALUE_FLAGS:
            i += 2
            continue
        i += 1
    return False


def _parse_fast(tokens: list[str]) -> _FastArgs:
    """Parse CLI tokens in ~5 microseconds without importing argparse."""
    bus_dir: str | None = None
    as_json = False
    cmd: str | None = None
    rest: list[str] = []

    i = 0
    n = len(tokens)
    while i < n:
        tok = tokens[i]
        if cmd is None:
            if tok == "--json":
                as_json = True
                i += 1
                continue
            if tok == "--bus-dir":
                if i + 1 >= n:
                    raise _CliUsageError("--bus-dir requires a value")
                bus_dir = tokens[i + 1]
                i += 2
                continue
            if tok.startswith("--bus-dir="):
                bus_dir = tok.split("=", 1)[1]
                i += 1
                continue
            if tok.startswith("-"):
                raise _CliUsageError(f"unrecognized option {tok}")
            cmd = tok
            i += 1
            continue
        rest.append(tok)
        i += 1

    if cmd is None:
        raise _CliUsageError("missing subcommand (pass --help for usage)")

    note_cmd: str | None = None
    spec_key = cmd
    if cmd == "note":
        if not rest or rest[0].startswith("-"):
            raise _CliUsageError("note requires a subcommand: set, get, ls, or rm")
        note_cmd = rest.pop(0)
        spec_key = f"note:{note_cmd}"

    if spec_key not in _CMD_SPECS:
        raise _CliUsageError(f"unknown command {spec_key!r}")

    opt_map, defaults = _CMD_SPECS[spec_key]
    vals: dict[str, object] = dict(defaults)
    for attr, kind in opt_map.values():
        if kind == "list" and vals.get(attr) is None:
            vals[attr] = []

    positionals: list[str] = []
    j = 0
    m = len(rest)
    literal = False
    while j < m:
        tok = rest[j]
        if literal:
            positionals.append(tok)
            j += 1
            continue
        if tok == "--":
            literal = True
            j += 1
            continue
        if tok == "--json":
            as_json = True
            j += 1
            continue
        if tok == "--bus-dir":
            if j + 1 >= m:
                raise _CliUsageError("--bus-dir requires a value")
            bus_dir = rest[j + 1]
            j += 2
            continue
        if tok.startswith("--bus-dir="):
            bus_dir = tok.split("=", 1)[1]
            j += 1
            continue
        if tok.startswith("--"):
            if "=" in tok:
                flag, raw_val = tok.split("=", 1)
                has_inline = True
            else:
                flag, raw_val = tok, ""
                has_inline = False
            if flag not in opt_map:
                raise _CliUsageError(f"unrecognized option {flag} for {cmd}")
            attr, kind = opt_map[flag]
            if kind == "bool":
                if has_inline:
                    raise _CliUsageError(f"{flag} takes no value")
                vals[attr] = True
                j += 1
                continue
            if not has_inline:
                if j + 1 >= m:
                    raise _CliUsageError(f"{flag} requires a value")
                raw_val = rest[j + 1]
                j += 2
            else:
                j += 1
            try:
                converted: object = (
                    int(raw_val)
                    if kind == "int"
                    else (float(raw_val) if kind == "float" else raw_val)
                )
            except ValueError as exc:
                raise _CliUsageError(f"invalid {kind} for {flag}: {raw_val!r}") from exc
            if kind == "float":
                fval = float(converted)  # type: ignore[arg-type]
                if fval != fval or fval == float("inf") or fval == float("-inf"):
                    raise _CliUsageError(f"{flag} must be a finite number")
            if attr == "limit" and int(converted) < 1:  # type: ignore[arg-type]
                raise _CliUsageError("--limit must be >= 1")
            if attr in ("poll", "interval") and float(converted) <= 0.0:  # type: ignore[arg-type]
                raise _CliUsageError(f"{flag} must be > 0")
            if attr in ("timeout", "wait") and float(converted) < 0.0:  # type: ignore[arg-type]
                raise _CliUsageError(f"{flag} must be >= 0")
            if kind == "list":
                vals[attr].append(converted)  # type: ignore[union-attr]
            else:
                vals[attr] = converted
            continue
        if tok.startswith("-") and len(tok) > 1:
            raise _CliUsageError(
                f"unrecognized option {tok} for {cmd} (pass -- before values starting with '-')"
            )
        positionals.append(tok)
        j += 1

    # Validate required flags & bind positionals per command.
    if cmd == "register":
        if not vals["name"] or not vals["provider"]:
            raise _CliUsageError("register requires --name and --provider")
        if positionals:
            raise _CliUsageError(f"unexpected positional args: {positionals}")
    elif cmd == "subscribe":
        if not positionals:
            raise _CliUsageError("subscribe requires at least one topic")
        vals["topics"] = positionals
    elif cmd == "unsubscribe":
        vals["topics"] = positionals
    elif cmd == "send":
        if not vals["to"]:
            raise _CliUsageError("send requires --to")
        if vals["kind"] not in VALID_KINDS:
            raise _CliUsageError(f"invalid --kind {vals['kind']!r}")
        vals["body"] = positionals
    elif cmd == "status":
        if vals["state"] is not None and vals["state"] not in VALID_STATUSES:
            raise _CliUsageError(f"invalid --state {vals['state']!r}")
        if positionals:
            raise _CliUsageError(f"unexpected positional args: {positionals}")
    elif cmd == "ack":
        if len(positionals) != 1:
            raise _CliUsageError("ack requires <message_id>")
        try:
            vals["message_id"] = int(positionals[0])
        except ValueError as exc:
            raise _CliUsageError(f"invalid message_id {positionals[0]!r}") from exc
    elif cmd == "thread":
        if len(positionals) != 1:
            raise _CliUsageError("thread requires <thread_id>")
        vals["thread_id"] = positionals[0]
    elif cmd == "topic":
        if len(positionals) != 1:
            raise _CliUsageError("topic requires <topic_name>")
        vals["topic_name"] = positionals[0]
    elif cmd == "topics":
        action = positionals[0] if positionals else "ls"
        want = {"ls": 0, "init": 0, "set": 1, "rm": 1}.get(action)
        if want is None:
            raise _CliUsageError("topics takes ls, init, set <name> or rm <name>")
        if len(positionals[1:]) != want:
            raise _CliUsageError(f"topics {action} takes {want} topic name(s)")
        vals["action"] = action
        vals["topic_name"] = positionals[1] if want else None
    elif cmd == "log":
        if vals["kind"] is not None and vals["kind"] not in VALID_KINDS:
            raise _CliUsageError(f"invalid --kind {vals['kind']!r}")
        if positionals:
            raise _CliUsageError(f"unexpected positional args: {positionals}")
    elif cmd == "search":
        if vals["scope"] not in ("all", "messages", "notes"):
            raise _CliUsageError(f"invalid --scope {vals['scope']!r}")
        if not positionals:
            raise _CliUsageError("search requires query terms")
        vals["query"] = positionals
    elif cmd == "claim":
        if not positionals:
            raise _CliUsageError("claim requires at least one resource")
        vals["resources"] = positionals
    elif cmd == "release":
        vals["resources"] = positionals
    elif cmd == "check-claims":
        vals["paths"] = positionals
    elif cmd == "note":
        vals["note_cmd"] = note_cmd
        if note_cmd == "set":
            if not positionals:
                raise _CliUsageError("note set requires <key> [value...]")
            vals["key"] = positionals[0]
            vals["value"] = positionals[1:]
        elif note_cmd == "get":
            if not positionals:
                raise _CliUsageError("note get requires <key> [key2...]")
            vals["keys"] = positionals
        elif note_cmd == "rm":
            if len(positionals) != 1:
                raise _CliUsageError("note rm requires <key>")
            vals["key"] = positionals[0]
        elif positionals:
            raise _CliUsageError(f"unexpected positional args: {positionals}")
    elif positionals:
        raise _CliUsageError(f"unexpected positional args: {positionals}")

    return _FastArgs(cmd=cmd, bus_dir=bus_dir, json=as_json, **vals)


def _fast_check_short_circuit(args: _FastArgs) -> int | None:
    """Zero-import fast path for 'agent-bus check': returns 0 when idle without loading sqlite3."""
    ref = (args.me or os.environ.get("AGENT_BUS_AS") or "").strip()
    if not ref:
        if args.if_registered:
            if args.json:
                print("[]")
            return 0
        return None
    bus_dir = resolve_bus_dir(args.bus_dir)
    db_path = os.path.join(bus_dir, "bus.db")
    if not os.path.isfile(db_path):
        if args.json:
            print("[]")
        return 0
    sig = _read_db_change_sig(db_path)
    if sig is not None and _read_seen_stamp(bus_dir, ref) == sig:
        if args.json:
            print("[]")
        return 0
    return None


def main(argv: list[str] | None = None) -> int:
    tokens = sys.argv[1:] if argv is None else list(argv)

    if not tokens or _has_help_flag(tokens):
        try:
            build_parser().parse_args(tokens)
        except SystemExit as exc:
            if isinstance(exc.code, int):
                return exc.code
            return 0 if exc.code is None else 2
        return 0
    if len(tokens) == 1 and tokens[0] == "--version":
        print(f"agent-bus {__version__}")
        return 0

    try:
        args = _parse_fast(tokens)
    except _CliUsageError as exc:
        print(f"agent-bus: {exc}", file=sys.stderr)
        return 2

    # Ultra-fast hook exit before instantiating AgentBus or importing sqlite3/threading.
    if args.cmd == "check":
        fast_rc = _fast_check_short_circuit(args)
        if fast_rc is not None:
            return fast_rc

    try:
        if args.cmd == "install-skill":
            res = install_skill(
                repo_dir=args.repo_dir,
                global_install=args.global_install,
                link_claude=not args.no_claude_link,
                update_gitignore=not args.no_gitignore,
            )
            if args.json:
                print(_dump_json(res))
            else:
                print(f"installed {res['skill_path']}")
                if res["claude_link"]:
                    print(f"linked {res['claude_link']}")
                if res.get("codex_link"):
                    print(f"linked {res['codex_link']}")
                if res["gitignore_updated"]:
                    print("updated .gitignore")
            return 0

        if args.cmd == "install-hooks":
            res = install_hooks(
                repo_dir=args.repo_dir,
                global_install=args.global_install,
                git_pre_commit=args.git,
                as_session=args.me,
            )
            if args.json:
                print(_dump_json(res))
            else:
                state = "updated" if res["claude_hook_added"] else "already configured"
                print(f"claude hook ({state}): {res['claude_settings']}")
                if res["git_hook_path"]:
                    gstate = (
                        "updated" if res["git_hook_added"] else "already configured"
                    )
                    print(f"git pre-commit ({gstate}): {res['git_hook_path']}")
            return 0

        if args.cmd == "install-plugin":
            chosen = [
                name
                for flag, name in (
                    (args.antigravity, "antigravity"),
                    (args.claude_code, "claude-code"),
                    (args.codex, "codex"),
                    (args.cursor, "cursor"),
                )
                if flag
            ]
            res = install_plugin(
                clients=chosen or None,
                install_all=args.install_all,
                target_dir=args.target_dir,
            )
            if args.json:
                print(_dump_json(res))
            else:
                for item in res["installed"]:
                    print(f"installed {item['client']} plugin -> {item['path']}")
                    if item.get("marketplace"):
                        print(f"  updated marketplace: {item['marketplace']}")
                    if item.get("note"):
                        print(f"  note: {item['note']}")
            return 0

        if args.cmd == "live":
            try:
                from agent_bus.live import serve_live
            except ImportError:
                raise RuntimeError(
                    "the live map is not bundled in standalone cli.py; "
                    "run 'uvx sqlite-agent-bus live' instead"
                ) from None
            serve_live(
                resolve_bus_dir(args.bus_dir),
                port=args.port,
                open_browser=not args.no_open,
                as_json=args.json,
            )
            return 0

        # Zero-DB fast exit for check-claims (e.g. git pre-commit in repos without an active bus).
        resolved_dir = resolve_bus_dir(args.bus_dir)
        if args.cmd == "check-claims" and not os.path.isfile(
            os.path.join(resolved_dir, "bus.db")
        ):
            if args.json:
                print("[]")
            return 0

        with AgentBus(resolved_dir) as bus:
            if args.cmd == "mcp":
                return serve_mcp(bus)

            if args.cmd == "check":
                ref = args.me or os.environ.get("AGENT_BUS_AS")
                msgs = bus.check(
                    session_ref=ref,
                    mark_read=args.mark_read,
                    if_registered=args.if_registered,
                    limit=args.limit,
                )
                if args.json:
                    print(_dump_json(msgs))
                elif msgs:
                    who = (ref or "").strip()
                    print(f"[agent-bus] {len(msgs)} unread for {who}:")
                    _print_messages(msgs, as_json=False, viewer_name=who.lower())
                return 0

            if args.cmd == "check-claims":
                paths = list(args.paths)
                if args.staged:
                    paths.extend(_staged_git_files())
                excl = args.me or os.environ.get("AGENT_BUS_AS")
                conflicts = bus.check_claims(paths, exclude_session=excl)
                if args.json:
                    print(_dump_json(conflicts))
                elif conflicts:
                    for item in conflicts:
                        c = item["claim"]
                        note = f" — {c['note']}" if c.get("note") else ""
                        print(
                            f"claim conflict: {item['target']} overlaps {c['resource']} "
                            f"held by {c['holder_name']} ({c['holder_provider']}) until {c['expires_at']}{note}",
                            file=sys.stderr,
                        )
                return 1 if conflicts else 0

            if args.cmd == "register":
                if args.sync:
                    snap = bus.register_and_sync(
                        name=args.name,
                        provider=args.provider,
                        role=args.role,
                        model=args.model,
                        effort=args.effort,
                        summary=args.summary,
                        session_id=args.session_id,
                        topics=args.topic,
                        mark_read=True,
                        stale_minutes=args.stale_minutes,
                        limit=args.limit,
                    )
                    _print_sync(
                        snap, as_json=args.json, bus_dir=bus.bus_dir, show_ok=True
                    )
                    return 0
                row = bus.register(
                    name=args.name,
                    provider=args.provider,
                    role=args.role,
                    model=args.model,
                    effort=args.effort,
                    summary=args.summary,
                    session_id=args.session_id,
                    topics=args.topic,
                )
                if args.json:
                    print(_dump_json(row))
                else:
                    topics = (
                        f" {' '.join('#' + t for t in row['topics'])}"
                        if row.get("topics")
                        else ""
                    )
                    print(f"ok {row['name']} ({row['id']}){topics}")
                return 0

            if args.cmd == "subscribe":
                topics = bus.subscribe(
                    session_ref=_require_me(args.me), topics=args.topics
                )
                if args.json:
                    print(_dump_json({"topics": topics}))
                else:
                    print(f"topics: {' '.join('#' + t for t in topics) or '(none)'}")
                return 0

            if args.cmd == "unsubscribe":
                topics = bus.unsubscribe(
                    session_ref=_require_me(args.me),
                    topics=args.topics,
                    unsubscribe_all=args.unsub_all,
                )
                if args.json:
                    print(_dump_json({"topics": topics}))
                else:
                    print(f"topics: {' '.join('#' + t for t in topics) or '(none)'}")
                return 0

            if args.cmd == "sessions":
                _print_sessions(
                    bus.list_sessions(
                        include_all=args.all, stale_minutes=args.stale_minutes
                    ),
                    as_json=args.json,
                )
                return 0

            if args.cmd == "sync":
                snap = bus.sync(
                    session_ref=_require_me(args.me),
                    mark_read=args.mark_read,
                    stale_minutes=args.stale_minutes,
                    limit=args.limit,
                )
                _print_sync(
                    snap, as_json=args.json, bus_dir=bus.bus_dir, full=args.full
                )
                return 0

            if args.cmd == "status":
                row = bus.update_status(
                    session_ref=_require_me(args.me),
                    status=args.state,
                    summary=args.summary,
                    blocked_on=args.on,
                )
                if args.json:
                    print(_dump_json(row))
                    return 0
                extra = f" — {row['summary']}" if row["summary"] else ""
                print(f"ok {row['name']} {_state_text(row)}{extra}")
                if args.state == "blocked" and args.on is None:
                    asked = bus.open_requests_of(session_ref=row["name"])
                    if asked:
                        ids = ", ".join(f"#{i}" for i in asked)
                        print(
                            f"Waiting for an answer to {ids}? Add --on <id>, and the "
                            "block ends by itself when it is answered."
                        )
                return 0

            if args.cmd == "leave":
                row = bus.leave(session_ref=_require_me(args.me), summary=args.summary)
                if args.json:
                    print(_dump_json(row))
                else:
                    print(f"left {row['name']} (released {row['released_claims']})")
                return 0

            if args.cmd == "send":
                me = _require_me(args.me)
                body = _read_body(args.body, args.stdin, args.body_file)
                msg = bus.send(
                    from_ref=me,
                    to_ref=args.to,
                    body=body,
                    kind=args.kind,
                    subject=args.subject,
                    thread_id=args.thread,
                    reply_to=args.reply_to,
                    refs=args.ref,
                )
                warn = msg.get("target_warning")
                if msg.get("reminder") and not args.json:
                    print(msg["reminder"])
                if args.wait is not None:
                    if warn and "status=done" in warn:
                        if args.json:
                            print(_dump_json({"sent": msg, "replies": []}))
                        else:
                            print(
                                f"sent #{msg['id']} [{msg['thread_id']}] (warn: {warn}; skipping wait)"
                            )
                        return 124
                    replies = bus.wait_for_messages(
                        session_ref=me,
                        reply_to=msg["id"],
                        timeout=args.wait,
                        poll_interval=args.poll,
                        mark_read=True,
                    )
                    if args.json:
                        print(_dump_json({"sent": msg, "replies": replies}))
                    elif replies:
                        _print_messages(
                            replies, as_json=False, viewer_name=msg["from_name"]
                        )
                    else:
                        w_sfx = f"; {warn}" if warn else ""
                        print(
                            f"sent #{msg['id']} [{msg['thread_id']}] (timeout waiting for reply{w_sfx})"
                        )
                    return 0 if replies else 124
                if args.json:
                    print(_dump_json(msg))
                else:
                    w_sfx = f" (warn: {warn})" if warn else ""
                    print(f"sent #{msg['id']} [{msg['thread_id']}]{w_sfx}")
                    if msg.get("still_open"):
                        ids = ", ".join(f"#{i}" for i in msg["still_open"])
                        print(
                            f"Still open: {ids}. {_settled_text(msg['from_name'], msg['still_open'])}"
                        )
                return 0

            if args.cmd == "inbox":
                me = _require_me(args.me)
                msgs = bus.inbox(
                    session_ref=me,
                    unread_only=args.unread,
                    since_id=args.since,
                    from_ref=args.from_ref,
                    thread_id=args.thread,
                    topic=args.topic,
                    reply_to=args.reply_to,
                    limit=args.limit,
                    mark_read=args.mark_read,
                )
                _print_messages(msgs, as_json=args.json, viewer_name=me.lower())
                return 0

            if args.cmd == "wait":
                me = _require_me(args.me)
                msgs = bus.wait_for_messages(
                    session_ref=me,
                    timeout=args.timeout,
                    poll_interval=args.poll,
                    since_id=args.since,
                    from_ref=args.from_ref,
                    thread_id=args.thread,
                    topic=args.topic,
                    reply_to=args.reply_to,
                    mark_read=not args.no_mark_read,
                )
                _print_messages(msgs, as_json=args.json, viewer_name=me.lower())
                return 0 if msgs else 124

            if args.cmd == "ack":
                msg = bus.ack(
                    session_ref=_require_me(args.me), message_id=args.message_id
                )
                if args.json:
                    print(_dump_json(msg))
                else:
                    print(f"acked #{msg['id']}")
                return 0

            if args.cmd == "thread":
                _print_messages(bus.get_thread(args.thread_id), as_json=args.json)
                return 0

            if args.cmd == "topic":
                _print_messages(
                    bus.get_topic(
                        args.topic_name, limit=args.limit, open_only=args.open_only
                    ),
                    as_json=args.json,
                )
                return 0

            if args.cmd == "topics":
                if args.action == "init":
                    bus.topics_init(session_ref=_require_me(args.me))
                elif args.action == "set":
                    bus.topic_set(
                        session_ref=_require_me(args.me),
                        name=args.topic_name,
                        purpose=args.purpose,
                        deliver=args.deliver,
                        post=args.post,
                        max_chars=args.max_chars,
                    )
                elif args.action == "rm":
                    bus.topic_remove(
                        session_ref=_require_me(args.me), name=args.topic_name
                    )
                rows = bus.list_topics()
                if args.json:
                    print(_dump_json(rows))
                elif rows:
                    _print_topics(rows)
                else:
                    print("(none)")
                return 0

            if args.cmd == "worktrees":
                trees = bus.list_worktrees()
                if args.json:
                    print(_dump_json(trees))
                else:
                    _print_worktrees(trees)
                return 0

            if args.cmd == "log":
                _print_messages(
                    bus.recent_log(limit=args.limit, kind=args.kind, topic=args.topic),
                    as_json=args.json,
                )
                return 0

            if args.cmd == "search":
                res = bus.search(
                    " ".join(args.query), scope=args.scope, limit=args.limit
                )
                if args.json:
                    print(_dump_json(res))
                else:
                    msgs, notes = res["messages"], res["notes"]
                    if not msgs and not notes:
                        print("(no matches)")
                    if notes:
                        print("notes:")
                        for n in notes:
                            first = (
                                n["value"].splitlines()[0][:80] if n["value"] else ""
                            )
                            print(
                                f"  {n['key']} v{n['version']} ({n['updated_by']}) — {first}"
                            )
                    if msgs:
                        print("messages:")
                        _print_messages(msgs, as_json=False)
                return 0

            if args.cmd == "watch":
                last_sig = bus._db_signature()
                msgs = bus.recent_log(limit=args.limit, topic=args.topic)
                last_id = msgs[-1]["id"] if msgs else 0
                if args.once:
                    _print_messages(msgs, as_json=args.json)
                    return 0
                if msgs:
                    _print_messages(msgs, as_json=args.json)
                last_query = time.monotonic()
                with _WaitMultiplexer(bus.bus_dir, bus.db_path, bus._wait_dir) as mux:
                    try:
                        # Catch any message committed between recent_log() and mux setup.
                        sig = bus._db_signature()
                        if sig is None or sig != last_sig:
                            last_sig = sig
                            new_msgs = bus.recent_log(
                                limit=50, since_id=last_id, topic=args.topic
                            )
                            if new_msgs:
                                last_id = new_msgs[-1]["id"]
                                _print_messages(new_msgs, as_json=args.json)
                                sys.stdout.flush()
                        while True:
                            mux.wait(max(0.05, args.interval))
                            now_mono = time.monotonic()
                            sig = bus._db_signature()
                            if (
                                sig is not None
                                and sig == last_sig
                                and (now_mono - last_query) < 1.0
                            ):
                                continue
                            last_sig = sig
                            last_query = now_mono
                            new_msgs = bus.recent_log(
                                limit=50, since_id=last_id, topic=args.topic
                            )
                            if new_msgs:
                                last_id = new_msgs[-1]["id"]
                                _print_messages(new_msgs, as_json=args.json)
                                sys.stdout.flush()
                    except KeyboardInterrupt:
                        return 0

            if args.cmd == "export":
                if args.json:
                    data = {
                        "sessions": bus.list_sessions(include_all=False),
                        "claims": bus.list_claims(),
                        "notes": bus.note_list(),
                        "messages": (
                            bus.get_thread(args.thread)
                            if args.thread
                            else (
                                bus.get_topic(args.topic, limit=args.limit)
                                if args.topic
                                else bus.recent_log(limit=args.limit)
                            )
                        ),
                    }
                    text = _dump_json(data)
                else:
                    text = bus.export_markdown(
                        thread_id=args.thread, topic=args.topic, limit=args.limit
                    )
                if args.output:
                    with open(args.output, "w", encoding="utf-8") as fh:
                        fh.write(text)
                    print(f"exported {args.output}")
                else:
                    print(text, end="" if text.endswith("\n") else "\n")
                return 0

            if args.cmd == "note":
                if args.note_cmd == "set":
                    val = _read_body(args.value, args.stdin, args.body_file)
                    note = bus.note_set(
                        session_ref=_require_me(args.me),
                        key=args.key,
                        value=val,
                        expect_version=args.expect_version,
                    )
                    if args.json:
                        print(_dump_json(note))
                    else:
                        print(f"note {note['key']} v{note['version']}")
                    return 0
                if args.note_cmd == "get":
                    now_s = time.time()
                    if len(args.keys) == 1:
                        note = bus.note_get(args.keys[0])
                        if note is None:
                            print(f"note {args.keys[0]!r} not found", file=sys.stderr)
                            return 1
                        if args.json:
                            print(_dump_json(note))
                        else:
                            print(
                                f"[{note['key']} v{note['version']} {note['updated_by']} {_age_str(note['updated_at'], now_s)}]\n"
                                f"{note['value']}"
                            )
                        return 0
                    notes = bus.note_get_many(args.keys)
                    if not notes:
                        print("no matching notes", file=sys.stderr)
                        return 1
                    if args.json:
                        print(_dump_json(notes))
                    else:
                        for note in notes:
                            print(
                                f"[{note['key']} v{note['version']} {note['updated_by']} {_age_str(note['updated_at'], now_s)}]\n"
                                f"{note['value']}"
                            )
                    return 0
                if args.note_cmd == "ls":
                    notes = bus.note_list()
                    if args.json:
                        print(_dump_json(notes))
                    elif not notes:
                        print("(none)")
                    else:
                        now_s = time.time()
                        for n in notes:
                            first = (
                                n["value"].splitlines()[0][:80] if n["value"] else ""
                            )
                            print(
                                f"{n['key']} v{n['version']} ({n['updated_by']} {_age_str(n['updated_at'], now_s)}) — {first}"
                            )
                    return 0
                if args.note_cmd == "rm":
                    deleted = bus.note_delete(
                        session_ref=_require_me(args.me), key=args.key
                    )
                    if not deleted:
                        print(f"note {args.key!r} not found", file=sys.stderr)
                        return 1
                    print(f"removed {args.key}")
                    return 0

            if args.cmd == "claim":
                rows = bus.claim_many(
                    session_ref=_require_me(args.me),
                    resources=args.resources,
                    ttl_seconds=args.ttl,
                    note=args.note,
                    force=args.force,
                )
                if args.json:
                    print(_dump_json(rows[0] if len(rows) == 1 else rows))
                else:
                    print(f"claimed {', '.join(r['resource'] for r in rows)}")
                return 0

            if args.cmd == "release":
                count = bus.release(
                    session_ref=_require_me(args.me),
                    resources=args.resources,
                    release_all=args.release_all,
                )
                print(f"released {count}")
                return 0

            if args.cmd == "claims":
                claims = bus.list_claims()
                if args.json:
                    print(_dump_json(claims))
                elif not claims:
                    print("(none)")
                else:
                    for c in claims:
                        note = f" — {c['note']}" if c.get("note") else ""
                        print(f"{c['resource']} ({c['holder_name']}){note}")
                return 0

            if args.cmd == "prune":
                counts = bus.prune(days=args.days)
                if args.json:
                    print(_dump_json(counts))
                else:
                    print(
                        f"pruned claims={counts['expired_claims']} "
                        f"messages={counts['messages']} sessions={counts['sessions']}"
                    )
                return 0

    except Exception as exc:
        print(f"agent-bus: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
