#!/usr/bin/env -S python3 -S
"""Cross-agent communication and coordination ledger backed by SQLite.

Shared across coding assistants (Claude Code, Antigravity, Codex, Cursor, etc.),
git worktrees, and both sides of host / container bind mounts.

Storage:
  - Defaults to ``<main-checkout>/.agent-bus/bus.db`` (gitignored), resolved
    through ``AGENT_BUS_DIR`` or pure-Python ``.git`` / ``commondir`` traversal
    (no git subprocesses).
  - Uses SQLite rollback journaling (``journal_mode=DELETE``) with
    ``BEGIN IMMEDIATE`` and busy retries rather than WAL: WAL's ``-shm`` mmap
    is not coherent across macOS host / Docker VirtioFS mounts, whereas DELETE
    journaling stays safe from both sides simultaneously.
"""

from __future__ import annotations

import argparse
import json
import os
import posixpath
import re
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

__version__ = "0.2.0"

UTC = timezone.utc

NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,47}$")
TOPIC_RE = re.compile(r"^[a-z0-9][a-z0-9._/-]{0,47}$")
SCHEME_RE = re.compile(r"^([a-z][a-z0-9_-]*):(.*)$")
VALID_STATUSES = ("active", "idle", "blocked", "done")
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
BUSY_RETRIES = 25
SCHEMA_VERSION = 2
HEARTBEAT_SKIP_SECONDS = 30.0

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
        heartbeat_at TEXT NOT NULL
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
)

VISIBILITY_SQL = """
(
    m.to_session = ?
    OR (m.to_session IS NULL AND m.topic = '')
    OR (m.topic != '' AND EXISTS (
        SELECT 1 FROM subscriptions sub
        WHERE sub.session_id = ? AND sub.topic = m.topic
    ))
)
"""


def _now() -> datetime:
    return datetime.now(UTC)


def _iso(dt: datetime | None = None) -> str:
    return (dt or _now()).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _parse_iso(ts: str) -> datetime:
    return datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC)


def _age_str(ts: str) -> str:
    try:
        secs = max(0, int((_now() - _parse_iso(ts)).total_seconds()))
    except ValueError:
        return "?"
    if secs < 60:
        return f"{secs}s"
    if secs < 3600:
        return f"{secs // 60}m"
    if secs < 86400:
        return f"{secs // 3600}h"
    return f"{secs // 86400}d"


def _token_hex(nbytes: int = 4) -> str:
    return os.urandom(nbytes).hex()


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
    if os.path.exists("/workspace/.git"):
        return "/workspace/.agent-bus"
    return os.path.join(os.getcwd(), ".agent-bus")


def _git_branch() -> str:
    git_dir, _ = _find_git_dirs()
    if not git_dir:
        return ""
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


def _validate_name(name: str) -> str:
    cleaned = name.strip().lower()
    if not NAME_RE.match(cleaned) or cleaned == "all":
        raise ValueError(
            f"invalid session name {name!r}: use 1-48 chars [a-z0-9_-] starting with [a-z0-9], not 'all'"
        )
    return cleaned


def _validate_topic(raw: str) -> str:
    cleaned = raw.strip().lower()
    if cleaned.startswith("#"):
        cleaned = cleaned[1:]
    elif cleaned.startswith("topic:"):
        cleaned = cleaned[6:]
    if not TOPIC_RE.match(cleaned):
        raise ValueError(
            f"invalid topic {raw!r}: use 1-48 chars [a-z0-9._/-] starting with [a-z0-9]"
        )
    return cleaned


def _parse_topic_target(to_ref: str) -> str | None:
    cleaned = to_ref.strip()
    if cleaned.startswith("#") or cleaned.lower().startswith("topic:"):
        return _validate_topic(cleaned)
    return None


def _has_glob(val: str) -> bool:
    return any(ch in val for ch in ("*", "?", "["))


def _glob_to_regex(pattern: str) -> re.Pattern[str]:
    out: list[str] = ["^"]
    i = 0
    n = len(pattern)
    while i < n:
        ch = pattern[i]
        if ch == "*":
            if i + 1 < n and pattern[i + 1] == "*":
                if i + 2 < n and pattern[i + 2] == "/":
                    out.append("(?:.+/)?")
                    i += 3
                    continue
                out.append(".*")
                i += 2
                continue
            out.append("[^/]*")
        elif ch == "?":
            out.append("[^/]")
        elif ch == "[":
            end = pattern.find("]", i + 1)
            if end != -1:
                out.append(pattern[i : end + 1])
                i = end + 1
                continue
            out.append(re.escape(ch))
        else:
            out.append(re.escape(ch))
        i += 1
    out.append("$")
    return re.compile("".join(out))


def _norm_file_val(raw: str) -> str:
    val = raw.strip().replace("\\", "/")
    while val.startswith("./"):
        val = val[2:]
    val = val.rstrip("/")
    if not val:
        return "."
    if _has_glob(val):
        return val
    return posixpath.normpath(val)


def _split_resource(res: str) -> tuple[str, str]:
    cleaned = res.strip()
    m = SCHEME_RE.match(cleaned)
    if m:
        scheme, rest = m.group(1).lower(), m.group(2).strip()
        if scheme == "file":
            return "file", _norm_file_val(rest)
        return scheme, rest
    return "file", _norm_file_val(cleaned)


def _static_dir_prefix(pattern: str) -> str:
    parts: list[str] = []
    for seg in pattern.split("/"):
        if _has_glob(seg):
            break
        parts.append(seg)
    return "/".join(parts)


def resources_overlap(res_a: str, res_b: str) -> bool:
    """Return True if two resource claims conflict (exact, directory prefix, or glob)."""
    kind_a, val_a = _split_resource(res_a)
    kind_b, val_b = _split_resource(res_b)
    if kind_a != kind_b:
        return False
    if val_a == val_b:
        return True
    glob_a = _has_glob(val_a)
    glob_b = _has_glob(val_b)
    if glob_a and _glob_to_regex(val_a).match(val_b):
        return True
    if glob_b and _glob_to_regex(val_b).match(val_a):
        return True
    if kind_a == "file":
        if not glob_a and not glob_b:
            if val_a == "." or val_b == ".":
                return True
            return val_a.startswith(val_b + "/") or val_b.startswith(val_a + "/")
        # Directory claim vs glob inside that directory (e.g. "src/api" vs "src/api/*.py").
        if glob_a and not glob_b:
            pref = _static_dir_prefix(val_a)
            if val_b == "." or pref == val_b or pref.startswith(val_b + "/"):
                return True
            if _glob_to_regex(val_a).match(val_b + "/_probe"):
                return True
        if glob_b and not glob_a:
            pref = _static_dir_prefix(val_b)
            if val_a == "." or pref == val_a or pref.startswith(val_a + "/"):
                return True
            if _glob_to_regex(val_b).match(val_a + "/_probe"):
                return True
        if glob_a and glob_b:
            pa, pb = _static_dir_prefix(val_a), _static_dir_prefix(val_b)
            if (
                not pa
                or not pb
                or pa == pb
                or pa.startswith(pb + "/")
                or pb.startswith(pa + "/")
            ):
                return True
    return False


def _dump_json(obj: object) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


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
    raise FileNotFoundError(
        "bundled SKILL.md not found (reinstall sqlite-agent-bus or copy skills/agent-bus/SKILL.md)"
    )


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
) -> dict:
    """Install passive wake-up hooks (.claude/settings.json) and optional git pre-commit guard."""
    if global_install:
        root = os.path.expanduser("~")
        git_dir = None
    elif repo_dir:
        root = os.path.abspath(os.path.expanduser(repo_dir))
        git_dir, _ = _find_git_dirs(root)
    else:
        git_dir, common_git = _find_git_dirs()
        root = os.path.dirname(common_git) if common_git else os.getcwd()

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

    hooks = settings.setdefault("hooks", {})
    hook_cmd = "agent-bus check --mark-read --if-registered"
    claude_added = False
    for event in ("UserPromptSubmit",):
        entries = hooks.setdefault(event, [])
        already = False
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            for h in entry.get("hooks", []):
                if isinstance(h, dict) and "agent-bus check" in str(
                    h.get("command", "")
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
        target_git_dir = git_dir or os.path.join(root, ".git")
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


class AgentBus:
    """SQLite-backed coordination store with safe host/container concurrency."""

    def __init__(self, bus_dir: str | os.PathLike[str]) -> None:
        self.bus_dir = os.fspath(bus_dir)
        self.db_path = os.path.join(self.bus_dir, "bus.db")
        self._schema_ready = False

    def _connect(self) -> sqlite3.Connection:
        if not self._schema_ready:
            os.makedirs(self.bus_dir, exist_ok=True)
        conn = sqlite3.connect(
            self.db_path,
            timeout=15.0,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 15000")
        conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    def _ensure_schema(self, conn: sqlite3.Connection) -> None:
        if self._schema_ready:
            return
        ver = conn.execute("PRAGMA user_version").fetchone()[0]
        if ver >= SCHEMA_VERSION:
            self._schema_ready = True
            return
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        if str(mode).lower() != "delete":
            conn.execute("PRAGMA journal_mode = DELETE")
        conn.execute("BEGIN IMMEDIATE")
        try:
            cur_ver = conn.execute("PRAGMA user_version").fetchone()[0]
            if cur_ver < SCHEMA_VERSION:
                # Migrate existing v0.1.0 messages table before creating topic index.
                msg_cols = {
                    r["name"]
                    for r in conn.execute("PRAGMA table_info(messages)").fetchall()
                }
                if msg_cols and "topic" not in msg_cols:
                    conn.execute(
                        "ALTER TABLE messages ADD COLUMN topic TEXT NOT NULL DEFAULT ''"
                    )
                for stmt in SCHEMA_STATEMENTS:
                    conn.execute(stmt)
                conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        self._schema_ready = True

    def _run_write(self, fn):
        last_err: Exception | None = None
        for attempt in range(BUSY_RETRIES):
            conn: sqlite3.Connection | None = None
            try:
                conn = self._connect()
                self._ensure_schema(conn)
                conn.execute("BEGIN IMMEDIATE")
                result = fn(conn)
                conn.execute("COMMIT")
                return result
            except sqlite3.OperationalError as exc:
                if conn is not None:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                msg = str(exc).lower()
                if "locked" in msg or "busy" in msg:
                    last_err = exc
                    time.sleep(0.02 * (attempt + 1))
                    continue
                raise
            except Exception:
                if conn is not None:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                raise
            finally:
                if conn is not None:
                    conn.close()
        raise RuntimeError(f"agent-bus database stayed locked: {last_err}")

    def _run_read(self, fn):
        last_err: Exception | None = None
        for attempt in range(BUSY_RETRIES):
            conn: sqlite3.Connection | None = None
            try:
                conn = self._connect()
                self._ensure_schema(conn)
                return fn(conn)
            except sqlite3.OperationalError as exc:
                msg = str(exc).lower()
                if "locked" in msg or "busy" in msg:
                    last_err = exc
                    time.sleep(0.02 * (attempt + 1))
                    continue
                raise
            finally:
                if conn is not None:
                    conn.close()
        raise RuntimeError(f"agent-bus database stayed locked: {last_err}")

    def _db_signature(self) -> tuple[int, int] | None:
        try:
            st = os.stat(self.db_path)
            return (st.st_mtime_ns, st.st_size)
        except OSError:
            return None

    @staticmethod
    def _resolve_session(conn: sqlite3.Connection, ref: str) -> sqlite3.Row:
        key = ref.strip()
        row = conn.execute(
            "SELECT * FROM sessions WHERE id = ? OR name = ?",
            (key, key.lower()),
        ).fetchone()
        if row is None:
            raise KeyError(
                f"unknown session {ref!r} — register first or check 'sessions'"
            )
        return row

    @staticmethod
    def _hydrate_rows(rows: list[sqlite3.Row]) -> list[dict]:
        out: list[dict] = []
        for row in rows:
            d = dict(row)
            topic = d.get("topic") or ""
            if topic:
                d["to_name"] = f"#{topic}"
            else:
                d["to_name"] = d["to_name"] or "all"
            d["refs"] = json.loads(d.pop("refs_json") or "[]")
            out.append(d)
        return out

    @staticmethod
    def _session_topics_map(
        conn: sqlite3.Connection, session_ids: list[str]
    ) -> dict[str, list[str]]:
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
        conn: sqlite3.Connection,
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
    ) -> sqlite3.Row:
        clean_topics = [_validate_topic(t) for t in (topics or []) if t.strip()]
        existing = conn.execute(
            "SELECT * FROM sessions WHERE name = ?", (name,)
        ).fetchone()
        if existing is not None:
            sid = existing["id"]
            if session_id and session_id != sid:
                raise ValueError(f"session name {name!r} already belongs to id {sid!r}")
            conn.execute(
                """
                UPDATE sessions
                SET provider = ?, model = ?, role = ?, cwd = ?, branch = ?,
                    status = 'active', summary = ?, heartbeat_at = ?
                WHERE id = ?
                """,
                (
                    provider,
                    model.strip(),
                    role.strip(),
                    cwd,
                    branch,
                    summary.strip(),
                    now,
                    sid,
                ),
            )
        else:
            sid = (session_id or f"s-{_token_hex(4)}").strip()
            owner = conn.execute(
                "SELECT name FROM sessions WHERE id = ?", (sid,)
            ).fetchone()
            if owner is not None:
                raise ValueError(
                    f"session id {sid!r} already belongs to name {owner['name']!r}"
                )
            conn.execute(
                """
                INSERT INTO sessions (
                    id, name, provider, model, role, cwd, branch,
                    status, summary, last_seen_msg_id, created_at, heartbeat_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'active', ?, 0, ?, ?)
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
                    now,
                    now,
                ),
            )
        for topic in clean_topics:
            conn.execute(
                "INSERT OR IGNORE INTO subscriptions (session_id, topic, created_at) VALUES (?, ?, ?)",
                (sid, topic, now),
            )
        return conn.execute("SELECT * FROM sessions WHERE id = ?", (sid,)).fetchone()

    def register(
        self,
        *,
        name: str,
        provider: str,
        role: str = "",
        model: str = "",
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
        now = _iso()
        resolved_cwd = cwd if cwd is not None else os.getcwd()
        resolved_branch = branch if branch is not None else _git_branch()

        def _op(conn: sqlite3.Connection) -> dict:
            row = self._register_in_tx(
                conn,
                name=clean_name,
                provider=clean_provider,
                role=role,
                model=model,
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
        clean_name = _validate_name(name)
        clean_provider = provider.strip().lower()
        if not clean_provider:
            raise ValueError("provider is required")
        now_dt = _now()
        now = _iso(now_dt)
        cutoff = _iso(now_dt - timedelta(minutes=stale_minutes))
        resolved_cwd = cwd if cwd is not None else os.getcwd()
        resolved_branch = branch if branch is not None else _git_branch()

        def _op(conn: sqlite3.Connection) -> dict:
            me = self._register_in_tx(
                conn,
                name=clean_name,
                provider=clean_provider,
                role=role,
                model=model,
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

        def _op(conn: sqlite3.Connection) -> list[str]:
            me = self._resolve_session(conn, session_ref)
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

        def _op(conn: sqlite3.Connection) -> list[str]:
            me = self._resolve_session(conn, session_ref)
            if unsubscribe_all:
                conn.execute(
                    "DELETE FROM subscriptions WHERE session_id = ?", (me["id"],)
                )
            else:
                if not clean:
                    raise ValueError("pass topic(s) or --all")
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

    def update_status(
        self,
        *,
        session_ref: str,
        status: str | None = None,
        summary: str | None = None,
        branch: str | None = None,
    ) -> dict:
        if status is not None and status not in VALID_STATUSES:
            raise ValueError(f"invalid status {status!r}; choose from {VALID_STATUSES}")
        now = _iso()
        detected_branch = branch if branch is not None else _git_branch()

        def _op(conn: sqlite3.Connection) -> dict:
            row = self._resolve_session(conn, session_ref)
            new_status = status if status is not None else row["status"]
            new_summary = summary.strip() if summary is not None else row["summary"]
            new_branch = detected_branch or row["branch"]
            conn.execute(
                """
                UPDATE sessions
                SET status = ?, summary = ?, branch = ?, heartbeat_at = ?
                WHERE id = ?
                """,
                (new_status, new_summary, new_branch, now, row["id"]),
            )
            return dict(
                conn.execute(
                    "SELECT * FROM sessions WHERE id = ?", (row["id"],)
                ).fetchone()
            )

        return self._run_write(_op)

    def leave(self, *, session_ref: str, summary: str | None = None) -> dict:
        now = _iso()

        def _op(conn: sqlite3.Connection) -> dict:
            row = self._resolve_session(conn, session_ref)
            new_summary = summary.strip() if summary is not None else row["summary"]
            conn.execute(
                "UPDATE sessions SET status = 'done', summary = ?, heartbeat_at = ? WHERE id = ?",
                (new_summary, now, row["id"]),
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
        cutoff = _iso(_now() - timedelta(minutes=stale_minutes))

        def _op(conn: sqlite3.Connection) -> list[dict]:
            unread_subquery = """
                (SELECT COUNT(*)
                 FROM messages m
                 WHERE m.id > s.last_seen_msg_id
                   AND m.from_session != s.id
                   AND (
                       m.to_session = s.id
                       OR (m.to_session IS NULL AND m.topic = '')
                       OR (m.topic != '' AND EXISTS (
                           SELECT 1 FROM subscriptions sub
                           WHERE sub.session_id = s.id AND sub.topic = m.topic
                       ))
                   )
                ) AS unread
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
            out = [dict(r) for r in rows]
            tmap = self._session_topics_map(conn, [d["id"] for d in out])
            for d in out:
                d["topics"] = tmap.get(d["id"], [])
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
        now_dt = _now()
        now = _iso(now_dt)
        refs_json = _dump_json(refs or [])

        def _op(conn: sqlite3.Connection) -> dict:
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
            elif to_clean.lower() in ("all", "*"):
                target_name = "all"
            else:
                target = self._resolve_session(conn, to_clean)
                target_id = target["id"]
                target_name = target["name"]
                if target["status"] == "done":
                    target_warning = f"peer {target_name!r} has left (status=done)"
                else:
                    try:
                        age_s = (
                            now_dt - _parse_iso(target["heartbeat_at"])
                        ).total_seconds()
                        if age_s > STALE_WARN_SECONDS:
                            target_warning = f"peer {target_name!r} looks stale (last seen {_age_str(target['heartbeat_at'])} ago)"
                    except ValueError:
                        pass

            resolved_thread = thread_id.strip() if thread_id else ""
            if reply_to is not None:
                parent = conn.execute(
                    "SELECT id, thread_id, topic, from_session, to_session FROM messages WHERE id = ?",
                    (reply_to,),
                ).fetchone()
                if parent is None:
                    raise KeyError(f"reply_to message {reply_to} does not exist")
                if not resolved_thread:
                    resolved_thread = parent["thread_id"]
                if parent["from_session"] != sender["id"] and (
                    parent["to_session"] is None or parent["to_session"] == sender["id"]
                ):
                    conn.execute(
                        "UPDATE messages SET acked_at = COALESCE(acked_at, ?) WHERE id = ?",
                        (now, reply_to),
                    )
            if not resolved_thread:
                resolved_thread = f"t-{_token_hex(4)}"

            cur = conn.execute(
                """
                INSERT INTO messages (
                    thread_id, topic, reply_to, from_session, to_session,
                    kind, subject, body, refs_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                ),
            )
            msg_id = cur.lastrowid
            conn.execute(
                "UPDATE sessions SET heartbeat_at = ? WHERE id = ?",
                (now, sender["id"]),
            )
            msg = self._hydrate_message(conn, msg_id)
            msg["to_name"] = target_name
            if target_warning:
                msg["target_warning"] = target_warning
            return msg

        return self._run_write(_op)

    @staticmethod
    def _hydrate_message(conn: sqlite3.Connection, msg_id: int) -> dict:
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
        now = _iso()

        def _query(
            conn: sqlite3.Connection,
        ) -> tuple[sqlite3.Row, list[dict], int]:
            me = self._resolve_session(conn, session_ref)
            clauses = [VISIBILITY_SQL]
            params: list[object] = [me["id"], me["id"]]

            if not include_self:
                clauses.append("m.from_session != ?")
                params.append(me["id"])

            floor = (
                since_id
                if since_id is not None
                else (me["last_seen_msg_id"] if unread_only else 0)
            )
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

            def _advance(conn: sqlite3.Connection) -> None:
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
        """Zero-overhead unread check for shell/IDE hooks."""
        if not os.path.isfile(self.db_path):
            return []
        ref = (session_ref or "").strip()
        if not ref:
            if if_registered:
                return []
            raise ValueError("pass --as <session> or set AGENT_BUS_AS")
        try:
            return self.inbox(
                session_ref=ref,
                unread_only=True,
                limit=limit,
                mark_read=mark_read,
            )
        except KeyError:
            if if_registered:
                return []
            raise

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
        """Block until a matching message arrives or ``timeout`` seconds elapse."""
        deadline = time.monotonic() + max(0.0, timeout)
        last_sig: tuple[int, int] | None = None
        last_query = 0.0
        while True:
            now_mono = time.monotonic()
            sig = self._db_signature()
            if (
                last_query == 0.0
                or sig is None
                or sig != last_sig
                or (now_mono - last_query) >= 2.0
            ):
                msgs = self.inbox(
                    session_ref=session_ref,
                    unread_only=(since_id is None),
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
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return []
            time.sleep(min(poll_interval, remaining))

    def ack(self, *, session_ref: str, message_id: int) -> dict:
        now = _iso()

        def _op(conn: sqlite3.Connection) -> dict:
            me = self._resolve_session(conn, session_ref)
            msg = conn.execute(
                "SELECT * FROM messages WHERE id = ?", (message_id,)
            ).fetchone()
            if msg is None:
                raise KeyError(f"message {message_id} not found")
            if msg["to_session"] is not None and msg["to_session"] != me["id"]:
                raise PermissionError(
                    f"message {message_id} is addressed to {msg['to_session']}, not {me['name']}"
                )
            conn.execute(
                "UPDATE messages SET acked_at = COALESCE(acked_at, ?) WHERE id = ?",
                (now, message_id),
            )
            conn.execute(
                "UPDATE sessions SET last_seen_msg_id = MAX(last_seen_msg_id, ?), heartbeat_at = ? WHERE id = ?",
                (message_id, now, me["id"]),
            )
            return self._hydrate_message(conn, message_id)

        return self._run_write(_op)

    def get_thread(self, thread_id: str) -> list[dict]:
        def _op(conn: sqlite3.Connection) -> list[dict]:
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

    def get_topic(self, topic: str, *, limit: int = 50) -> list[dict]:
        clean = _validate_topic(topic)

        def _op(conn: sqlite3.Connection) -> list[dict]:
            rows = conn.execute(
                """
                SELECT m.*,
                       sf.name AS from_name, sf.provider AS from_provider,
                       st.name AS to_name, st.provider AS to_provider
                FROM messages m
                JOIN sessions sf ON sf.id = m.from_session
                LEFT JOIN sessions st ON st.id = m.to_session
                WHERE m.topic = ?
                ORDER BY m.id DESC
                LIMIT ?
                """,
                (clean, limit),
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
        def _op(conn: sqlite3.Connection) -> list[dict]:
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

        def _op(conn: sqlite3.Connection) -> dict:
            matched_msgs: list[dict] = []
            matched_notes: list[dict] = []

            if scope in ("all", "messages"):
                # Match messages containing at least one term, then rank by term hits + subject/ref boost + recency.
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

        def _op(conn: sqlite3.Connection) -> dict:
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
        def _op(conn: sqlite3.Connection) -> dict | None:
            row = conn.execute(
                "SELECT * FROM notes WHERE key = ?", (key.strip(),)
            ).fetchone()
            return dict(row) if row is not None else None

        return self._run_read(_op)

    def note_get_many(self, keys: list[str]) -> list[dict]:
        clean = list(dict.fromkeys(k.strip() for k in keys if k.strip()))
        if not clean:
            return []

        def _op(conn: sqlite3.Connection) -> list[dict]:
            placeholders = ",".join("?" for _ in clean)
            rows = conn.execute(
                f"SELECT * FROM notes WHERE key IN ({placeholders})", clean
            ).fetchall()
            by_key = {r["key"]: dict(r) for r in rows}
            return [by_key[k] for k in clean if k in by_key]

        return self._run_read(_op)

    def note_list(self) -> list[dict]:
        def _op(conn: sqlite3.Connection) -> list[dict]:
            rows = conn.execute(
                "SELECT * FROM notes ORDER BY updated_at DESC"
            ).fetchall()
            return [dict(r) for r in rows]

        return self._run_read(_op)

    def note_delete(self, *, session_ref: str, key: str) -> bool:
        now = _iso()

        def _op(conn: sqlite3.Connection) -> bool:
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
        clean_list = list(dict.fromkeys(r.strip() for r in resources if r.strip()))
        if not clean_list:
            raise ValueError("resource cannot be empty")
        now_dt = _now()
        now = _iso(now_dt)
        expires = _iso(now_dt + timedelta(seconds=max(1, ttl_seconds)))

        def _op(conn: sqlite3.Connection) -> list[dict]:
            me = self._resolve_session(conn, session_ref)
            conn.execute("DELETE FROM claims WHERE expires_at <= ?", (now,))
            other_claims = conn.execute(
                """
                SELECT c.*, s.name AS holder_name, s.provider AS holder_provider
                FROM claims c
                JOIN sessions s ON s.id = c.session_id
                WHERE c.session_id != ?
                """,
                (me["id"],),
            ).fetchall()
            results: list[dict] = []
            for clean_res in clean_list:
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
                row = conn.execute(
                    """
                    SELECT c.*, s.name AS holder_name, s.provider AS holder_provider
                    FROM claims c
                    JOIN sessions s ON s.id = c.session_id
                    WHERE c.resource = ?
                    """,
                    (clean_res,),
                ).fetchone()
                results.append(dict(row))
            conn.execute(
                "UPDATE sessions SET heartbeat_at = ? WHERE id = ?", (now, me["id"])
            )
            return results

        return self._run_write(_op)

    def check_claims(
        self,
        paths: list[str],
        *,
        exclude_session: str | None = None,
    ) -> list[dict]:
        """Return active claim conflicts for ``paths`` without writing or creating bus.db."""
        clean_paths = list(dict.fromkeys(p.strip() for p in paths if p.strip()))
        if not clean_paths or not os.path.isfile(self.db_path):
            return []
        now = _iso()

        def _op(conn: sqlite3.Connection) -> list[dict]:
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
        targets = [r.strip() for r in (resources or []) if r.strip()]
        if resource and resource.strip():
            targets.append(resource.strip())

        def _op(conn: sqlite3.Connection) -> int:
            me = self._resolve_session(conn, session_ref)
            if release_all:
                count = conn.execute(
                    "DELETE FROM claims WHERE session_id = ?", (me["id"],)
                ).rowcount
            else:
                if not targets:
                    raise ValueError("pass resource(s) or --all")
                placeholders = ",".join("?" for _ in targets)
                count = conn.execute(
                    f"DELETE FROM claims WHERE session_id = ? AND resource IN ({placeholders})",
                    [me["id"], *targets],
                ).rowcount
            conn.execute(
                "UPDATE sessions SET heartbeat_at = ? WHERE id = ?", (now, me["id"])
            )
            return count

        return self._run_write(_op)

    def list_claims(self) -> list[dict]:
        now = _iso()

        def _op(conn: sqlite3.Connection) -> list[dict]:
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
        conn: sqlite3.Connection,
        me: sqlite3.Row,
        *,
        now: str,
        cutoff: str,
        limit: int,
    ) -> tuple[dict, int]:
        peer_rows = conn.execute(
            """
            SELECT * FROM sessions
            WHERE id != ? AND status != 'done' AND heartbeat_at >= ?
            ORDER BY heartbeat_at DESC
            """,
            (me["id"], cutoff),
        ).fetchall()
        peers = [dict(r) for r in peer_rows]
        all_ids = [me["id"], *(p["id"] for p in peers)]
        tmap = self._session_topics_map(conn, all_ids)
        for p in peers:
            p["topics"] = tmap.get(p["id"], [])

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
            (me["id"], me["id"], me["id"], me["last_seen_msg_id"], limit + 1),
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
        me_dict["topics"] = tmap.get(me["id"], [])
        snap = {
            "session": me_dict,
            "peers": peers,
            "unread": unread,
            "has_more_unread": has_more,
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
        now_dt = _now()
        now = _iso(now_dt)
        cutoff = _iso(now_dt - timedelta(minutes=stale_minutes))

        def _read_op(conn: sqlite3.Connection) -> tuple[dict, int]:
            me = self._resolve_session(conn, session_ref)
            return self._read_sync_snapshot(
                conn, me, now=now, cutoff=cutoff, limit=limit
            )

        snap, max_id = self._run_read(_read_op)
        me_dict = snap["session"]
        needs_cursor = mark_read and max_id > me_dict["last_seen_msg_id"]
        try:
            hb_age = (now_dt - _parse_iso(me_dict["heartbeat_at"])).total_seconds()
        except ValueError:
            hb_age = HEARTBEAT_SKIP_SECONDS
        needs_hb = hb_age >= HEARTBEAT_SKIP_SECONDS

        if needs_cursor or needs_hb:
            new_seen = max_id if needs_cursor else me_dict["last_seen_msg_id"]

            def _touch(conn: sqlite3.Connection) -> None:
                conn.execute(
                    "UPDATE sessions SET last_seen_msg_id = MAX(last_seen_msg_id, ?), heartbeat_at = ? WHERE id = ?",
                    (new_seen, now, me_dict["id"]),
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
            for s in sessions:
                role = f" — {s['role']}" if s.get("role") else ""
                topics = (
                    f" ({', '.join('#' + t for t in s['topics'])})"
                    if s.get("topics")
                    else ""
                )
                summ = f": {s['summary']}" if s.get("summary") else ""
                lines.append(
                    f"- **{s['name']}** (`{s['id']}`, {s['provider']}, {s['status']}){topics}{role}{summ}"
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
        now = _iso()
        cutoff = _iso(_now() - timedelta(days=max(0, days)))

        def _op(conn: sqlite3.Connection) -> dict[str, int]:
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
# Zero-dependency MCP (Model Context Protocol) stdio server
# ---------------------------------------------------------------------------

MCP_TOOLS: list[dict] = [
    {
        "name": "bus_register",
        "description": "Register or refresh this agent session on the shared SQLite bus and return active peers, unread messages (marked read), claims, and note keys in one call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {
                    "type": "string",
                    "description": "Unique lowercase handle, e.g. claude-backend or codex-ui",
                },
                "provider": {
                    "type": "string",
                    "description": "Client app name, e.g. claude-code, codex, antigravity, cursor",
                },
                "role": {"type": "string"},
                "summary": {"type": "string"},
                "topics": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional topic names to subscribe to",
                },
            },
            "required": ["name", "provider"],
        },
    },
    {
        "name": "bus_sync",
        "description": "Fetch active peers, unread messages, active resource claims, and scratchpad note previews in one call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "as_session": {
                    "type": "string",
                    "description": "Session name or id (optional if AGENT_BUS_AS is set)",
                },
                "mark_read": {"type": "boolean", "default": True},
                "limit": {"type": "integer", "default": 20},
            },
        },
    },
    {
        "name": "bus_send",
        "description": "Send a message to a peer name/id, '#topic', or 'all'. Replying via reply_to auto-acks the parent. Set wait_seconds to block for a reply in the same call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "as_session": {"type": "string"},
                "to": {
                    "type": "string",
                    "description": "Peer name/id, '#topic', or 'all'",
                },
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
        "description": "Read or write shared scratchpad notes (optimistic versioned key-value store).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["set", "get", "ls", "rm"],
                },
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
        "description": "Manage path/glob-aware file and resource leases (claim, release, list, check).",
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
        "description": "Search messages and scratchpad notes, or read a full thread or topic history.",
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


def _dispatch_mcp_tool(bus: AgentBus, name: str, arguments: dict) -> str:
    if name == "bus_register":
        snap = bus.register_and_sync(
            name=str(arguments["name"]),
            provider=str(arguments["provider"]),
            role=str(arguments.get("role") or ""),
            summary=str(arguments.get("summary") or ""),
            topics=list(arguments.get("topics") or []),
            mark_read=True,
        )
        return _dump_json(snap)

    if name == "bus_sync":
        me = _require_me(arguments.get("as_session"))
        snap = bus.sync(
            session_ref=me,
            mark_read=bool(arguments.get("mark_read", True)),
            limit=int(arguments.get("limit") or 20),
        )
        return _dump_json(snap)

    if name == "bus_send":
        me = _require_me(arguments.get("as_session"))
        msg = bus.send(
            from_ref=me,
            to_ref=str(arguments["to"]),
            body=str(arguments["body"]),
            kind=str(arguments.get("kind") or "note"),
            subject=str(arguments.get("subject") or ""),
            reply_to=(
                int(arguments["reply_to"])
                if arguments.get("reply_to") is not None
                else None
            ),
            thread_id=arguments.get("thread_id"),
            refs=list(arguments.get("refs") or []),
        )
        wait_s = arguments.get("wait_seconds")
        if wait_s is not None and float(wait_s) > 0:
            replies = bus.wait_for_messages(
                session_ref=me,
                reply_to=msg["id"],
                timeout=float(wait_s),
                mark_read=True,
            )
            return _dump_json({"sent": msg, "replies": replies})
        return _dump_json(msg)

    if name == "bus_note":
        act = str(arguments["action"])
        if act == "ls":
            return _dump_json(bus.note_list())
        if act == "get":
            keys = list(arguments.get("keys") or [])
            if arguments.get("key"):
                keys.insert(0, str(arguments["key"]))
            if len(keys) == 1:
                note = bus.note_get(keys[0])
                if note is None:
                    raise KeyError(f"note {keys[0]!r} not found")
                return _dump_json(note)
            return _dump_json(bus.note_get_many(keys))
        me = _require_me(arguments.get("as_session"))
        key = str(arguments.get("key") or "")
        if act == "set":
            return _dump_json(
                bus.note_set(
                    session_ref=me,
                    key=key,
                    value=str(arguments.get("value") or ""),
                    expect_version=(
                        int(arguments["expect_version"])
                        if arguments.get("expect_version") is not None
                        else None
                    ),
                )
            )
        if act == "rm":
            return _dump_json({"removed": bus.note_delete(session_ref=me, key=key)})
        raise ValueError(f"unknown bus_note action {act!r}")

    if name == "bus_claim":
        act = str(arguments["action"])
        resources = list(arguments.get("resources") or [])
        if act == "list":
            return _dump_json(bus.list_claims())
        if act == "check":
            return _dump_json(
                bus.check_claims(resources, exclude_session=arguments.get("as_session"))
            )
        me = _require_me(arguments.get("as_session"))
        if act == "claim":
            return _dump_json(
                bus.claim_many(
                    session_ref=me,
                    resources=resources,
                    ttl_seconds=int(arguments.get("ttl_seconds") or DEFAULT_CLAIM_TTL),
                    note=str(arguments.get("note") or ""),
                    force=bool(arguments.get("force", False)),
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
        if arguments.get("thread_id"):
            return _dump_json(bus.get_thread(str(arguments["thread_id"])))
        if arguments.get("topic"):
            return _dump_json(
                bus.get_topic(
                    str(arguments["topic"]),
                    limit=int(arguments.get("limit") or 50),
                )
            )
        return _dump_json(
            bus.search(
                str(arguments.get("query") or ""),
                scope=str(arguments.get("scope") or "all"),
                limit=int(arguments.get("limit") or 15),
            )
        )

    raise KeyError(f"unknown tool {name!r}")


def handle_mcp_request(bus: AgentBus, req: dict) -> dict | None:
    """Process one JSON-RPC 2.0 MCP message; return None for notifications."""
    method = req.get("method", "")
    req_id = req.get("id")
    params = req.get("params") or {}

    if "id" not in req:
        return None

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
        tool_name = str(params.get("name") or "")
        arguments = params.get("arguments") or {}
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
        except (ValueError, KeyError, PermissionError, RuntimeError, OSError) as exc:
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


def serve_mcp(
    bus: AgentBus,
    *,
    in_stream=None,
    out_stream=None,
) -> int:
    """Run the MCP JSON-RPC 2.0 stdio server (auto-detects JSONL and Content-Length framing)."""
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
        if stripped.lower().startswith(b"content-length:"):
            use_headers = True
            length = int(stripped.split(b":", 1)[1].strip())
            while True:
                hline = inp.readline()
                if not hline or not hline.strip():
                    break
            payload_bytes = inp.read(length)
            if not payload_bytes:
                return 0
        else:
            payload_bytes = stripped

        try:
            req = json.loads(payload_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            resp: dict | None = {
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
        subj = f" | {m['subject']}" if m.get("subject") else ""
        print(
            f"#{m['id']} {m['kind']} {m['from_name']}{dest} [{m['thread_id']}] "
            f"{_age_str(m['created_at'])}{re_tag}{ack}{subj}"
        )
        for line in m["body"].splitlines():
            print(f"  {line}")
        if m.get("refs"):
            print(f"  refs: {', '.join(m['refs'])}")
    if has_more:
        print("  (+more unread; pass --limit)")


def _print_sync(snap: dict, *, as_json: bool, show_ok: bool = False) -> None:
    if as_json:
        print(_dump_json(snap))
        return
    me = snap["session"]
    if show_ok:
        topics = (
            f" {' '.join('#' + t for t in me['topics'])}" if me.get("topics") else ""
        )
        print(f"ok {me['name']} ({me['id']}){topics}")
    peers = snap["peers"]
    claims = snap["claims"]
    notes = snap["notes"]
    unread = snap["unread"]
    if not (peers or claims or notes or unread):
        if not show_ok:
            print("empty")
        return
    if peers:
        print("peers:")
        for p in peers:
            topics = (
                f" | {' '.join('#' + t for t in p['topics'])}"
                if p.get("topics")
                else ""
            )
            role = f" | {p['role']}" if p.get("role") else ""
            summary = f" — {p['summary']}" if p.get("summary") else ""
            print(
                f"  {p['name']} ({p['id']}) {p['provider']} {p['status']} "
                f"{_age_str(p['heartbeat_at'])}{topics}{role}{summary}"
            )
    if claims:
        print("claims:")
        for c in claims:
            note = f" — {c['note']}" if c.get("note") else ""
            print(f"  {c['resource']} ({c['holder_name']}){note}")
    if notes:
        print("notes:")
        for n in notes:
            prev = f" — {n['preview']}" if n.get("preview") else ""
            print(f"  {n['key']} v{n['version']} ({n['updated_by']}){prev}")
    if unread:
        print("unread:")
        _print_messages(
            unread,
            as_json=False,
            viewer_name=me["name"],
            has_more=bool(snap.get("has_more_unread")),
        )


def _print_sessions(sessions: list[dict], *, as_json: bool) -> None:
    if as_json:
        print(_dump_json(sessions))
        return
    if not sessions:
        print("(none)")
        return
    for s in sessions:
        topics = (
            f" | {' '.join('#' + t for t in s['topics'])}" if s.get("topics") else ""
        )
        role = f" | {s['role']}" if s.get("role") else ""
        branch = f" | {s['branch']}" if s.get("branch") else ""
        unread = f" | unread:{s['unread']}" if s.get("unread") else ""
        summary = f" — {s['summary']}" if s.get("summary") else ""
        print(
            f"{s['name']} ({s['id']}) {s['provider']} {s['status']} "
            f"{_age_str(s['heartbeat_at'])}{topics}{role}{branch}{unread}{summary}"
        )


def build_parser() -> argparse.ArgumentParser:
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

    # register
    reg = sub.add_parser("register", help="Register or refresh an agent session")
    reg.add_argument(
        "--name", required=True, help="Unique handle (e.g. claude-backend, codex-ui)"
    )
    reg.add_argument(
        "--provider", required=True, help="e.g. claude-code, antigravity, codex, cursor"
    )
    reg.add_argument("--role", default="", help="Short job title / responsibility")
    reg.add_argument("--model", default="", help="Optional model name")
    reg.add_argument("--summary", default="", help="One-line current task")
    reg.add_argument(
        "--id", dest="session_id", default=None, help="Optional explicit session id"
    )
    reg.add_argument(
        "--topic",
        action="append",
        default=[],
        help="Subscribe to topic(s) on join (repeatable)",
    )
    reg.add_argument(
        "--sync",
        action="store_true",
        help="Also return active peers, unread inbox (marked read), claims, and notes",
    )
    reg.add_argument("--stale-minutes", type=int, default=120)
    reg.add_argument("--limit", type=int, default=20)

    # subscribe / unsubscribe
    sub_cmd = sub.add_parser("subscribe", help="Subscribe to named topic channel(s)")
    sub_cmd.add_argument("--as", dest="me", default=None)
    sub_cmd.add_argument("topics", nargs="+")

    unsub_cmd = sub.add_parser("unsubscribe", help="Unsubscribe from topic channel(s)")
    unsub_cmd.add_argument("--as", dest="me", default=None)
    unsub_cmd.add_argument("topics", nargs="*")
    unsub_cmd.add_argument("--all", dest="unsub_all", action="store_true")

    # sessions
    ls = sub.add_parser("sessions", help="List registered sessions")
    ls.add_argument(
        "--all", action="store_true", help="Include done and stale sessions"
    )
    ls.add_argument("--stale-minutes", type=int, default=120)

    # sync
    sy = sub.add_parser(
        "sync",
        help="One-call snapshot: active peers, unread inbox, active claims, and note keys",
    )
    sy.add_argument(
        "--as",
        dest="me",
        default=None,
        help="Session name or id (default: $AGENT_BUS_AS)",
    )
    sy.add_argument("--mark-read", action="store_true")
    sy.add_argument("--stale-minutes", type=int, default=120)
    sy.add_argument("--limit", type=int, default=20)

    # check (zero-token hook check)
    chk = sub.add_parser(
        "check",
        help="Silent unread check for hooks (prints nothing when empty)",
    )
    chk.add_argument("--as", dest="me", default=None)
    chk.add_argument("--mark-read", action="store_true")
    chk.add_argument(
        "--if-registered",
        action="store_true",
        help="Exit 0 silently if AGENT_BUS_AS is unset or not registered",
    )
    chk.add_argument("--limit", type=int, default=20)

    # status
    st = sub.add_parser("status", help="Update session status, summary, and heartbeat")
    st.add_argument(
        "--as",
        dest="me",
        default=None,
        help="Session name or id (default: $AGENT_BUS_AS)",
    )
    st.add_argument("--state", choices=VALID_STATUSES, default=None)
    st.add_argument("--summary", default=None)

    # leave
    lv = sub.add_parser("leave", help="Mark session done and release its claims")
    lv.add_argument(
        "--as",
        dest="me",
        default=None,
        help="Session name or id (default: $AGENT_BUS_AS)",
    )
    lv.add_argument("--summary", default=None)

    # send
    snd = sub.add_parser(
        "send", help="Send a directed, '#topic', or broadcast ('all') message"
    )
    snd.add_argument(
        "--as",
        dest="me",
        default=None,
        help="Session name or id (default: $AGENT_BUS_AS)",
    )
    snd.add_argument(
        "--to", required=True, help="Recipient session name/id, '#topic', or 'all'"
    )
    snd.add_argument("--kind", choices=VALID_KINDS, default="note")
    snd.add_argument("--subject", default="")
    snd.add_argument("--thread", default=None)
    snd.add_argument("--reply-to", type=int, default=None)
    snd.add_argument(
        "--ref", action="append", default=[], help="Attach file path or commit ref"
    )
    snd.add_argument("--stdin", action="store_true", help="Read body from stdin")
    snd.add_argument("--body-file", default=None, help="Read body from file")
    snd.add_argument(
        "--wait",
        type=float,
        default=None,
        help="Wait up to N seconds for a reply to this message (exits 124 on timeout)",
    )
    snd.add_argument("--poll", type=float, default=0.25)
    snd.add_argument("body", nargs="*", help="Message body")

    # inbox
    inb = sub.add_parser(
        "inbox", help="Read messages addressed to this session, its topics, or all"
    )
    inb.add_argument(
        "--as",
        dest="me",
        default=None,
        help="Session name or id (default: $AGENT_BUS_AS)",
    )
    inb.add_argument("--unread", action="store_true")
    inb.add_argument("--since", type=int, default=None)
    inb.add_argument("--from", dest="from_ref", default=None)
    inb.add_argument("--thread", default=None)
    inb.add_argument("--topic", default=None)
    inb.add_argument("--reply-to", type=int, default=None)
    inb.add_argument("--limit", type=int, default=20)
    inb.add_argument("--mark-read", action="store_true")

    # wait
    wt = sub.add_parser("wait", help="Wait for an incoming message or reply")
    wt.add_argument(
        "--as",
        dest="me",
        default=None,
        help="Session name or id (default: $AGENT_BUS_AS)",
    )
    wt.add_argument("--from", dest="from_ref", default=None)
    wt.add_argument("--thread", default=None)
    wt.add_argument("--topic", default=None)
    wt.add_argument("--reply-to", type=int, default=None)
    wt.add_argument("--since", type=int, default=None)
    wt.add_argument("--timeout", type=float, default=120.0)
    wt.add_argument("--poll", type=float, default=0.25)
    wt.add_argument("--no-mark-read", action="store_true")

    # ack
    ac = sub.add_parser("ack", help="Acknowledge a message")
    ac.add_argument(
        "--as",
        dest="me",
        default=None,
        help="Session name or id (default: $AGENT_BUS_AS)",
    )
    ac.add_argument("message_id", type=int)

    # thread / topic / log / search
    th = sub.add_parser("thread", help="Show all messages in a thread")
    th.add_argument("thread_id")

    tp = sub.add_parser("topic", help="Show messages posted to a topic channel")
    tp.add_argument("topic_name")
    tp.add_argument("--limit", type=int, default=30)

    lg = sub.add_parser("log", help="Show recent messages across all sessions")
    lg.add_argument("--limit", type=int, default=15)
    lg.add_argument("--kind", choices=VALID_KINDS, default=None)
    lg.add_argument("--topic", default=None)

    sr = sub.add_parser("search", help="Search messages and scratchpad notes")
    sr.add_argument("--scope", choices=("all", "messages", "notes"), default="all")
    sr.add_argument("--limit", type=int, default=15)
    sr.add_argument("query", nargs="+")

    # watch / export
    wc = sub.add_parser("watch", help="Live-tail bus activity in a terminal")
    wc.add_argument("--topic", default=None)
    wc.add_argument("--interval", type=float, default=0.5)
    wc.add_argument("--limit", type=int, default=10)
    wc.add_argument(
        "--once", action="store_true", help="Print recent activity once and exit"
    )

    ex = sub.add_parser("export", help="Export sessions, notes, claims, and messages")
    ex.add_argument("--thread", default=None)
    ex.add_argument("--topic", default=None)
    ex.add_argument("--limit", type=int, default=100)
    ex.add_argument("--output", default=None, help="Write export to file path")

    # note (shared scratchpad)
    nt = sub.add_parser("note", help="Read or write shared scratchpad entries")
    nt_sub = nt.add_subparsers(dest="note_cmd", required=True)

    nt_set = nt_sub.add_parser("set", help="Create or update a scratchpad entry")
    nt_set.add_argument(
        "--as",
        dest="me",
        default=None,
        help="Session name or id (default: $AGENT_BUS_AS)",
    )
    nt_set.add_argument("key")
    nt_set.add_argument("--expect-version", type=int, default=None)
    nt_set.add_argument("--stdin", action="store_true")
    nt_set.add_argument("--body-file", default=None)
    nt_set.add_argument("value", nargs="*")

    nt_get = nt_sub.add_parser("get", help="Read one or more scratchpad entries")
    nt_get.add_argument("keys", nargs="+")

    nt_sub.add_parser("ls", help="List scratchpad keys")

    nt_rm = nt_sub.add_parser("rm", help="Delete a scratchpad entry")
    nt_rm.add_argument(
        "--as",
        dest="me",
        default=None,
        help="Session name or id (default: $AGENT_BUS_AS)",
    )
    nt_rm.add_argument("key")

    # claim / release / claims / check-claims
    cl = sub.add_parser(
        "claim", help="Claim one or more file/glob, test DB, or scope leases"
    )
    cl.add_argument(
        "--as",
        dest="me",
        default=None,
        help="Session name or id (default: $AGENT_BUS_AS)",
    )
    cl.add_argument("resources", nargs="+")
    cl.add_argument("--ttl", type=int, default=DEFAULT_CLAIM_TTL)
    cl.add_argument("--note", default="")
    cl.add_argument("--force", action="store_true")

    rl = sub.add_parser("release", help="Release claimed resource(s)")
    rl.add_argument(
        "--as",
        dest="me",
        default=None,
        help="Session name or id (default: $AGENT_BUS_AS)",
    )
    rl.add_argument("resources", nargs="*")
    rl.add_argument("--all", dest="release_all", action="store_true")

    sub.add_parser("claims", help="List active resource claims")

    cc = sub.add_parser(
        "check-claims",
        help="Check paths (or --staged git files) against active claims held by other sessions",
    )
    cc.add_argument("--as", dest="me", default=None)
    cc.add_argument("--staged", action="store_true", help="Check git staged files")
    cc.add_argument("paths", nargs="*")

    # prune
    pr = sub.add_parser(
        "prune", help="Prune old done sessions, expired claims, and old messages"
    )
    pr.add_argument("--days", type=int, default=7)

    # mcp
    sub.add_parser(
        "mcp", help="Run zero-dependency MCP (Model Context Protocol) stdio server"
    )

    # install-skill / install-hooks
    isk = sub.add_parser(
        "install-skill",
        help="Install agent-bus SKILL.md into a repository or globally (~/.agents/skills)",
    )
    isk.add_argument("--repo-dir", default=None)
    isk.add_argument(
        "--global",
        dest="global_install",
        action="store_true",
        help="Install globally under ~/.agents/skills and ~/.claude/skills",
    )
    isk.add_argument("--no-claude-link", action="store_true")
    isk.add_argument("--no-gitignore", action="store_true")

    ihk = sub.add_parser(
        "install-hooks",
        help="Install passive wake-up hook (.claude/settings.json) and optional git pre-commit claim guard",
    )
    ihk.add_argument("--repo-dir", default=None)
    ihk.add_argument("--global", dest="global_install", action="store_true")
    ihk.add_argument(
        "--git",
        action="store_true",
        help="Also add 'agent-bus check-claims --staged' to git pre-commit hook",
    )

    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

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

        bus = AgentBus(resolve_bus_dir(args.bus_dir))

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
                    summary=args.summary,
                    session_id=args.session_id,
                    topics=args.topic,
                    mark_read=True,
                    stale_minutes=args.stale_minutes,
                    limit=args.limit,
                )
                _print_sync(snap, as_json=args.json, show_ok=True)
                return 0
            row = bus.register(
                name=args.name,
                provider=args.provider,
                role=args.role,
                model=args.model,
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
            topics = bus.subscribe(session_ref=_require_me(args.me), topics=args.topics)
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
            _print_sync(snap, as_json=args.json)
            return 0

        if args.cmd == "status":
            row = bus.update_status(
                session_ref=_require_me(args.me),
                status=args.state,
                summary=args.summary,
            )
            if args.json:
                print(_dump_json(row))
            else:
                extra = f" — {row['summary']}" if row["summary"] else ""
                print(f"ok {row['name']} {row['status']}{extra}")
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
            msg = bus.ack(session_ref=_require_me(args.me), message_id=args.message_id)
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
                bus.get_topic(args.topic_name, limit=args.limit), as_json=args.json
            )
            return 0

        if args.cmd == "log":
            _print_messages(
                bus.recent_log(limit=args.limit, kind=args.kind, topic=args.topic),
                as_json=args.json,
            )
            return 0

        if args.cmd == "search":
            res = bus.search(" ".join(args.query), scope=args.scope, limit=args.limit)
            if args.json:
                print(_dump_json(res))
            else:
                msgs, notes = res["messages"], res["notes"]
                if not msgs and not notes:
                    print("(no matches)")
                if notes:
                    print("notes:")
                    for n in notes:
                        first = n["value"].splitlines()[0][:80] if n["value"] else ""
                        print(
                            f"  {n['key']} v{n['version']} ({n['updated_by']}) — {first}"
                        )
                if msgs:
                    print("messages:")
                    _print_messages(msgs, as_json=False)
            return 0

        if args.cmd == "watch":
            msgs = bus.recent_log(limit=args.limit, topic=args.topic)
            last_id = msgs[-1]["id"] if msgs else 0
            if msgs:
                _print_messages(msgs, as_json=args.json)
            if args.once:
                return 0
            last_sig = bus._db_signature()
            try:
                while True:
                    time.sleep(max(0.1, args.interval))
                    sig = bus._db_signature()
                    if sig is not None and sig == last_sig:
                        continue
                    last_sig = sig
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
                if len(args.keys) == 1:
                    note = bus.note_get(args.keys[0])
                    if note is None:
                        print(f"note {args.keys[0]!r} not found", file=sys.stderr)
                        return 1
                    if args.json:
                        print(_dump_json(note))
                    else:
                        print(
                            f"[{note['key']} v{note['version']} {note['updated_by']} {_age_str(note['updated_at'])}]\n"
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
                            f"[{note['key']} v{note['version']} {note['updated_by']} {_age_str(note['updated_at'])}]\n"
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
                    for n in notes:
                        first = n["value"].splitlines()[0][:80] if n["value"] else ""
                        print(
                            f"{n['key']} v{n['version']} ({n['updated_by']} {_age_str(n['updated_at'])}) — {first}"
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

    except (ValueError, KeyError, PermissionError, RuntimeError, OSError) as exc:
        print(f"agent-bus: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
