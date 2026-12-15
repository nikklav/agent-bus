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
import re
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

UTC = timezone.utc

NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,47}$")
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
BUSY_RETRIES = 25
SCHEMA_VERSION = 1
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
        "bundled SKILL.md not found (reinstall agent-bus or copy skills/agent-bus/SKILL.md)"
    )


def install_skill(
    *,
    repo_dir: str | None = None,
    link_claude: bool = True,
    update_gitignore: bool = True,
) -> dict:
    """Install the agent-bus SKILL.md and .gitignore rule into a repository."""
    if repo_dir:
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
        os.makedirs(claude_skills, exist_ok=True)
        link_path = os.path.join(claude_skills, "agent-bus")
        rel_target = os.path.relpath(skill_dir, claude_skills)
        if os.path.islink(link_path):
            if os.readlink(link_path) != rel_target:
                os.unlink(link_path)
                os.symlink(rel_target, link_path)
        elif not os.path.exists(link_path):
            os.symlink(rel_target, link_path)
        claude_link = link_path

    gitignore_updated = False
    if update_gitignore:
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
        "repo_dir": root,
        "skill_path": skill_path,
        "claude_link": claude_link,
        "gitignore_updated": gitignore_updated,
    }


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
        # Ensure DELETE journal mode outside a transaction before creating tables.
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        if str(mode).lower() != "delete":
            conn.execute("PRAGMA journal_mode = DELETE")
        conn.execute("BEGIN IMMEDIATE")
        try:
            if conn.execute("PRAGMA user_version").fetchone()[0] < SCHEMA_VERSION:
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
            d["to_name"] = d["to_name"] or "all"
            d["refs"] = json.loads(d.pop("refs_json") or "[]")
            out.append(d)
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
        now: str,
    ) -> sqlite3.Row:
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
                now=now,
            )
            return dict(row)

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
            if include_all:
                rows = conn.execute(
                    """
                    SELECT s.*,
                           (SELECT COUNT(*)
                            FROM messages m
                            WHERE m.id > s.last_seen_msg_id
                              AND m.from_session != s.id
                              AND (m.to_session = s.id OR m.to_session IS NULL)
                           ) AS unread
                    FROM sessions s
                    ORDER BY s.heartbeat_at DESC
                    """
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT s.*,
                           (SELECT COUNT(*)
                            FROM messages m
                            WHERE m.id > s.last_seen_msg_id
                              AND m.from_session != s.id
                              AND (m.to_session = s.id OR m.to_session IS NULL)
                           ) AS unread
                    FROM sessions s
                    WHERE s.status != 'done' AND s.heartbeat_at >= ?
                    ORDER BY s.heartbeat_at DESC
                    """,
                    (cutoff,),
                ).fetchall()
            return [dict(r) for r in rows]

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
        now = _iso()
        refs_json = _dump_json(refs or [])

        def _op(conn: sqlite3.Connection) -> dict:
            sender = self._resolve_session(conn, from_ref)
            to_clean = to_ref.strip()
            target_id: str | None
            target_name: str
            if to_clean.lower() in ("all", "*"):
                target_id = None
                target_name = "all"
            else:
                target = self._resolve_session(conn, to_clean)
                target_id = target["id"]
                target_name = target["name"]

            resolved_thread = thread_id.strip() if thread_id else ""
            if reply_to is not None:
                parent = conn.execute(
                    "SELECT id, thread_id, from_session, to_session FROM messages WHERE id = ?",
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
                    thread_id, reply_to, from_session, to_session,
                    kind, subject, body, refs_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    resolved_thread,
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
            clauses = ["(m.to_session = ? OR m.to_session IS NULL)"]
            params: list[object] = [me["id"]]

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
        filtered = from_ref is not None or thread_id is not None or reply_to is not None
        if mark_read and max_id > me["last_seen_msg_id"]:
            returned_ids = {m["id"] for m in msgs}

            def _advance(conn: sqlite3.Connection) -> None:
                if filtered:
                    # Never jump the single unread cursor past an interleaved message from another peer.
                    between = conn.execute(
                        """
                        SELECT id FROM messages
                        WHERE id > ? AND id < ?
                          AND from_session != ?
                          AND (to_session = ? OR to_session IS NULL)
                        """,
                        (me["last_seen_msg_id"], max_id, me["id"], me["id"]),
                    ).fetchall()
                    if any(r["id"] not in returned_ids for r in between):
                        return
                conn.execute(
                    "UPDATE sessions SET last_seen_msg_id = MAX(last_seen_msg_id, ?), heartbeat_at = ? WHERE id = ?",
                    (max_id, now, me["id"]),
                )

            self._run_write(_advance)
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
            # Skip opening SQLite when bus.db has not changed on disk, with a 2s safety fallback.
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

    def recent_log(self, *, limit: int = 15, kind: str | None = None) -> list[dict]:
        def _op(conn: sqlite3.Connection) -> list[dict]:
            if kind:
                rows = conn.execute(
                    """
                    SELECT m.*,
                           sf.name AS from_name, sf.provider AS from_provider,
                           st.name AS to_name, st.provider AS to_provider
                    FROM messages m
                    JOIN sessions sf ON sf.id = m.from_session
                    LEFT JOIN sessions st ON st.id = m.to_session
                    WHERE m.kind = ?
                    ORDER BY m.id DESC
                    LIMIT ?
                    """,
                    (kind, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT m.*,
                           sf.name AS from_name, sf.provider AS from_provider,
                           st.name AS to_name, st.provider AS to_provider
                    FROM messages m
                    JOIN sessions sf ON sf.id = m.from_session
                    LEFT JOIN sessions st ON st.id = m.to_session
                    ORDER BY m.id DESC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
            return self._hydrate_rows(list(reversed(rows)))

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
            results: list[dict] = []
            for clean_res in clean_list:
                existing = conn.execute(
                    """
                    SELECT c.*, s.name AS holder_name, s.provider AS holder_provider
                    FROM claims c
                    JOIN sessions s ON s.id = c.session_id
                    WHERE c.resource = ?
                    """,
                    (clean_res,),
                ).fetchone()
                if (
                    existing is not None
                    and existing["session_id"] != me["id"]
                    and not force
                ):
                    raise RuntimeError(
                        f"resource {clean_res!r} is claimed by {existing['holder_name']} "
                        f"({existing['holder_provider']}) until {existing['expires_at']}"
                        + (f": {existing['note']}" if existing["note"] else "")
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

        msg_rows = conn.execute(
            """
            SELECT m.*,
                   sf.name AS from_name, sf.provider AS from_provider,
                   st.name AS to_name, st.provider AS to_provider
            FROM messages m
            JOIN sessions sf ON sf.id = m.from_session
            LEFT JOIN sessions st ON st.id = m.to_session
            WHERE (m.to_session = ? OR m.to_session IS NULL)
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
        snap = {
            "session": dict(me),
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
        print(f"ok {me['name']} ({me['id']})")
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
            role = f" | {p['role']}" if p.get("role") else ""
            summary = f" — {p['summary']}" if p.get("summary") else ""
            print(
                f"  {p['name']} ({p['id']}) {p['provider']} {p['status']} "
                f"{_age_str(p['heartbeat_at'])}{role}{summary}"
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
        role = f" | {s['role']}" if s.get("role") else ""
        branch = f" | {s['branch']}" if s.get("branch") else ""
        unread = f" | unread:{s['unread']}" if s.get("unread") else ""
        summary = f" — {s['summary']}" if s.get("summary") else ""
        print(
            f"{s['name']} ({s['id']}) {s['provider']} {s['status']} "
            f"{_age_str(s['heartbeat_at'])}{role}{branch}{unread}{summary}"
        )


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="agent-bus",
        description="Shared SQLite communication and coordination ledger for cross-provider agents.",
    )
    p.add_argument(
        "--bus-dir", help="Override ledger directory (default: <main-repo>/.agent-bus)"
    )
    p.add_argument("--json", action="store_true", help="Emit compact JSON output")
    sub = p.add_subparsers(dest="cmd", required=True)

    # register
    reg = sub.add_parser("register", help="Register or refresh an agent session")
    reg.add_argument(
        "--name", required=True, help="Unique handle (e.g. claude-backend, agy-maps)"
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
        "--sync",
        action="store_true",
        help="Also return active peers, unread inbox (marked read), claims, and notes",
    )
    reg.add_argument("--stale-minutes", type=int, default=120)
    reg.add_argument("--limit", type=int, default=20)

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
    snd = sub.add_parser("send", help="Send a directed or broadcast message")
    snd.add_argument(
        "--as",
        dest="me",
        default=None,
        help="Session name or id (default: $AGENT_BUS_AS)",
    )
    snd.add_argument("--to", required=True, help="Recipient session name, id, or 'all'")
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
    inb = sub.add_parser("inbox", help="Read messages addressed to this session or all")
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

    # thread
    th = sub.add_parser("thread", help="Show all messages in a thread")
    th.add_argument("thread_id")

    # log
    lg = sub.add_parser("log", help="Show recent messages across all sessions")
    lg.add_argument("--limit", type=int, default=15)
    lg.add_argument("--kind", choices=VALID_KINDS, default=None)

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

    # claim / release / claims
    cl = sub.add_parser(
        "claim", help="Claim one or more file, test DB, or scope leases"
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

    # prune
    pr = sub.add_parser(
        "prune", help="Prune old done sessions, expired claims, and old messages"
    )
    pr.add_argument("--days", type=int, default=7)

    # install-skill
    isk = sub.add_parser(
        "install-skill",
        help="Install agent-bus SKILL.md and .gitignore entry into a repository",
    )
    isk.add_argument(
        "--repo-dir",
        default=None,
        help="Target repository root (default: detected git root or cwd)",
    )
    isk.add_argument(
        "--no-claude-link",
        action="store_true",
        help="Skip creating .claude/skills/agent-bus symlink",
    )
    isk.add_argument(
        "--no-gitignore",
        action="store_true",
        help="Skip adding /.agent-bus/ to .gitignore",
    )

    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        if args.cmd == "install-skill":
            res = install_skill(
                repo_dir=args.repo_dir,
                link_claude=not args.no_claude_link,
                update_gitignore=not args.no_gitignore,
            )
            if args.json:
                print(_dump_json(res))
            else:
                print(f"installed {res['skill_path']}")
                if res["claude_link"]:
                    print(f"linked {res['claude_link']}")
                if res["gitignore_updated"]:
                    print("updated .gitignore")
            return 0

        bus = AgentBus(resolve_bus_dir(args.bus_dir))

        if args.cmd == "register":
            if args.sync:
                snap = bus.register_and_sync(
                    name=args.name,
                    provider=args.provider,
                    role=args.role,
                    model=args.model,
                    summary=args.summary,
                    session_id=args.session_id,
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
            )
            if args.json:
                print(_dump_json(row))
            else:
                print(f"ok {row['name']} ({row['id']})")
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
            if args.wait is not None:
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
                    print(
                        f"sent #{msg['id']} [{msg['thread_id']}] (timeout waiting for reply)"
                    )
                return 0 if replies else 124
            if args.json:
                print(_dump_json(msg))
            else:
                print(f"sent #{msg['id']} [{msg['thread_id']}]")
            return 0

        if args.cmd == "inbox":
            me = _require_me(args.me)
            msgs = bus.inbox(
                session_ref=me,
                unread_only=args.unread,
                since_id=args.since,
                from_ref=args.from_ref,
                thread_id=args.thread,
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

        if args.cmd == "log":
            _print_messages(
                bus.recent_log(limit=args.limit, kind=args.kind), as_json=args.json
            )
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
