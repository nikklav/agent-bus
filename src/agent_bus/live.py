"""Read-only live map of bus activity, served on loopback by ``agent-bus live``.

Nothing here is imported by any other command. Design constraints:

  - The ledger is opened with ``mode=ro`` and every read is one short autocommit
    ``SELECT``, so writers wait at most for a sub-millisecond shared lock.
  - One poller thread serves every open tab, and it sleeps while no tab is open.
    Its change check is a ``pread`` of SQLite's FileChangeCounter, which takes no
    database lock, so an idle bus costs one 28-byte read per tick.
  - All SQLite and raw file access happens under ``LiveFeed._lock``. POSIX drops a
    process's locks on a file when *any* descriptor for it is closed, so a second
    thread closing the probe descriptor mid-``SELECT`` could expose a torn read.
"""

from __future__ import annotations

import json
import os
import queue
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from socketserver import TCPServer
from urllib.parse import parse_qs, urlsplit

from .cli import (
    OPEN_KINDS,
    __version__,
    _git_worktrees,
    _summary_is_old,
    _worktree_of,
)

DEFAULT_PORT = 8377
_PORT_ATTEMPTS = 20
_POLL_SECONDS = 0.1
# Agent and claim tables are re-read less often than new messages under load.
_ROSTER_SECONDS = 0.5
_LIVENESS_SECONDS = 2.0
_KEEPALIVE_SECONDS = 15.0
_READ_BUSY_SECONDS = 0.25
_HISTORY = 500
_BATCH = 500
_MAX_AGENTS = 2000
_MAX_CLAIMS = 500
_MAX_REQUESTS = 50  # per topic; the count itself is exact
_MAX_THREAD = 200
_MAX_BODY_CHARS = 200_000
_MAX_STREAMS = 32
_CLIENT_BACKLOG = 64

_ASSET_DIR = Path(__file__).resolve().parent / "live_assets"
_ASSETS = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/style.css": ("style.css", "text/css; charset=utf-8"),
    "/model.js": ("model.js", "text/javascript; charset=utf-8"),
    "/map.js": ("map.js", "text/javascript; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
}
_SECURITY_HEADERS = (
    (
        "Content-Security-Policy",
        "default-src 'none'; script-src 'self'; style-src 'self'; "
        "connect-src 'self'; img-src 'self' data:; base-uri 'none'; "
        "form-action 'none'; frame-ancestors 'none'",
    ),
    ("X-Content-Type-Options", "nosniff"),
    ("Referrer-Policy", "no-referrer"),
    ("Cross-Origin-Resource-Policy", "same-origin"),
    ("Cache-Control", "no-store"),
)

# A bus that no command has opened since schema 5 does not have these yet.
_NEW_SESSION_COLUMNS = "turn_managed, host_pid, summary_at, acted_at, blocked_on"

_MESSAGE_COLUMNS = (
    "id, thread_id, topic, reply_to, from_session, to_session, kind, subject, "
    "substr(body, 1, 200) AS preview, created_at, acked_at IS NOT NULL AS acked"
)


def _local_host_identity() -> tuple[str, str]:
    """Return ``(host_prefix, boot_or_ns_id)`` matching ``_hook_core.host_identity``."""
    if sys.platform == "win32":
        return "", ""
    import socket

    try:
        host = socket.gethostname().replace("|", "_")
    except OSError:
        return "", ""
    if not host:
        return "", ""
    prefix = f"{sys.platform}:{host}"
    boot = ""
    if sys.platform == "darwin":
        try:
            import ctypes
            import ctypes.util
            import struct

            lib = ctypes.util.find_library("c")
            if lib:
                libc = ctypes.CDLL(lib)
                buf = ctypes.create_string_buffer(16)
                size = ctypes.c_size_t(16)
                if (
                    libc.sysctlbyname(
                        b"kern.boottime", buf, ctypes.byref(size), None, 0
                    )
                    == 0
                ):
                    sec = struct.unpack("q", buf.raw[:8])[0]
                    if sec > 0:
                        boot = str(sec)
        except Exception:
            pass
    elif sys.platform.startswith("linux"):
        parts: list[str] = []
        try:
            with open("/proc/sys/kernel/random/boot_id", encoding="ascii") as fh:
                b = fh.read().strip()
            if b:
                parts.append(b)
        except OSError:
            pass
        try:
            ns = os.readlink("/proc/1/ns/pid")
            if ns:
                parts.append(ns)
        except OSError:
            pass
        boot = "/".join(parts).replace("|", "_")
    return prefix, boot


_LOCAL_HOST_PREFIX, _LOCAL_BOOT_ID = _local_host_identity()


def _pid_alive(host_pid: str) -> bool | None:
    """Return whether ``host_pid`` is alive on this OS/namespace, or None if remote/unknown."""
    if not host_pid or not _LOCAL_HOST_PREFIX:
        return None
    parts = host_pid.split("|", 2)
    if len(parts) != 3:
        return None
    prefix, boot, pid_s = parts
    if prefix != _LOCAL_HOST_PREFIX:
        return None
    if _LOCAL_BOOT_ID and boot and boot != _LOCAL_BOOT_ID:
        return False
    try:
        pid = int(pid_s)
    except ValueError:
        return None
    if pid <= 1:
        return None
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return None


def _encode_event(name: str, data: dict) -> bytes:
    body = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return f"event: {name}\ndata: {body}\n\n".encode("utf-8", "replace")


class LiveFeed:
    """Turns ledger changes into one shared stream of encoded SSE events."""

    def __init__(self, bus_dir: str) -> None:
        self.bus_dir = bus_dir
        self.db_path = os.path.join(bus_dir, "bus.db")
        self._lock = threading.Lock()
        self._wake = threading.Condition(self._lock)
        self._stopped = False
        self._clients: set[queue.Queue] = set()
        self._conn: sqlite3.Connection | None = None
        self._probe_fd: int | None = None
        self._ino: int | None = None
        self._forget()
        self._thread = threading.Thread(
            target=self._poll, name="agent-bus-live", daemon=True
        )
        self._thread.start()

    def _forget(self) -> None:
        self._sig: tuple[int, bytes] | None = None
        self._state = "missing"
        self._messages_dirty = True
        self._roster_dirty = True
        self._roster_at = 0.0
        self._liveness_at = 0.0
        self._session_cols = ""
        self._last_id = 0
        self._messages: list[dict] = []
        self._agents: dict[str, dict] = {}
        self._host_pids: dict[str, str] = {}
        self._claims: list[dict] = []
        self._topics: list[dict] = []
        self._worktrees: list[dict] = []

    # -- ledger access (call with self._lock held) ---------------------------

    def _close_db(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None
        if self._probe_fd is not None:
            os.close(self._probe_fd)
            self._probe_fd = None
        self._ino = None

    def _open_db(self) -> bool:
        """Follow the ledger as it appears, disappears, or is replaced."""
        try:
            ino = os.stat(self.db_path).st_ino
        except OSError:
            ino = None
        if self._conn is not None and ino == self._ino:
            return True
        self._close_db()
        self._forget()
        if ino is None:
            return False
        self._probe_fd = os.open(self.db_path, os.O_RDONLY)
        self._conn = sqlite3.connect(
            Path(self.db_path).absolute().as_uri() + "?mode=ro",
            uri=True,
            timeout=_READ_BUSY_SECONDS,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._ino = ino
        return True

    def _select(self, sql: str, params: tuple = ()) -> list[dict]:
        return [dict(row) for row in self._conn.execute(sql, params).fetchall()]

    def _read_messages(self) -> list[dict]:
        if self._last_id == 0:
            rows = self._select(
                f"SELECT {_MESSAGE_COLUMNS} FROM messages ORDER BY id DESC LIMIT ?",
                (_HISTORY,),
            )
            rows.reverse()
        else:
            rows = self._select(
                f"SELECT {_MESSAGE_COLUMNS} FROM messages WHERE id > ? "
                "ORDER BY id LIMIT ?",
                (self._last_id, _BATCH),
            )
        if rows:
            self._last_id = rows[-1]["id"]
            self._messages = (self._messages + rows)[-_HISTORY:]
        # A full batch means more is waiting; the next tick picks it up.
        self._messages_dirty = len(rows) == _BATCH
        return rows

    def _read_acks(self) -> list[int]:
        """Return recent messages acknowledged since they were first read."""
        pending = {m["id"]: m for m in self._messages if not m["acked"]}
        if not pending:
            return []
        rows = self._select(
            "SELECT id FROM messages WHERE id >= ? AND acked_at IS NOT NULL",
            (min(pending),),
        )
        acked = [row["id"] for row in rows if row["id"] in pending]
        for msg_id in acked:
            pending[msg_id]["acked"] = 1
        return acked

    def _read_topics(self) -> list[dict]:
        """Return topics that have rules, with their oldest unanswered requests."""
        if not self._select("SELECT 1 FROM sqlite_master WHERE name = 'topics'"):
            return []  # written by an agent-bus older than topic rules
        kinds = ", ".join(f"'{kind}'" for kind in OPEN_KINDS)
        topics = self._select(
            f"""
            SELECT t.name, t.purpose, t.deliver, t.post, t.max_chars,
                   (SELECT COUNT(*) FROM messages m
                    WHERE m.topic = t.name AND m.acked_at IS NULL
                      AND m.kind IN ({kinds})) AS open
            FROM topics t ORDER BY t.name
            """
        )
        for topic in topics:
            topic["requests"] = self._select(
                f"""
                SELECT id, created_at, from_session,
                       substr(CASE subject WHEN '' THEN body ELSE subject END, 1, 140)
                           AS title
                FROM messages
                WHERE topic = ? AND acked_at IS NULL AND kind IN ({kinds})
                ORDER BY id LIMIT ?
                """,
                (topic["name"], _MAX_REQUESTS),
            )
        return topics

    def _read_roster(self) -> dict:
        """Re-read agents, claims, topics and worktrees, returning only what differs."""
        if self._session_cols != _NEW_SESSION_COLUMNS:
            cols = {r["name"] for r in self._select("PRAGMA table_info(sessions)")}
            self._session_cols = (
                _NEW_SESSION_COLUMNS
                if set(_NEW_SESSION_COLUMNS.split(", ")) <= cols
                else "0 AS turn_managed, '' AS host_pid, '' AS summary_at, "
                "'' AS acted_at, 0 AS blocked_on"
            )
        agents = {
            row["id"]: row
            for row in self._select(
                "SELECT id, name, provider, model, role, cwd, branch, status, summary, "
                f"created_at, heartbeat_at, {self._session_cols} FROM sessions "
                "ORDER BY heartbeat_at DESC LIMIT ?",
                (_MAX_AGENTS,),
            )
        }
        worktrees = _git_worktrees(self.bus_dir)
        roots = [w["path"] for w in worktrees]
        host_pids: dict[str, str] = {}
        for agent_id, row in agents.items():
            row["topics"] = []
            row["worktree"] = _worktree_of(roots, row.pop("cwd"))
            row["turn_managed"] = bool(row.get("turn_managed"))
            row["summary_old"] = _summary_is_old(row)
            del row["acted_at"]  # it moves with every tool call
            raw_pid = row.pop("host_pid", "") or ""
            host_pids[agent_id] = raw_pid
            row["alive"] = _pid_alive(raw_pid)
        for sub in self._select("SELECT session_id, topic FROM subscriptions"):
            if sub["session_id"] in agents:
                agents[sub["session_id"]]["topics"].append(sub["topic"])
        # A claim on an unanswered request carries the topic it was posted to.
        claims = self._select(
            "SELECT c.resource, c.session_id, c.note, c.claimed_at, c.expires_at, "
            "m.topic FROM claims c LEFT JOIN messages m "
            "ON c.resource LIKE 'request:%' AND m.acked_at IS NULL "
            "AND m.id = CAST(substr(c.resource, 9) AS INTEGER) "
            "ORDER BY c.claimed_at DESC LIMIT ?",
            (_MAX_CLAIMS,),
        )
        topics = self._read_topics()

        changes: dict = {}
        updated, seen = [], []
        for agent_id, row in agents.items():
            old = self._agents.get(agent_id)
            if old == row:
                continue
            if old is not None and {**old, "heartbeat_at": row["heartbeat_at"]} == row:
                seen.append([agent_id, row["heartbeat_at"]])
            else:
                updated.append(row)
        removed = [agent_id for agent_id in self._agents if agent_id not in agents]
        if updated:
            changes["agents"] = updated
        if seen:
            changes["seen"] = seen
        if removed:
            changes["removed"] = removed
        if claims != self._claims:
            changes["claims"] = claims
        if topics != self._topics:
            changes["topics"] = topics
        if worktrees != self._worktrees:
            changes["worktrees"] = worktrees
        self._agents = agents
        self._host_pids = host_pids
        self._claims = claims
        self._topics = topics
        self._worktrees = worktrees
        self._roster_dirty = False
        now = time.monotonic()
        self._roster_at = now
        self._liveness_at = now
        return changes

    def _liveness_event(self) -> tuple[str, dict] | None:
        """Detect local active sessions whose host process exited without writing to bus.db."""
        if (
            self._state != "ready"
            or not self._host_pids
            or time.monotonic() - self._liveness_at < _LIVENESS_SECONDS
        ):
            return None
        self._liveness_at = time.monotonic()
        changed = []
        for agent_id, raw_pid in self._host_pids.items():
            if not raw_pid:
                continue
            row = self._agents.get(agent_id)
            if row is None or row["status"] != "active":
                continue
            alive = _pid_alive(raw_pid)
            if alive != row.get("alive"):
                row["alive"] = alive
                changed.append(row)
        return ("changes", {"agents": changed}) if changed else None

    def _refresh(self) -> tuple[str, dict] | None:
        """Read whatever changed; return the event that describes it, if any."""
        was_state, was_ino = self._state, self._ino
        changes: dict = {}
        try:
            if not self._open_db():
                return (
                    ("snapshot", self._snapshot()) if was_state != "missing" else None
                )
            sig = (
                os.fstat(self._probe_fd).st_size,
                os.pread(self._probe_fd, 28, 0)[24:],
            )
            if sig != self._sig:
                self._messages_dirty = self._roster_dirty = True
            if not (self._messages_dirty or self._roster_dirty):
                return self._liveness_event()

            stranger = False
            if self._messages_dirty:
                messages = self._read_messages()
                if messages:
                    changes["messages"] = messages
                stranger = any(m["from_session"] not in self._agents for m in messages)
            due = time.monotonic() - self._roster_at >= _ROSTER_SECONDS
            if self._roster_dirty and (due or stranger):
                acked = self._read_acks()
                if acked:
                    changes["acked"] = acked
                changes.update(self._read_roster())
            self._sig = sig
            self._state = "ready"
        except (OSError, sqlite3.Error) as exc:
            text = str(exc).lower()
            if "locked" in text or "busy" in text:
                # A writer holds the file. Deliver what was read before that; the
                # signature is still the old one, so the next tick reads the rest.
                ready = self._state == "ready" and changes
                return ("changes", changes) if ready else None
            self._close_db()
            self._forget()
            self._state = (
                "outdated" if "no such column: topic" in text else "unreadable"
            )
            return ("snapshot", self._snapshot()) if was_state != self._state else None
        if was_state != "ready" or was_ino != self._ino:
            return "snapshot", self._snapshot()
        return ("changes", changes) if changes else None

    def _snapshot(self) -> dict:
        return {
            "version": __version__,
            "state": self._state,
            "bus": f"{self.db_path}:{self._ino}",
            "project": os.path.basename(os.path.dirname(self.bus_dir)),
            "agents": list(self._agents.values()),
            "claims": self._claims,
            "topics": self._topics,
            "worktrees": self._worktrees,
            "messages": self._messages,
        }

    # -- streaming -----------------------------------------------------------

    def _broadcast(self, event: bytes) -> None:
        for client in list(self._clients):
            try:
                client.put_nowait(event)
            except queue.Full:
                # Too slow to follow: end its stream; the page reconnects with
                # a fresh snapshot instead of making the server buffer for it.
                self._end(client)

    def _end(self, client: queue.Queue) -> None:
        self._clients.discard(client)
        while not client.empty():
            client.get_nowait()
        client.put_nowait(None)

    def _poll(self) -> None:
        while True:
            with self._wake:
                while not self._clients and not self._stopped:
                    self._wake.wait()
                if self._stopped:
                    return
                event = self._refresh()
                if event is not None:
                    self._broadcast(_encode_event(*event))
            time.sleep(_POLL_SECONDS)

    def subscribe(self) -> queue.Queue | None:
        """Return a queue primed with a snapshot, or None when at capacity."""
        client: queue.Queue = queue.Queue(maxsize=_CLIENT_BACKLOG)
        with self._wake:
            if len(self._clients) >= _MAX_STREAMS or self._stopped:
                return None
            event = self._refresh()
            if event is not None:
                self._broadcast(_encode_event(*event))
            client.put_nowait(_encode_event("snapshot", self._snapshot()))
            self._clients.add(client)
            self._wake.notify_all()
        return client

    def unsubscribe(self, client: queue.Queue) -> None:
        with self._lock:
            self._clients.discard(client)

    def close(self) -> None:
        with self._wake:
            self._stopped = True
            for client in list(self._clients):
                self._end(client)
            self._close_db()
            self._wake.notify_all()

    # -- on-demand detail ----------------------------------------------------

    def message(self, msg_id: int) -> dict | None:
        with self._lock:
            if not self._open_db():
                return None
            rows = self._select(
                f"SELECT {_MESSAGE_COLUMNS}, substr(body, 1, ?) AS body, refs_json "
                "FROM messages WHERE id = ?",
                (_MAX_BODY_CHARS, msg_id),
            )
            if not rows:
                return None
            thread = self._select(
                f"SELECT {_MESSAGE_COLUMNS} FROM messages WHERE thread_id = ? "
                "ORDER BY id DESC LIMIT ?",
                (rows[0]["thread_id"], _MAX_THREAD),
            )
        msg = rows[0]
        msg["refs"] = json.loads(msg.pop("refs_json") or "[]")
        return {"message": msg, "thread": thread[::-1]}

    def older(self, before: int) -> dict:
        with self._lock:
            rows = (
                self._select(
                    f"SELECT {_MESSAGE_COLUMNS} FROM messages WHERE id < ? "
                    "ORDER BY id DESC LIMIT ?",
                    (before, _HISTORY),
                )
                if self._open_db()
                else []
            )
        return {"messages": rows[::-1], "more": len(rows) == _HISTORY}


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "agent-bus"
    sys_version = ""
    # Also bounds how long a write to a stalled tab can block its thread.
    timeout = 30
    server: _LiveServer

    def log_message(self, *args) -> None:
        pass

    def _reply(self, status: int, content_type: str, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for name, value in _SECURITY_HEADERS:
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def _reply_json(self, status: int, data: dict) -> None:
        body = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
        self._reply(
            status, "application/json; charset=utf-8", body.encode("utf-8", "replace")
        )

    def do_GET(self) -> None:
        # A rebound DNS name reaches loopback but still carries its own Host.
        port = self.server.server_address[1]
        if self.headers.get("Host") not in (f"127.0.0.1:{port}", f"localhost:{port}"):
            return self._reply_json(403, {"error": "unexpected Host header"})
        url = urlsplit(self.path)
        if url.path in _ASSETS:
            name, content_type = _ASSETS[url.path]
            return self._reply(200, content_type, (_ASSET_DIR / name).read_bytes())
        if self.headers.get("Sec-Fetch-Site", "none") not in ("same-origin", "none"):
            return self._reply_json(403, {"error": "cross-site request"})
        if url.path == "/events":
            return self._stream()
        if url.path in ("/api/message", "/api/older"):
            return self._detail(url.path, parse_qs(url.query))
        return self._reply_json(404, {"error": "not found"})

    def _detail(self, path: str, query: dict[str, list[str]]) -> None:
        try:
            msg_id = int(query["id"][0])
            if not 0 <= msg_id < 2**63:
                raise ValueError
        except (KeyError, ValueError):
            return self._reply_json(400, {"error": "id must be a message number"})
        feed = self.server.feed
        try:
            data = (
                feed.message(msg_id) if path == "/api/message" else feed.older(msg_id)
            )
        except (OSError, sqlite3.Error) as exc:
            return self._reply_json(503, {"error": str(exc)})
        if data is None:
            return self._reply_json(404, {"error": "no such message"})
        return self._reply_json(200, data)

    def _stream(self) -> None:
        self.close_connection = True
        client = self.server.feed.subscribe()
        if client is None:
            return self._reply_json(503, {"error": "too many open viewers"})
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Connection", "close")
            for name, value in _SECURITY_HEADERS:
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(b"retry: 1000\n\n")
            while True:
                try:
                    event = client.get(timeout=_KEEPALIVE_SECONDS)
                except queue.Empty:
                    event = b": keepalive\n\n"
                if event is None:
                    return
                self.wfile.write(event)
        except OSError:
            pass  # The tab closed.
        finally:
            self.server.feed.unsubscribe(client)


class _LiveServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, port: int, bus_dir: str) -> None:
        # First, because a failed bind calls server_close(), which closes the feed.
        self.feed = LiveFeed(bus_dir)
        super().__init__(("127.0.0.1", port), _Handler)

    def server_bind(self) -> None:
        # HTTPServer.server_bind() resolves the host's FQDN, which can stall on DNS.
        TCPServer.server_bind(self)

    def handle_error(self, request, client_address) -> None:
        if not isinstance(sys.exc_info()[1], OSError):
            super().handle_error(request, client_address)

    def server_close(self) -> None:
        super().server_close()
        self.feed.close()


def make_server(bus_dir: str, port: int | None = None) -> _LiveServer:
    """Bind on loopback. Without an explicit port, take the first free one."""
    if port is not None:
        if not 0 <= port <= 65535:
            raise ValueError(f"port must be between 0 and 65535 (got {port})")
        try:
            return _LiveServer(port, bus_dir)
        except OSError as exc:
            raise RuntimeError(f"cannot listen on port {port}: {exc.strerror}") from exc
    for candidate in range(DEFAULT_PORT, DEFAULT_PORT + _PORT_ATTEMPTS):
        try:
            return _LiveServer(candidate, bus_dir)
        except OSError:
            continue
    return _LiveServer(0, bus_dir)


def _can_open_browser() -> bool:
    # Without a display, webbrowser may launch a text browser in this terminal.
    return sys.platform in ("darwin", "win32") or bool(
        os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY")
    )


def serve_live(
    bus_dir: str,
    *,
    port: int | None = None,
    open_browser: bool = True,
    as_json: bool = False,
) -> None:
    """Serve the live map until interrupted."""
    server = make_server(bus_dir, port)
    url = f"http://127.0.0.1:{server.server_address[1]}/"
    if as_json:
        print(json.dumps({"url": url, "bus_dir": bus_dir}), flush=True)
    else:
        print(f"live map: {url}\nbus: {bus_dir}\nCtrl-C to stop", flush=True)
    if open_browser and _can_open_browser():
        import webbrowser

        webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
