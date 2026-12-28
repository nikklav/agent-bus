"""Tests for agent-bus cross-agent SQLite coordination ledger."""

from __future__ import annotations

import io
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import pytest

from agent_bus import AgentBus
from agent_bus import cli as bus_mod

CLI_PATH = Path(bus_mod.__file__).resolve()


@pytest.fixture
def bus(tmp_path):
    return AgentBus(tmp_path / "bus")


def test_register_address_by_name_or_id_and_unread_tracking(bus):
    claude = bus.register(name="claude-backend", provider="claude-code", role="backend")
    agy = bus.register(name="agy-maps", provider="antigravity", role="maps")

    # Send by name, reply by session id; thread_id carries across reply_to.
    req = bus.send(
        from_ref="claude-backend",
        to_ref="agy-maps",
        kind="request",
        subject="api contract",
        body="Expose next_cursor on paginated responses?",
        refs=["backend/api.py"],
    )
    assert req["to_name"] == "agy-maps"
    assert req["refs"] == ["backend/api.py"]

    # Broadcast reaches everyone except sender.
    bcast = bus.send(from_ref=claude["id"], to_ref="all", body="Rebased main")
    assert bcast["to_name"] == "all"

    unread = bus.inbox(session_ref=agy["id"], unread_only=True, mark_read=True)
    assert [m["id"] for m in unread] == [req["id"], bcast["id"]]
    assert bus.inbox(session_ref="agy-maps", unread_only=True) == []

    # Reply inherits thread_id from parent message and auto-acks the parent request.
    rep = bus.send(
        from_ref="agy-maps",
        to_ref=claude["id"],
        kind="reply",
        reply_to=req["id"],
        body="Done, wired into frontend.",
    )
    assert rep["thread_id"] == req["thread_id"]
    thread = bus.get_thread(req["thread_id"])
    assert [m["id"] for m in thread] == [req["id"], rep["id"]]
    assert thread[0]["acked_at"] is not None


def test_sync_returns_peers_unread_claims_and_notes_in_one_call(bus):
    bus.register(name="claude-backend", provider="claude-code")
    bus.register(name="agy-maps", provider="antigravity")
    bus.claim(session_ref="claude-backend", resource="file:api.py")
    bus.note_set(session_ref="claude-backend", key="contract", value="field added")
    msg = bus.send(
        from_ref="claude-backend", to_ref="agy-maps", kind="request", body="check"
    )

    snap = bus.sync(session_ref="agy-maps", mark_read=True)
    assert [p["name"] for p in snap["peers"]] == ["claude-backend"]
    assert [m["id"] for m in snap["unread"]] == [msg["id"]]
    assert [c["resource"] for c in snap["claims"]] == ["file:api.py"]
    assert [n["key"] for n in snap["notes"]] == ["contract"]
    assert bus.sync(session_ref="agy-maps")["unread"] == []


def test_wait_on_thread_ignores_already_read_messages(bus):
    bus.register(name="codex-1", provider="codex")
    bus.register(name="claude-1", provider="claude-code")
    req = bus.send(
        from_ref="codex-1", to_ref="claude-1", kind="request", body="round 1"
    )
    bus.send(
        from_ref="claude-1",
        to_ref="codex-1",
        kind="reply",
        reply_to=req["id"],
        body="reply 1",
    )
    first = bus.inbox(session_ref="codex-1", unread_only=True, mark_read=True)
    assert len(first) == 1
    assert (
        bus.wait_for_messages(
            session_ref="codex-1",
            thread_id=req["thread_id"],
            timeout=0.05,
            poll_interval=0.02,
        )
        == []
    )


def test_wait_unblocks_when_peer_replies(bus):
    bus.register(name="codex-1", provider="codex")
    bus.register(name="claude-1", provider="claude-code")
    req = bus.send(
        from_ref="codex-1", to_ref="claude-1", kind="request", body="Review diff?"
    )

    def _peer_reply():
        time.sleep(0.12)
        bus.send(
            from_ref="claude-1",
            to_ref="codex-1",
            kind="reply",
            reply_to=req["id"],
            body="Looks clean.",
        )

    t = threading.Thread(target=_peer_reply)
    t.start()
    try:
        got = bus.wait_for_messages(
            session_ref="codex-1",
            reply_to=req["id"],
            timeout=3.0,
            poll_interval=0.03,
        )
    finally:
        t.join()

    assert len(got) == 1
    assert got[0]["body"] == "Looks clean."


def test_wait_returns_empty_on_timeout(bus):
    bus.register(name="codex-1", provider="codex")
    assert (
        bus.wait_for_messages(session_ref="codex-1", timeout=0.05, poll_interval=0.02)
        == []
    )


def test_scratchpad_notes_enforce_optimistic_version(bus):
    bus.register(name="a", provider="claude-code")
    bus.register(name="b", provider="antigravity")

    v1 = bus.note_set(session_ref="a", key="plan", value="step 1")
    assert v1["version"] == 1

    with pytest.raises(ValueError, match="version conflict"):
        bus.note_set(session_ref="b", key="plan", value="clobber", expect_version=0)

    v2 = bus.note_set(session_ref="b", key="plan", value="step 1 + 2", expect_version=1)
    assert v2["version"] == 2
    assert bus.note_get("plan")["updated_by"] == "b"


def test_claims_block_conflicting_session_and_release_on_leave(bus):
    bus.register(name="claude-1", provider="claude-code")
    bus.register(name="agy-1", provider="antigravity")

    bus.claim(session_ref="claude-1", resource="file:app.tsx", note="ui edit")
    with pytest.raises(RuntimeError, match="claimed by claude-1"):
        bus.claim(session_ref="agy-1", resource="file:app.tsx")

    left = bus.leave(session_ref="claude-1", summary="done")
    assert left["status"] == "done"
    assert left["released_claims"] == 1

    taken = bus.claim(session_ref="agy-1", resource="file:app.tsx")
    assert taken["holder_name"] == "agy-1"


def test_concurrent_writers_never_lose_messages(bus):
    for i in range(4):
        bus.register(name=f"worker-{i}", provider="codex")

    def _send_batch(worker_idx: int) -> None:
        for n in range(15):
            bus.send(
                from_ref=f"worker-{worker_idx}",
                to_ref="all",
                body=f"msg {worker_idx}-{n}",
            )

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(_send_batch, i) for i in range(4)]
        for f in futures:
            f.result()

    assert len(bus.recent_log(limit=100)) == 60


def test_cli_roundtrip_json(tmp_path):
    bus_dir = str(tmp_path / "cli-bus")

    def _run(
        *args: str, expected_rc: int = 0, env_extra: dict[str, str] | None = None
    ) -> str:
        env = {**os.environ, **(env_extra or {})}
        proc = subprocess.run(
            [sys.executable, str(CLI_PATH), "--bus-dir", bus_dir, "--json", *args],
            capture_output=True,
            text=True,
            check=False,
            env=env,
        )
        assert proc.returncode == expected_rc, proc.stderr
        return proc.stdout

    reg_a = json.loads(
        _run("register", "--name", "claude-a", "--provider", "claude-code")
    )
    reg_b = json.loads(_run("register", "--name", "agy-b", "--provider", "antigravity"))
    assert reg_a["id"].startswith("s-")
    assert reg_b["name"] == "agy-b"

    sent = json.loads(
        _run(
            "send",
            "--to",
            "agy-b",
            "--kind",
            "request",
            "ping",
            env_extra={"AGENT_BUS_AS": "claude-a"},
        )
    )
    snap = json.loads(_run("sync", "--mark-read", env_extra={"AGENT_BUS_AS": "agy-b"}))
    assert [p["name"] for p in snap["peers"]] == ["claude-a"]
    assert [m["id"] for m in snap["unread"]] == [sent["id"]]

    _run("sync", expected_rc=1, env_extra={"AGENT_BUS_AS": ""})
    _run(
        "wait", "--as", "agy-b", "--timeout", "0.05", "--poll", "0.02", expected_rc=124
    )


def test_prune_detaches_reply_to_and_register_rejects_duplicate_id(bus):
    a = bus.register(name="claude-a", provider="claude-code", session_id="s-custom01")
    bus.register(name="agy-b", provider="antigravity")
    with pytest.raises(ValueError, match="already belongs to name"):
        bus.register(name="codex-c", provider="codex", session_id=a["id"])

    req = bus.send(from_ref="claude-a", to_ref="agy-b", kind="request", body="old")
    rep = bus.send(
        from_ref="agy-b",
        to_ref="claude-a",
        kind="reply",
        reply_to=req["id"],
        body="recent",
    )
    conn = bus._connect()
    try:
        conn.execute(
            "UPDATE messages SET created_at = '2020-01-01T00:00:00.000000Z' WHERE id = ?",
            (req["id"],),
        )
    finally:
        conn.close()

    pruned = bus.prune(days=7)
    assert pruned["messages"] == 1
    remaining = bus.get_thread(req["thread_id"])
    assert [m["id"] for m in remaining] == [rep["id"]]
    assert remaining[0]["reply_to"] is None


def test_register_and_sync_batch_claims_notes_and_send_wait(tmp_path):
    bus_dir = str(tmp_path / "fast-bus")
    bus = AgentBus(bus_dir)
    bus.register(name="claude-a", provider="claude-code")
    bus.register(name="agy-b", provider="antigravity")
    bus.note_set(session_ref="claude-a", key="k1", value="v1")
    bus.note_set(session_ref="claude-a", key="k2", value="v2")
    bus.claim(session_ref="claude-a", resource="file:b.py")

    with pytest.raises(RuntimeError, match="claimed by claude-a"):
        bus.claim_many(session_ref="agy-b", resources=["file:a.py", "file:b.py"])
    assert [c["resource"] for c in bus.list_claims()] == ["file:b.py"]

    assert [n["value"] for n in bus.note_get_many(["k1", "k2"])] == ["v1", "v2"]
    bus.claim_many(session_ref="agy-b", resources=["file:c.py", "file:d.py"])
    assert bus.release(session_ref="agy-b", resources=["file:c.py", "file:d.py"]) == 2

    sent = bus.send(from_ref="claude-a", to_ref="agy-b", kind="request", body="ready?")
    proc = subprocess.run(
        [
            sys.executable,
            str(CLI_PATH),
            "--bus-dir",
            bus_dir,
            "--json",
            "register",
            "--name",
            "agy-b",
            "--provider",
            "antigravity",
            "--sync",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    snap = json.loads(proc.stdout)
    assert [p["name"] for p in snap["peers"]] == ["claude-a"]
    assert [m["id"] for m in snap["unread"]] == [sent["id"]]

    def _reply_on_arrival():
        msgs = bus.wait_for_messages(session_ref="claude-a", timeout=30)
        bus.send(
            from_ref="claude-a",
            to_ref="agy-b",
            kind="reply",
            reply_to=msgs[-1]["id"],
            body="all good",
        )

    t = threading.Thread(target=_reply_on_arrival)
    t.start()
    try:
        proc2 = subprocess.run(
            [
                sys.executable,
                str(CLI_PATH),
                "--bus-dir",
                bus_dir,
                "--json",
                "send",
                "--as",
                "agy-b",
                "--to",
                "claude-a",
                "--kind",
                "request",
                "--wait",
                "3",
                "--poll",
                "0.03",
                "check this",
            ],
            capture_output=True,
            text=True,
            check=True,
        )
    finally:
        t.join()
    payload = json.loads(proc2.stdout)
    assert payload["sent"]["body"] == "check this"
    assert [r["body"] for r in payload["replies"]] == ["all good"]


def test_find_git_dirs_resolves_worktree_commondir(tmp_path):
    main_git = tmp_path / "repo" / ".git"
    wt_gitdir = main_git / "worktrees" / "wt1"
    wt_gitdir.mkdir(parents=True)
    (wt_gitdir / "commondir").write_text("../..\n", encoding="utf-8")
    (wt_gitdir / "HEAD").write_text("ref: refs/heads/feat-x\n", encoding="utf-8")

    wt_dir = tmp_path / "repo-wt1"
    nested = wt_dir / "backend" / "core"
    nested.mkdir(parents=True)
    (wt_dir / ".git").write_text(f"gitdir: {wt_gitdir}\n", encoding="utf-8")

    git_dir, common_dir = bus_mod._find_git_dirs(str(nested))
    assert git_dir == str(wt_gitdir)
    assert common_dir == str(main_git)


def test_filtered_mark_read_does_not_skip_interleaved_peer_message(bus):
    bus.register(name="a", provider="claude-code")
    bus.register(name="b", provider="antigravity")
    bus.register(name="c", provider="codex")

    req = bus.send(from_ref="a", to_ref="b", kind="request", body="question")
    interleaved = bus.send(from_ref="c", to_ref="a", kind="note", body="urgent from c")
    rep = bus.send(
        from_ref="b", to_ref="a", kind="reply", reply_to=req["id"], body="answer"
    )

    got = bus.inbox(session_ref="a", reply_to=req["id"], mark_read=True)
    assert [m["id"] for m in got] == [rep["id"]]
    unread = bus.inbox(session_ref="a", unread_only=True, mark_read=True)
    assert interleaved["id"] in [m["id"] for m in unread]


def test_install_skill_creates_skill_symlink_and_gitignore(tmp_path):
    repo = tmp_path / "sample-repo"
    repo.mkdir()
    (repo / ".gitignore").write_text("*.pyc\n", encoding="utf-8")

    res = bus_mod.install_skill(repo_dir=str(repo))
    skill_file = Path(res["skill_path"])
    assert skill_file.is_file()
    assert "agent-bus" in skill_file.read_text(encoding="utf-8")

    claude_link = Path(res["claude_link"])
    assert claude_link.is_symlink()
    assert (claude_link / "SKILL.md").read_text(
        encoding="utf-8"
    ) == skill_file.read_text(encoding="utf-8")
    assert res["gitignore_updated"] is True
    assert "/.agent-bus/" in (repo / ".gitignore").read_text(encoding="utf-8")

    # Running a second time is idempotent and does not duplicate the .gitignore entry.
    res2 = bus_mod.install_skill(repo_dir=str(repo))
    assert res2["gitignore_updated"] is False
    assert (repo / ".gitignore").read_text(encoding="utf-8").count("/.agent-bus/") == 1


def test_global_install_skill_and_hooks_idempotent(tmp_path, monkeypatch):
    fake_home = tmp_path / "home"
    (fake_home / ".codex").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(fake_home))

    res = bus_mod.install_skill(global_install=True)
    assert Path(res["skill_path"]).is_file()
    assert Path(res["claude_link"]).is_symlink()
    assert Path(res["codex_link"]).is_symlink()
    assert not (fake_home / ".gitignore").exists()

    # Repo hooks preserve existing settings.json keys and install git pre-commit guard.
    repo = tmp_path / "hook-repo"
    (repo / ".git").mkdir(parents=True)
    (repo / ".claude").mkdir(parents=True)
    (repo / ".claude" / "settings.json").write_text(
        json.dumps({"permissions": {"allow": ["Bash"]}}), encoding="utf-8"
    )
    h1 = bus_mod.install_hooks(repo_dir=str(repo), git_pre_commit=True)
    assert h1["claude_hook_added"] is True
    assert h1["git_hook_added"] is True
    saved = json.loads((repo / ".claude" / "settings.json").read_text(encoding="utf-8"))
    assert saved["permissions"] == {"allow": ["Bash"]}
    assert "agent-bus check" in json.dumps(saved["hooks"]["UserPromptSubmit"])
    hook_file = Path(h1["git_hook_path"])
    assert hook_file.is_file() and os.access(hook_file, os.X_OK)

    # Idempotent on second run.
    h2 = bus_mod.install_hooks(repo_dir=str(repo), git_pre_commit=True)
    assert h2["claude_hook_added"] is False
    assert h2["git_hook_added"] is False


def test_v1_schema_migrates_cleanly_to_v2(tmp_path):
    bus_dir = tmp_path / "legacy-v1"
    bus_dir.mkdir()
    db_file = bus_dir / "bus.db"
    conn = sqlite3.connect(db_file)
    conn.executescript(
        """
        CREATE TABLE sessions (
            id TEXT PRIMARY KEY, name TEXT UNIQUE NOT NULL, provider TEXT NOT NULL,
            model TEXT NOT NULL DEFAULT '', role TEXT NOT NULL DEFAULT '',
            cwd TEXT NOT NULL DEFAULT '', branch TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'active', summary TEXT NOT NULL DEFAULT '',
            last_seen_msg_id INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL, heartbeat_at TEXT NOT NULL
        );
        CREATE TABLE messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT, thread_id TEXT NOT NULL,
            reply_to INTEGER, from_session TEXT NOT NULL, to_session TEXT,
            kind TEXT NOT NULL DEFAULT 'note', subject TEXT NOT NULL DEFAULT '',
            body TEXT NOT NULL, refs_json TEXT NOT NULL DEFAULT '[]',
            created_at TEXT NOT NULL, acked_at TEXT
        );
        CREATE TABLE notes (
            key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_by TEXT NOT NULL,
            version INTEGER NOT NULL DEFAULT 1, updated_at TEXT NOT NULL
        );
        CREATE TABLE claims (
            resource TEXT PRIMARY KEY, session_id TEXT NOT NULL,
            note TEXT NOT NULL DEFAULT '', claimed_at TEXT NOT NULL, expires_at TEXT NOT NULL
        );
        INSERT INTO sessions VALUES (
            's-1', 'claude-a', 'claude-code', '', '', '', '', 'active', '', 0,
            '2026-12-15T00:00:00.000000Z', '2026-12-15T00:00:00.000000Z'
        );
        INSERT INTO messages (thread_id, from_session, to_session, kind, subject, body, refs_json, created_at)
        VALUES ('t-1', 's-1', NULL, 'note', 'legacy', 'hello from v1', '[]', '2026-12-15T00:00:00.000000Z');
        PRAGMA user_version = 1;
        """
    )
    conn.close()

    bus = AgentBus(bus_dir)
    bus.register(name="codex-b", provider="codex", topics=["auth"])
    assert [m["body"] for m in bus.recent_log()] == ["hello from v1"]
    bus.send(from_ref="claude-a", to_ref="#auth", body="migrated topic msg")
    assert len(bus.get_topic("auth")) == 1


def test_topics_deliver_only_to_subscribers(bus):
    bus.register(name="publisher", provider="claude-code")
    bus.register(name="sub-auth", provider="codex", topics=["auth"])
    bus.register(name="other-ui", provider="antigravity", topics=["ui"])

    msg = bus.send(
        from_ref="publisher",
        to_ref="#auth",
        kind="decision",
        subject="JWT expiry",
        body="Use 15m access tokens",
    )
    assert msg["to_name"] == "#auth"

    # Subscriber receives it; non-subscriber on #ui does not get spammed.
    assert [m["id"] for m in bus.inbox(session_ref="sub-auth", unread_only=True)] == [
        msg["id"]
    ]
    assert bus.inbox(session_ref="other-ui", unread_only=True) == []

    # Dynamic subscribe / unsubscribe.
    assert bus.subscribe(session_ref="other-ui", topics=["#auth", "api"]) == [
        "api",
        "auth",
        "ui",
    ]
    assert bus.unsubscribe(session_ref="other-ui", topics=["ui"]) == ["api", "auth"]


def test_path_directory_and_glob_claim_overlaps_and_check_claims(tmp_path):
    empty_bus = AgentBus(tmp_path / "nonexistent-bus")
    # Fast path: check_claims returns [] without creating bus.db on disk.
    assert empty_bus.check_claims(["src/api/users.py"]) == []
    assert not os.path.exists(empty_bus.db_path)

    bus = AgentBus(tmp_path / "claim-bus")
    bus.register(name="claude-1", provider="claude-code")
    bus.register(name="codex-2", provider="codex")

    # Directory claim blocks nested files (with or without file: prefix), not sibling prefix names.
    bus.claim(session_ref="claude-1", resource="file:src/api/", note="refactoring api")
    with pytest.raises(RuntimeError, match="conflicts with 'file:src/api/'"):
        bus.claim(session_ref="codex-2", resource="src/api/v2/users.py")
    # Sibling directory with shared string prefix must NOT false-positive.
    bus.claim(session_ref="codex-2", resource="src/api_v2/users.py")
    # Different scheme must NOT collide with file namespace.
    bus.claim(session_ref="codex-2", resource="db:src/api")

    # Glob claim blocks matching nested paths at zero or more directory levels.
    bus.claim(session_ref="claude-1", resource="frontend/**/*.tsx")
    with pytest.raises(RuntimeError, match="conflicts with"):
        bus.claim(session_ref="codex-2", resource="frontend/App.tsx")
    with pytest.raises(RuntimeError, match="conflicts with"):
        bus.claim(session_ref="codex-2", resource="frontend/components/Button.tsx")
    bus.claim(session_ref="codex-2", resource="frontend/utils/format.ts")

    # check_claims excludes own claims and reports peer conflicts.
    assert bus.check_claims(["src/api/items.py"], exclude_session="claude-1") == []
    conflicts = bus.check_claims(
        ["src/api/items.py", "README.md"], exclude_session="codex-2"
    )
    assert [c["target"] for c in conflicts] == ["src/api/items.py"]


def test_passive_check_dead_peer_warning_search_and_export(tmp_path):
    bus_dir = str(tmp_path / "feature-bus")

    # CLI check before DB exists prints 0 bytes and exits 0.
    p0 = subprocess.run(
        [
            sys.executable,
            str(CLI_PATH),
            "--bus-dir",
            bus_dir,
            "check",
            "--if-registered",
        ],
        capture_output=True,
        text=True,
        check=True,
        env={**os.environ, "AGENT_BUS_AS": ""},
    )
    assert p0.stdout == ""

    bus = AgentBus(bus_dir)
    bus.register(name="claude-a", provider="claude-code", role="backend")
    bus.register(name="codex-b", provider="codex", role="frontend")
    bus.note_set(
        session_ref="claude-a",
        key="pagination-spec",
        value="Return next_cursor and 100%_coverage on /items",
    )
    bus.send(
        from_ref="claude-a",
        to_ref="codex-b",
        kind="request",
        subject="wire next_cursor",
        body="Check backend/items.py --reply-to flag",
        refs=["backend/items.py"],
    )

    # CLI check prints unread once, then 0 bytes when already marked read.
    p1 = subprocess.run(
        [
            sys.executable,
            str(CLI_PATH),
            "--bus-dir",
            bus_dir,
            "check",
            "--as",
            "codex-b",
            "--mark-read",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "[agent-bus] 1 unread for codex-b:" in p1.stdout
    p2 = subprocess.run(
        [
            sys.executable,
            str(CLI_PATH),
            "--bus-dir",
            bus_dir,
            "check",
            "--as",
            "codex-b",
            "--mark-read",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert p2.stdout == ""

    # Search handles punctuation, %, _, flags, and file paths without syntax errors.
    hits = bus.search("next_cursor 100%_coverage --reply-to backend/items.py")
    assert len(hits["notes"]) == 1
    assert hits["notes"][0]["key"] == "pagination-spec"
    assert len(hits["messages"]) == 1

    # Export produces clean Markdown summary.
    md = bus.export_markdown()
    assert "# Agent Bus Export" in md
    assert "pagination-spec" in md
    assert "wire next_cursor" in md

    # Leaving marks codex-b done; send --wait to a done peer warns and skips blocking.
    bus.leave(session_ref="codex-b", summary="finished")
    t0 = time.monotonic()
    p_dead = subprocess.run(
        [
            sys.executable,
            str(CLI_PATH),
            "--bus-dir",
            bus_dir,
            "send",
            "--as",
            "claude-a",
            "--to",
            "codex-b",
            "--wait",
            "5",
            "still there?",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert p_dead.returncode == 124
    assert (time.monotonic() - t0) < 1.5
    assert "status=done" in p_dead.stdout


def test_mcp_stdio_server_jsonl_and_content_length_framing(tmp_path):
    bus = AgentBus(tmp_path / "mcp-bus")

    # 1. Newline-delimited JSON-RPC 2.0 (MCP standard stdio framing)
    requests = [
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "2024-11-05"},
        },
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "bus_register",
                "arguments": {
                    "name": "claude-mcp",
                    "provider": "claude-code",
                    "topics": ["api"],
                },
            },
        },
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "bus_register",
                "arguments": {
                    "name": "codex-mcp",
                    "provider": "codex",
                    "topics": ["api"],
                },
            },
        },
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "bus_send",
                "arguments": {
                    "as_session": "claude-mcp",
                    "to": "#api",
                    "kind": "request",
                    "body": "schema ready",
                },
            },
        },
        {
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "bus_sync",
                "arguments": {"as_session": "codex-mcp", "mark_read": True},
            },
        },
        {
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "name": "bus_claim",
                "arguments": {
                    "action": "claim",
                    "as_session": "claude-mcp",
                    "resources": ["src/schema/"],
                },
            },
        },
        {
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": {
                "name": "bus_claim",
                "arguments": {
                    "action": "claim",
                    "as_session": "codex-mcp",
                    "resources": ["src/schema/models.py"],
                },
            },
        },
    ]
    in_buf = io.BytesIO("".join(json.dumps(r) + "\n" for r in requests).encode("utf-8"))
    out_buf = io.BytesIO()
    assert bus_mod.serve_mcp(bus, in_stream=in_buf, out_stream=out_buf) == 0

    responses = [
        json.loads(line)
        for line in out_buf.getvalue().decode("utf-8").splitlines()
        if line.strip()
    ]
    # Notification produces no response -> 8 responses for 9 messages.
    assert [r["id"] for r in responses] == [1, 2, 3, 4, 5, 6, 7, 8]
    assert responses[0]["result"]["serverInfo"]["name"] == "sqlite-agent-bus"
    assert len(responses[1]["result"]["tools"]) == 6

    sync_payload = json.loads(responses[5]["result"]["content"][0]["text"])
    assert [m["body"] for m in sync_payload["unread"]] == ["schema ready"]

    # Conflicting claim returns MCP tool isError=True without crashing the server.
    assert responses[7]["result"]["isError"] is True
    assert "conflicts with" in responses[7]["result"]["content"][0]["text"]

    # 2. Content-Length header framing compatibility
    ping_bytes = json.dumps({"jsonrpc": "2.0", "id": 99, "method": "ping"}).encode(
        "utf-8"
    )
    cl_in = io.BytesIO(
        f"Content-Length: {len(ping_bytes)}\r\n\r\n".encode("ascii") + ping_bytes
    )
    cl_out = io.BytesIO()
    assert bus_mod.serve_mcp(bus, in_stream=cl_in, out_stream=cl_out) == 0
    raw_resp = cl_out.getvalue()
    assert raw_resp.startswith(b"Content-Length: ")
    body_resp = json.loads(raw_resp.split(b"\r\n\r\n", 1)[1].decode("utf-8"))
    assert body_resp == {"jsonrpc": "2.0", "id": 99, "result": {}}


def test_event_driven_wakeup_ignores_long_poll_interval(bus):
    bus.register(name="waiter", provider="claude-code")
    bus.register(name="sender", provider="codex")

    def _delayed_send():
        time.sleep(0.05)
        # Separate AgentBus instance simulates another process sending and pinging AF_UNIX.
        with AgentBus(bus.bus_dir) as peer_bus:
            peer_bus.send(from_ref="sender", to_ref="waiter", body="instant ping")

    t = threading.Thread(target=_delayed_send)
    t0 = time.perf_counter()
    t.start()
    try:
        # Even with poll_interval=10s, the wake-up must deliver well before the 5s timeout.
        got = bus.wait_for_messages(
            session_ref="waiter",
            timeout=5.0,
            poll_interval=10.0,
        )
    finally:
        t.join()
    elapsed = time.perf_counter() - t0
    assert [m["body"] for m in got] == ["instant ping"]
    assert elapsed < 2.0


def test_idle_hook_check_skips_importing_sqlite3_and_json(tmp_path):
    bus_dir = str(tmp_path / "hook-fast-bus")
    with AgentBus(bus_dir) as bus:
        bus.register(name="claude-hook", provider="claude-code")
        bus.register(name="peer", provider="codex")
        bus.send(from_ref="peer", to_ref="claude-hook", body="first msg")

    # First check drains unread and records the 4-byte SQLite FileChangeCounter stamp.
    p1 = subprocess.run(
        [
            sys.executable,
            str(CLI_PATH),
            "--bus-dir",
            bus_dir,
            "check",
            "--as",
            "claude-hook",
            "--mark-read",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "first msg" in p1.stdout

    # Subsequent idle check must exit 0 with 0 bytes AND without loading sqlite3 or json.
    probe = (
        "import sys; "
        f"sys.path.insert(0, {str(CLI_PATH.parents[1])!r}); "
        "from agent_bus.cli import main; "
        f"rc = main(['--bus-dir', {bus_dir!r}, 'check', '--as', 'claude-hook', '--mark-read']); "
        "assert rc == 0; "
        "assert 'sqlite3' not in sys.modules, 'sqlite3 should not be imported on idle check'; "
        "assert 'json' not in sys.modules, 'json should not be imported on idle check'"
    )
    subprocess.run([sys.executable, "-S", "-c", probe], check=True)

    # As soon as a new message commits, FileChangeCounter advances and check wakes up.
    with AgentBus(bus_dir) as bus:
        bus.send(from_ref="peer", to_ref="claude-hook", body="second msg")
    p2 = subprocess.run(
        [
            sys.executable,
            str(CLI_PATH),
            "--bus-dir",
            bus_dir,
            "check",
            "--as",
            "claude-hook",
            "--mark-read",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "second msg" in p2.stdout


def test_pure_arithmetic_iso_timestamps_match_stdlib_datetime():
    sample_epochs = [
        0,
        951782400,  # 2000-02-29 leap century
        1709208045,  # 2024-02-29 leap year
        1797350000,  # 2026-12-15
        4102444799,  # 2099-12-31T23:59:59
    ]
    for sec in sample_epochs:
        ns = sec * 1_000_000_000 + 123_456_000
        formatted = bus_mod._iso_from_ns(ns)
        expected = (
            datetime.fromtimestamp(sec, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
            + ".123456Z"
        )
        assert formatted == expected
        parsed = bus_mod._parse_iso_epoch(formatted)
        assert abs(parsed - (sec + 0.123456)) < 1e-6


def test_help_flags_after_double_dash_and_main_return_codes(tmp_path, capsys):
    bus_dir = str(tmp_path / "help-bus")
    # C1: main([]) and main(["--help"]) return int codes without raising SystemExit.
    assert bus_mod.main(["--help"]) == 0
    capsys.readouterr()

    assert (
        bus_mod.main(
            [
                "--bus-dir",
                bus_dir,
                "register",
                "--name",
                "a",
                "--provider",
                "claude-code",
            ]
        )
        == 0
    )
    assert (
        bus_mod.main(
            ["--bus-dir", bus_dir, "register", "--name", "b", "--provider", "codex"]
        )
        == 0
    )
    capsys.readouterr()

    # Literal '--help' and '-h' after '--' must execute the command, never silently drop it.
    assert (
        bus_mod.main(
            ["--bus-dir", bus_dir, "send", "--as", "a", "--to", "b", "--", "--help"]
        )
        == 0
    )
    assert (
        bus_mod.main(
            ["--bus-dir", bus_dir, "note", "set", "--as", "a", "flag", "--", "-h"]
        )
        == 0
    )
    assert bus_mod.main(["--bus-dir", bus_dir, "--json", "search", "--", "--help"]) == 0
    capsys.readouterr()

    with AgentBus(bus_dir) as bus:
        assert [m["body"] for m in bus.inbox(session_ref="b", unread_only=True)] == [
            "--help"
        ]
        assert bus.note_get("flag")["value"] == "-h"

    # L3: single-dash typo flag fails with exit 2; watch --once --json on empty bus outputs "[]".
    assert bus_mod.main(["--bus-dir", bus_dir, "release", "--as", "a", "-a"]) == 2
    empty_dir = str(tmp_path / "empty-watch")
    assert bus_mod.main(["--bus-dir", empty_dir, "--json", "watch", "--once"]) == 0
    out_empty = capsys.readouterr().out.strip()
    assert json.loads(out_empty) == []


def test_exact_glob_intersection_canonical_release_and_root_guard(bus):
    bus.register(name="a", provider="claude-code")
    bus.register(name="b", provider="codex")

    # C2: root-wide file claims ("/" or ".") are rejected to prevent whole-repo lockouts.
    for root_claim in ("/", ".", "file:/", "file:."):
        with pytest.raises(ValueError, match="refusing root-wide file claim"):
            bus.claim(session_ref="a", resource=root_claim)

    # H1: non-overlapping globs in same directory or different extensions must NOT false-positive.
    bus.claim(session_ref="a", resource="tests/test_items*.py")
    bus.claim(session_ref="b", resource="tests/test_users*.py")
    bus.claim(session_ref="a", resource="src/**/*.py")
    bus.claim(session_ref="b", resource="src/ui/*.tsx")
    bus.claim(session_ref="a", resource="app/[locale]/layout.tsx")
    bus.claim(session_ref="b", resource="app/[id]/page.tsx")

    # H1: overlapping globs and directory-inside-extension-glob MUST conflict.
    with pytest.raises(RuntimeError, match="conflicts with"):
        bus.claim(session_ref="b", resource="tests/test_*items*.py")
    bus.claim(session_ref="a", resource="frontend/**/*.tsx")
    with pytest.raises(RuntimeError, match="conflicts with"):
        bus.claim(session_ref="b", resource="frontend/components/")
    with pytest.raises(RuntimeError, match="conflicts with"):
        bus.claim(session_ref="b", resource="src//sub/../core/models.py")

    # H2: releasing under alternate canonical spelling ("src/x.py" vs "file:src/x.py", "dir" vs "dir/") works.
    bus.claim(session_ref="a", resource="file:lib/helper.py")
    assert bus.release(session_ref="a", resource="lib/helper.py") == 1
    bus.claim(session_ref="a", resource="pkg/mod/")
    assert bus.release(session_ref="a", resource="pkg/mod") == 1


def test_mcp_hardening_string_coercion_db_recreate_mime_headers_and_leave(tmp_path):
    bus_dir = tmp_path / "mcp-hardened"
    with AgentBus(bus_dir) as bus:
        # C4: non-dict request, empty batch, non-dict params/arguments never crash handle_mcp_request.
        assert bus_mod.handle_mcp_request(bus, "bad")["error"]["code"] == -32600
        assert bus_mod.handle_mcp_request(bus, [])["error"]["code"] == -32600
        assert (
            bus_mod.handle_mcp_request(
                bus, {"jsonrpc": "2.0", "id": 1, "method": "ping", "params": [1]}
            )["error"]["code"]
            == -32602
        )

        # M6: null required fields return isError=True instead of registering "none".
        r_null = bus_mod.handle_mcp_request(
            bus,
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "bus_register",
                    "arguments": {"name": None, "provider": "codex"},
                },
            },
        )
        assert r_null["result"]["isError"] is True

        # Register via JSON-RPC batch; C2: string "topics" and string "resources" wrap cleanly instead of char-splitting.
        batch = [
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "bus_register",
                    "arguments": {
                        "name": "mcp-a",
                        "provider": "cursor",
                        "topics": "api",
                    },
                },
            },
            {
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "bus_claim",
                    "arguments": {
                        "action": "claim",
                        "as_session": "mcp-a",
                        "resources": "src/api/",
                    },
                },
            },
        ]
        b_resp = bus_mod.handle_mcp_request(bus, batch)
        assert isinstance(b_resp, list) and len(b_resp) == 2
        assert [c["resource"] for c in bus.list_claims()] == ["src/api/"]
        assert bus.list_sessions()[0]["topics"] == ["api"]

        # M6: empty note preserves "value": "" in bus_note ls/get; bus_sync status="done" leaves & releases claims.
        bus.note_set(session_ref="mcp-a", key="empty-note", value="")
        n_ls = bus_mod.handle_mcp_request(
            bus,
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {"name": "bus_note", "arguments": {"action": "ls"}},
            },
        )
        notes_payload = json.loads(n_ls["result"]["content"][0]["text"])
        assert notes_payload[0]["value"] == ""

        done_resp = bus_mod.handle_mcp_request(
            bus,
            {
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "bus_sync",
                    "arguments": {
                        "as_session": "mcp-a",
                        "status": "done",
                        "summary": "bye",
                    },
                },
            },
        )
        assert json.loads(done_resp["result"]["content"][0]["text"])["status"] == "done"
        assert bus.list_claims() == []

        # C4: deleting bus.db while AgentBus is alive recreates schema seamlessly on next call.
        os.unlink(bus.db_path)
        reg_after = bus_mod.handle_mcp_request(
            bus,
            {
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {
                    "name": "bus_register",
                    "arguments": {"name": "mcp-reborn", "provider": "cursor"},
                },
            },
        )
        assert reg_after["result"]["isError"] is False

        # C4: Content-Type header preceding Content-Length works cleanly.
        ping_bytes = json.dumps({"jsonrpc": "2.0", "id": 88, "method": "ping"}).encode(
            "utf-8"
        )
        mime_in = io.BytesIO(
            b"Content-Type: application/vscode-jsonrpc; charset=utf-8\r\n"
            + f"Content-Length: {len(ping_bytes)}\r\n\r\n".encode("ascii")
            + ping_bytes
        )
        mime_out = io.BytesIO()
        assert bus_mod.serve_mcp(bus, in_stream=mime_in, out_stream=mime_out) == 0
        assert b'"id":88' in mime_out.getvalue()


def test_session_id_shadowing_ack_cursor_limits_worktree_hooks_and_vendored_skill(
    tmp_path,
):
    # M3: embedded SKILL.md stays byte-for-byte synced with skills/agent-bus/SKILL.md.
    repo_skill = (
        Path(__file__).resolve().parents[1] / "skills" / "agent-bus" / "SKILL.md"
    ).read_text(encoding="utf-8")
    assert bus_mod._EMBEDDED_SKILL_MD.strip() == repo_skill.strip()

    with AgentBus(tmp_path / "sec-bus") as bus:
        bus.register(name="alice", provider="claude-code")
        # H6: cannot register session_id matching an existing session's name, whitespace, or 'all'.
        with pytest.raises(ValueError):
            bus.register(name="bob", provider="codex", session_id="alice")
        with pytest.raises(ValueError):
            bus.register(name="bob", provider="codex", session_id="   ")
        with pytest.raises(ValueError):
            bus.register(name="bob", provider="codex", session_id="all")

        bus.register(name="bob", provider="codex")
        bus.register(name="carol", provider="antigravity")

        # M2: ack(#2) must NOT advance last_seen_msg_id past unread message #1 from another peer.
        m1 = bus.send(from_ref="bob", to_ref="alice", body="unread first")
        m2 = bus.send(from_ref="carol", to_ref="alice", kind="request", body="second")
        bus.ack(session_ref="alice", message_id=m2["id"])
        unread_ids = [m["id"] for m in bus.inbox(session_ref="alice", unread_only=True)]
        assert m1["id"] in unread_ids

        # M1: non-positive limits and NaN/inf timeouts raise ValueError.
        with pytest.raises(ValueError):
            bus.check(session_ref="alice", limit=0)
        with pytest.raises(ValueError):
            bus.sync(session_ref="alice", limit=-1)
        with pytest.raises(ValueError):
            bus.wait_for_messages(session_ref="alice", timeout=float("nan"))

    # H3 & M4: install_hooks in a git worktree writes pre-commit into common_git/hooks and handles "hooks": null.
    main_git = tmp_path / "main-repo" / ".git"
    wt_gitdir = main_git / "worktrees" / "wt1"
    wt_gitdir.mkdir(parents=True)
    (wt_gitdir / "commondir").write_text("../..\n", encoding="utf-8")
    wt_root = tmp_path / "wt1"
    (wt_root / ".claude").mkdir(parents=True)
    (wt_root / ".git").write_text(f"gitdir: {wt_gitdir}\n", encoding="utf-8")
    (wt_root / ".claude" / "settings.json").write_text(
        '{"hooks": null}', encoding="utf-8"
    )

    h = bus_mod.install_hooks(
        repo_dir=str(wt_root), git_pre_commit=True, as_session="claude-wt"
    )
    assert Path(h["git_hook_path"]) == main_git / "hooks" / "pre-commit"
    assert Path(h["git_hook_path"]).is_file()
    saved_cfg = json.loads(
        (wt_root / ".claude" / "settings.json").read_text(encoding="utf-8")
    )
    assert "--as claude-wt" in json.dumps(saved_cfg["hooks"]["UserPromptSubmit"])


def test_multithreaded_close_releases_worker_connections_cleanly(tmp_path):
    bus = AgentBus(tmp_path / "mt-bus")
    bus.register(name="main", provider="claude-code")

    def _worker(i: int) -> None:
        bus.register(name=f"w-{i}", provider="codex")
        bus.inbox(session_ref=f"w-{i}", unread_only=True)

    with ThreadPoolExecutor(max_workers=4) as pool:
        for fut in [pool.submit(_worker, i) for i in range(4)]:
            fut.result()

    assert len(bus._all_conns) >= 2
    bus.close()
    assert bus._all_conns == []


def test_topic_rules_decide_who_receives_and_who_may_post(bus):
    bus.register(name="ops", provider="codex", role="Deployer")
    bus.register(name="dev", provider="claude-code", role="frontend")
    bus.topics_init(session_ref="ops")
    bus.register(name="late", provider="cursor")

    def heard(name):
        return [
            m["body"]
            for m in bus.inbox(session_ref=name, unread_only=True, mark_read=True)
        ]

    bus.send(from_ref="late", to_ref="#notice-board", body="staging is down")
    bus.send(from_ref="dev", to_ref="#deploy-requests", kind="request", body="ship it")
    assert heard("ops") == ["staging is down", "ship it"]
    assert heard("dev") == ["staging is down"]
    bus.register(name="lead", provider="codex", role="coordinator")
    heard("lead")
    bus.send(from_ref="dev", to_ref="#tasks", kind="request", body="new priority")
    assert [heard(n) for n in ("lead", "ops", "dev")] == [["new priority"], [], []]

    # The queue follows the role to whoever holds it next.
    bus.register(name="ops", provider="codex", role="")
    bus.register(name="late", provider="cursor", role="deployer")
    bus.send(from_ref="dev", to_ref="#deploy-requests", body="again")
    assert heard("ops") == []
    assert "again" in heard("late")

    with pytest.raises(ValueError, match="delivered to everyone"):
        bus.unsubscribe(session_ref="dev", topics=["notice-board"])
    bus.unsubscribe(session_ref="dev", unsubscribe_all=True)
    bus.send(from_ref="late", to_ref="#notice-board", body="fixed")
    assert heard("dev") == ["fixed"]

    bus.topic_set(session_ref="ops", name="notice-board", post="deployer, coordinator")
    with pytest.raises(PermissionError, match="coordinator,deployer"):
        bus.send(from_ref="dev", to_ref="#notice-board", body="I pushed")
    bus.send(from_ref="late", to_ref="#notice-board", body="deploy starts")
    # Changing one rule keeps the others.
    rules = {t["name"]: t for t in bus.list_topics()}["notice-board"]
    assert (rules["deliver"], rules["max_chars"]) == ("everyone", 400)
    with pytest.raises(ValueError, match="400 characters"):
        bus.send(from_ref="late", to_ref="#notice-board", body="x" * 401)


def test_broadcast_is_refused_only_when_a_topic_reaches_everyone(bus):
    bus.register(name="a", provider="codex")
    bus.topic_set(session_ref="a", name="builds", purpose="CI", deliver="ci")
    bus.send(from_ref="a", to_ref="all", body="still allowed")
    bus.topics_init(session_ref="a")
    with pytest.raises(ValueError, match="#notice-board"):
        bus.send(from_ref="a", to_ref="all", body="too wide")


def test_requests_stay_open_until_answered_and_warn_without_a_receiver(bus):
    bus.register(name="dev", provider="claude-code")
    bus.topics_init(session_ref="dev")
    ask = dict(from_ref="dev", to_ref="#deploy-requests", kind="request")
    first = bus.send(body="demo", **ask)
    assert "no deployer" in first["target_warning"]

    bus.register(name="ops", provider="codex", role="deployer")
    second = bus.send(body="staging", **ask)
    assert "target_warning" not in second
    bus.send(from_ref="dev", to_ref="#deploy-requests", body="fyi")

    def queue():
        return [m["id"] for m in bus.get_topic("deploy-requests", open_only=True)]

    assert queue() == [first["id"], second["id"]]
    bus.send(from_ref="ops", to_ref="dev", reply_to=first["id"], body="live")
    assert queue() == [second["id"]]


def test_an_item_settled_without_an_answer_is_pointed_out_until_it_is_closed(
    tmp_path, capsys
):
    bus_dir = str(tmp_path / "bus")
    bus = AgentBus(bus_dir)
    for name in ("dev", "ops"):
        bus.register(name=name, provider="codex", topics=["board"])

    def run(*args):
        assert bus_mod.main(["--bus-dir", bus_dir, *args]) == 0
        return capsys.readouterr().out

    def post(kind, body="Tests hang"):
        return bus.send(from_ref="dev", to_ref="#board", kind=kind, body=body)["id"]

    # The fix of a blocker is often posted on its own, naming the blocker.
    blocker = post("blocker")
    out = run("send", "--as", "ops", "--to", "#board", f"Unblocked #{blocker}.")
    assert f"Still open: #{blocker}" in out and f"ack --as ops {blocker}" in out
    assert "Still open" not in run(
        "send", "--as", "ops", "--to", "#board", f"See #{blocker}0"
    )

    # An author's own reply leaves its request open: it may be an update.
    ask = post("request", "Review the plan")
    out = run(
        *("send", "--as", "dev", "--to", "#board", "--kind", "reply"),
        *("--reply-to", str(ask), "My subagent reviewed it"),
    )
    assert f"Still open: #{ask}" in out

    # The author is told at every sync, but not about work somebody has taken.
    for _ in range(2):
        out = run("sync", "--as", "dev", "--mark-read")
        assert f"#{blocker} blocker" in out and f"#{ask} request" in out
    assert "open from you" not in run("sync", "--as", "ops")
    bus.claim(session_ref="ops", resource=f"request:{ask}")
    out = run("sync", "--as", "dev")
    assert f"#{blocker} blocker" in out and f"#{ask} request" not in out

    run("ack", "--as", "dev", str(ask))
    assert "Still open" not in run(
        *("send", "--as", "ops", "--to", "#board"),
        *("--reply-to", str(blocker), f"Fixed #{blocker}"),
    )
    assert bus.get_topic("board", open_only=True) == []
    assert "open from you" not in run("sync", "--as", "dev")


def test_a_direct_request_is_closed_by_either_side_only(bus):
    for name in ("dev", "ops", "other"):
        bus.register(name=name, provider="codex")
    ask = bus.send(from_ref="dev", to_ref="ops", kind="request", body="Key?")["id"]
    with pytest.raises(PermissionError):
        bus.ack(session_ref="other", message_id=ask)
    assert bus.open_requests_of(session_ref="dev") == [ask]
    bus.ack(session_ref="dev", message_id=ask)
    assert bus.open_requests_of(session_ref="dev") == []


def test_single_roles_have_one_holder_and_pass_on_with_their_queue(bus):
    bus.register(name="ops", provider="codex", role="deployer")
    bus.topics_init(session_ref="ops")
    for name in ("rev", "rev-2"):
        bus.register(name=name, provider="codex", role="reviewer")
    bus.register(name="dev", provider="codex")
    ask = bus.send(
        from_ref="dev", to_ref="#deploy-requests", kind="request", body="ship it"
    )["id"]
    bus.claim_many(session_ref="ops", resources=[f"request:{ask}", "src/a.py"])

    with pytest.raises(PermissionError, match="ops is the deployer"):
        bus.register(name="ops-2", provider="codex", role="Deployer")
    assert "ops-2" not in [s["name"] for s in bus.list_sessions()]
    bus.register(name="ops", provider="codex", role="deployer")

    bus.set_turn(session_ref="ops", status="limited", reason="usage limit")
    bus.register(name="ops-2", provider="codex", role="deployer")
    assert {s["name"]: s["role"] for s in bus.list_sessions()}["ops"] == ""
    assert [c["resource"] for c in bus.list_claims()] == ["src/a.py"]
    bus.send(from_ref="dev", to_ref="#deploy-requests", kind="request", body="again")
    heard = [m["body"] for m in bus.inbox(session_ref="ops", unread_only=True)]
    assert "again" not in heard and "ops-2 is the deployer now" in heard[-1]

    # A former holder cannot take the role back from a working successor.
    with pytest.raises(PermissionError, match="ops-2 is the deployer"):
        bus.register(name="ops", provider="codex", role="deployer")
    bus.leave(session_ref="ops-2")
    bus.register(name="ops", provider="codex", role="deployer")
    with pytest.raises(PermissionError, match="ops is the deployer"):
        bus.update_status(session_ref="ops-2", status="active")


@pytest.mark.parametrize("answer", ["review", "handoff"])
@pytest.mark.parametrize("ask_kind", ["request", "review", "handoff"])
def test_an_answer_is_not_open_but_a_second_look_is(bus, ask_kind, answer):
    for name in ("dev", "rev"):
        bus.register(name=name, provider="codex", topics=["reviews", "tasks"])

    def post(sender, kind, reply_to=None, topic="reviews"):
        return bus.send(
            from_ref=sender, to_ref=f"#{topic}", kind=kind, reply_to=reply_to, body="x"
        )["id"]

    def queue():
        return [m["id"] for m in bus.get_topic("reviews", open_only=True)]

    ask = post("dev", ask_kind)
    assert queue() == [ask]
    changes_needed = post("rev", answer, ask)
    assert queue() == []
    again = post("dev", "review", changes_needed)
    assert queue() == [again]
    post("rev", answer, again)
    assert queue() == []

    # Work finished for a task elsewhere is a new request in this queue.
    task = post("rev", "request", topic="tasks")
    finished = post("dev", answer, task)
    assert queue() == [finished]


@pytest.mark.parametrize("answer", ["reply", "ack"])
def test_claimed_request_is_in_progress_for_one_agent_until_answered(bus, answer):
    for name in ("dev", "ops", "ops-2"):
        bus.register(name=name, provider="codex", topics=["deploys"])
    ask = bus.send(from_ref="dev", to_ref="#deploys", kind="request", body="ship")
    note = bus.send(from_ref="dev", to_ref="#deploys", body="fyi")

    def takers():
        return {m["id"]: m["taken_by"] for m in bus.get_topic("deploys")}

    bus.claim(session_ref="ops", resource=f"request: #{ask['id']}")
    assert takers() == {ask["id"]: "ops", note["id"]: None}
    with pytest.raises(RuntimeError, match="claimed by ops"):
        bus.claim(session_ref="ops-2", resource=f"request:{ask['id']}")

    if answer == "reply":
        bus.send(from_ref="ops", to_ref="dev", reply_to=ask["id"], body="live")
    else:
        bus.ack(session_ref="ops", message_id=ask["id"])
    assert bus.list_claims() == []
    for closed in (ask["id"], note["id"]):
        with pytest.raises(ValueError, match="not waiting for an answer"):
            bus.claim(session_ref="ops-2", resource=f"request:{closed}")
    with pytest.raises(KeyError):
        bus.claim(session_ref="ops", resource="request:999")
    with pytest.raises(ValueError, match="must name a message"):
        bus.claim(session_ref="ops", resource="request:deploy")


def test_request_claim_that_ran_out_is_no_longer_in_progress(bus):
    bus.register(name="dev", provider="codex", topics=["deploys"])
    bus.register(name="ops", provider="codex")
    ask = bus.send(from_ref="dev", to_ref="#deploys", kind="request", body="ship")
    bus.claim(session_ref="ops", resource=f"request:{ask['id']}")
    with sqlite3.connect(bus.db_path) as conn:
        conn.execute("UPDATE claims SET expires_at = '2026-01-01T00:00:00.000000Z'")
    assert [m["taken_by"] for m in bus.get_topic("deploys")] == [None]


def test_new_session_hears_recent_messages_but_not_the_whole_history(bus):
    bus.register(name="a", provider="codex")
    bus.send(from_ref="a", to_ref="all", body="last week")
    with sqlite3.connect(bus.db_path) as conn:
        conn.execute("UPDATE messages SET created_at = '2026-01-01T00:00:00.000000Z'")
    bus.send(from_ref="a", to_ref="all", body="just now")
    snap = bus.register_and_sync(name="b", provider="codex")
    assert [m["body"] for m in snap["unread"]] == ["just now"]


def test_waiting_session_stays_live(bus, monkeypatch):
    bus.register(name="ops", provider="codex")
    monkeypatch.setattr(bus_mod, "WAIT_HEARTBEAT_SECONDS", 0.05)
    with sqlite3.connect(bus.db_path) as conn:
        conn.execute("UPDATE sessions SET heartbeat_at = '2026-01-01T00:00:00.000000Z'")
    assert bus.list_sessions() == []
    bus.wait_for_messages(session_ref="ops", timeout=0.3, poll_interval=0.05)
    assert [s["name"] for s in bus.list_sessions()] == ["ops"]


def test_worktrees_show_where_each_live_session_works(tmp_path, monkeypatch):
    repo = tmp_path / "repo"

    def git(*args):
        subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-C", repo, *args],
            check=True,
            capture_output=True,
        )

    repo.mkdir()
    git("init", "-q", "-b", "main")
    git("commit", "-q", "--allow-empty", "-m", "first")
    git("worktree", "add", "-q", "-b", "feature", str(tmp_path / "wt"))
    git("worktree", "add", "-q", "-b", "unused", str(repo / "nested"))
    repo, wt = repo.resolve(), (tmp_path / "wt").resolve()

    monkeypatch.chdir(repo)
    bus = AgentBus(bus_mod.resolve_bus_dir())
    bus.register(name="lead", provider="codex")
    bus.register(name="dev", provider="codex")
    bus.register(name="gone", provider="codex", cwd=str(repo / "nested"))
    bus.leave(session_ref="gone")

    # A session that registered in the main checkout and then entered its worktree.
    (wt / "src").mkdir()
    monkeypatch.chdir(wt / "src")
    bus.sync(session_ref="dev")

    trees = {w["path"]: w for w in bus.list_worktrees()}
    who = {p: [s["name"] for s in w["sessions"]] for p, w in trees.items()}
    assert who == {str(repo): ["lead"], str(wt): ["dev"], str(repo / "nested"): []}
    assert trees[str(wt)]["branch"] == "feature"


def test_unknown_topics_are_refused_until_someone_states_their_purpose(bus):
    bus.register(name="a", provider="codex", topics=["anything"])
    bus.topics_init(session_ref="a")
    for post in (
        lambda: bus.send(from_ref="a", to_ref="#maps", body="hi"),
        lambda: bus.subscribe(session_ref="a", topics=["maps"]),
        lambda: bus.register(name="b", provider="codex", topics=["maps"]),
    ):
        with pytest.raises(ValueError, match="#notice-board"):
            post()
    with pytest.raises(ValueError, match="purpose"):
        bus.topic_set(session_ref="a", name="maps")

    bus.topic_set(session_ref="a", name="maps", purpose="Map viewer and layers")
    bus.register(name="b", provider="codex", topics=["maps"])
    bus.send(from_ref="a", to_ref="#maps", body="new layer")
    assert [m["body"] for m in bus.inbox(session_ref="b", topic="maps")] == [
        "new layer"
    ]

    # Pruning drops the unused topic an agent added, never the standard ones.
    with sqlite3.connect(bus.db_path) as conn:
        conn.execute("DELETE FROM messages")
        conn.execute("UPDATE topics SET updated_at = '2026-01-01T00:00:00.000000Z'")
    bus.prune(days=7)
    assert "maps" not in {t["name"] for t in bus.list_topics()}
    assert "notice-board" in {t["name"] for t in bus.list_topics()}


def test_wait_for_a_reply_ends_even_if_a_hook_already_read_it(bus):
    bus.register(name="dev", provider="claude-code")
    bus.register(name="ops", provider="codex")
    ask = bus.send(from_ref="dev", to_ref="ops", kind="request", body="deploy?")
    bus.send(from_ref="ops", to_ref="dev", reply_to=ask["id"], body="done")
    bus.check(session_ref="dev", mark_read=True)
    got = bus.wait_for_messages(session_ref="dev", reply_to=ask["id"], timeout=0.2)
    assert [m["body"] for m in got] == ["done"]


@pytest.mark.parametrize("to", ["#reviews", "lead"])
def test_a_reply_reaches_the_author_wherever_it_is_posted(bus, to):
    bus.register(name="dev", provider="claude-code")
    bus.register(name="lead", provider="codex")
    bus.register(name="bystander", provider="codex")
    bus.register(name="rev", provider="codex", topics=["reviews"])
    ask = bus.send(from_ref="dev", to_ref="#reviews", kind="request", body="ready?")
    answer = bus.send(from_ref="rev", to_ref=to, reply_to=ask["id"], body="approved")

    unread = {s["name"]: s["unread"] for s in bus.list_sessions()}
    assert (unread["dev"], unread["bystander"]) == (1, 0)
    assert bus.inbox(session_ref="bystander") == []
    assert [m["id"] for m in bus.sync(session_ref="dev")["unread"]] == [answer["id"]]
    got = bus.wait_for_messages(session_ref="dev", reply_to=ask["id"], timeout=0.2)
    assert [m["id"] for m in got] == [answer["id"]]


def test_sync_prints_only_what_changed_since_the_last_one(tmp_path, capsys):
    bus_dir = str(tmp_path / "bus")

    def run(*args):
        assert bus_mod.main(["--bus-dir", bus_dir, *args]) == 0
        return capsys.readouterr().out

    run("register", "--name", "dev", "--provider", "codex", "--summary", "Login page")
    run("claim", "--as", "dev", "src/login.py")
    run("register", "--name", "ops", "--provider", "codex", "--summary", "Hosts")
    first = run("register", "--name", "me", "--provider", "claude-code", "--sync")
    assert "Login page" in first and "src/login.py" in first

    # Going idle is routine; it must not repeat a peer's line.
    run("status", "--as", "dev", "--state", "idle")
    out = run("sync", "--as", "me", "--mark-read")
    assert out == "unchanged: 2 peers, 1 claims (--full lists them)\n"

    run("status", "--as", "dev", "--state", "blocked", "--summary", "Needs a key")
    run("release", "--as", "dev", "--all")
    run("leave", "--as", "ops")
    run("send", "--as", "dev", "--to", "me", "Which key?")
    out = run("sync", "--as", "me", "--mark-read")
    assert "Needs a key" in out and "blocked" in out and "Which key?" in out
    assert "peers gone: ops" in out and "claims gone: src/login.py" in out
    # Reported once, but still there on request.
    assert "Needs a key" not in run("sync", "--as", "me")
    assert "Needs a key" in run("sync", "--as", "me", "--full")
    assert "Needs a key" in run("--json", "sync", "--as", "me")


def test_block_on_a_request_ends_with_its_answer(tmp_path, capsys):
    bus_dir = str(tmp_path / "bus")
    bus = AgentBus(bus_dir)
    for name in ("dev", "ops"):
        bus.register(name=name, provider="claude-code")
    ask = bus.send(from_ref="dev", to_ref="ops", body="Merge?", kind="request")["id"]

    def dev():
        return next(s for s in bus.list_sessions() if s["name"] == "dev")

    def status(*args):
        code = bus_mod.main(["--bus-dir", bus_dir, "status", "--as", "dev", *args])
        return code, "".join(capsys.readouterr())

    # A bare block names the request it could be tied to.
    assert f"#{ask}? Add --on" in status("--state", "blocked")[1]
    assert status("--on", str(ask), "--summary", "Needs the merge")[0] == 0
    bus.set_turn(session_ref="dev", status="active")
    assert (dev()["status"], dev()["blocked_on"]) == ("active", ask)
    bus.set_turn(session_ref="dev", status="idle")
    # Interim news is no answer, and a new summary does not end the wait.
    bus.send(from_ref="ops", to_ref="dev", body="Testing it")
    status("--summary", "Needs the merge soon")
    assert (dev()["status"], dev()["blocked_on"]) == ("blocked", ask)
    # Others see it wait for an answer, not stuck on something they must clear.
    assert bus_mod.main(["--bus-dir", bus_dir, "sessions"]) == 0
    out = capsys.readouterr().out
    assert f"waiting for #{ask}" in out and "blocked" not in out

    bus.send(from_ref="ops", to_ref="dev", body="Done", kind="reply", reply_to=ask)
    assert (dev()["status"], dev()["blocked_on"], dev()["blocked_at"]) == (
        "idle",
        0,
        "",
    )
    # Too late to wait for it, which must not leave a block that nothing ends.
    code, out = status("--on", str(ask))
    assert code != 0 and "not waiting for an answer" in out
    assert dev()["status"] == "idle"

    # Pruning the request ends the wait as well.
    lost = bus.send(from_ref="dev", to_ref="ops", body="Merge?", kind="request")["id"]
    bus.update_status(session_ref="dev", blocked_on=lost)
    bus.prune(days=0)
    assert (dev()["status"], dev()["blocked_on"]) == ("idle", 0)


def test_old_words_show_their_age_and_are_questioned_ever_less_often(
    tmp_path, monkeypatch, capsys
):
    bus_dir = str(tmp_path / "bus")
    bus = AgentBus(bus_dir)
    start = time.time_ns()
    clock = [0]
    monkeypatch.setattr(time, "time_ns", lambda: start + clock[0] * 60_000_000_000)
    monkeypatch.setattr(time, "time", lambda: start * 1e-9 + clock[0] * 60)

    def at(minute):
        clock[0] = minute
        return bus.set_turn(session_ref="dev", status="active", remind=True)

    def run(*args):
        assert bus_mod.main(["--bus-dir", bus_dir, *args]) == 0
        return capsys.readouterr().out

    bus.register(name="me", provider="codex")
    bus.register(name="dev", provider="claude-code", summary="Parser")
    asked = [m for m in range(0, 260, 5) if at(m)]
    assert asked == [30, 60, 120, 240]
    assert "said 4h ago" in run("sessions")

    # Saying it anew starts over; an older age alone is no news for the others.
    run("sync", "--as", "me")
    clock[0] = 300
    run("status", "--as", "dev", "--summary", "Lexer")
    assert "Lexer" in run("sync", "--as", "me") and "said" not in run("sessions")
    assert [m for m in range(300, 340, 5) if at(m)] == [330]
    assert "said 35m ago" in run("sessions")
    assert "dev" not in run("sync", "--as", "me")

    # A block is questioned sooner, one that an answer ends as late as a summary.
    run("status", "--as", "dev", "--state", "blocked")
    assert next(m for m in range(335, 400, 5) if at(m)) == 345
    ask = bus.send(from_ref="dev", to_ref="me", body="Key?", kind="request")["id"]
    bus.update_status(session_ref="dev", blocked_on=ask)
    assert next(m for m in range(345, 400, 5) if at(m)) == 375

    # Only waiting is no work, so it does not make a true summary look old.
    run("status", "--as", "dev", "--state", "idle", "--summary", "Free")
    clock[0] = 475
    bus.sync(session_ref="dev")
    assert "said" not in run("sessions")


def test_block_from_an_older_cli_stays_until_that_cli_ends_it(tmp_path):
    bus = AgentBus(str(tmp_path / "bus"))
    bus.register(name="dev", provider="claude-code")

    def old_cli(status):  # does not know the newer columns
        with sqlite3.connect(bus.db_path) as conn:
            conn.execute("UPDATE sessions SET status = ?", (status,))

    def after_a_turn():
        for status in ("active", "idle"):
            bus.set_turn(session_ref="dev", status=status)
        return bus.list_sessions()[0]["status"]

    old_cli("blocked")
    assert after_a_turn() == "blocked"
    old_cli("active")
    assert after_a_turn() == "idle"


def test_bus_with_only_some_of_the_newer_columns_gets_the_rest(tmp_path):
    bus = AgentBus(str(tmp_path / "bus"))
    bus.register(name="dev", provider="claude-code")
    bus.close()
    with sqlite3.connect(bus.db_path) as conn:
        for col in (
            "summary_at",
            "blocked_at",
            "blocked_on",
            "reminded_at",
            "acted_at",
        ):
            conn.execute(f"ALTER TABLE sessions DROP COLUMN {col}")
        conn.execute("PRAGMA user_version = 4")
    row = AgentBus(bus.bus_dir).update_status(session_ref="dev", status="blocked")
    assert row["status"] == "blocked" and row["blocked_at"]


def test_agent_without_hooks_is_questioned_when_it_sends(tmp_path, monkeypatch, capsys):
    bus_dir = str(tmp_path / "bus")
    bus = AgentBus(bus_dir)
    bus.register(name="dev", provider="windsurf", summary="Parser")
    bus.update_status(session_ref="dev", status="blocked")
    later = time.time_ns() + 11 * 60_000_000_000
    monkeypatch.setattr(time, "time_ns", lambda: later)

    def send():
        args = ["send", "--as", "dev", "--to", "all", "Hi"]
        assert bus_mod.main(["--bus-dir", bus_dir, *args]) == 0
        return capsys.readouterr().out.splitlines()

    first = send()
    assert "blocked for 11m" in first[0] and first[-1].startswith("sent #")
    assert len(send()) == 1


def test_turn_managed_host_pid_touch_active_and_v3_migration(tmp_path):
    bus_dir = tmp_path / "bus"
    bus_dir.mkdir()
    db_file = bus_dir / "bus.db"
    conn = sqlite3.connect(db_file)
    conn.executescript(
        """
        CREATE TABLE sessions (
            id TEXT PRIMARY KEY, name TEXT UNIQUE NOT NULL, provider TEXT NOT NULL,
            model TEXT NOT NULL DEFAULT '', role TEXT NOT NULL DEFAULT '',
            cwd TEXT NOT NULL DEFAULT '', branch TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'active', summary TEXT NOT NULL DEFAULT '',
            last_seen_msg_id INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL, heartbeat_at TEXT NOT NULL
        );
        CREATE TABLE messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT, thread_id TEXT NOT NULL,
            topic TEXT NOT NULL DEFAULT '', reply_to INTEGER,
            from_session TEXT NOT NULL, to_session TEXT,
            kind TEXT NOT NULL DEFAULT 'note', subject TEXT NOT NULL DEFAULT '',
            body TEXT NOT NULL, refs_json TEXT NOT NULL DEFAULT '[]',
            created_at TEXT NOT NULL, acked_at TEXT
        );
        CREATE TABLE subscriptions (
            session_id TEXT NOT NULL, topic TEXT NOT NULL, created_at TEXT NOT NULL,
            PRIMARY KEY (session_id, topic)
        );
        CREATE TABLE notes (
            key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_by TEXT NOT NULL,
            version INTEGER NOT NULL DEFAULT 1, updated_at TEXT NOT NULL
        );
        CREATE TABLE claims (
            resource TEXT PRIMARY KEY, session_id TEXT NOT NULL,
            note TEXT NOT NULL DEFAULT '', claimed_at TEXT NOT NULL, expires_at TEXT NOT NULL
        );
        CREATE TABLE topics (
            name TEXT PRIMARY KEY, purpose TEXT NOT NULL DEFAULT '',
            deliver TEXT NOT NULL DEFAULT 'subscribers', post TEXT NOT NULL DEFAULT 'everyone',
            max_chars INTEGER NOT NULL DEFAULT 0, updated_by TEXT NOT NULL DEFAULT '',
            updated_at TEXT NOT NULL
        );
        INSERT INTO sessions VALUES (
            's-1', 'dev', 'claude-code', '', '', '', '', 'active', 'Work', 0,
            '2026-12-20T00:00:00.000000Z', '2026-12-20T00:00:00.000000Z'
        );
        PRAGMA user_version = 3;
        """
    )
    conn.close()

    bus = AgentBus(str(bus_dir))
    before = bus.list_sessions(include_all=True)[0]
    assert (before["turn_managed"], before["host_pid"]) == (0, "")

    bus.set_turn(session_ref="dev", status="active", host_pid="darwin:host|123|456")
    after = bus.list_sessions(include_all=True)[0]
    assert (after["turn_managed"], after["host_pid"]) == (1, "darwin:host|123|456")
    # Passing host_pid=None preserves it; passing "" clears it.
    bus.set_turn(session_ref="dev", status="idle")
    assert bus.list_sessions(include_all=True)[0]["host_pid"] == "darwin:host|123|456"
    bus.set_turn(session_ref="dev", status="active", host_pid="")
    assert bus.list_sessions(include_all=True)[0]["host_pid"] == ""

    # touch_active refreshes heartbeat only while status == 'active'.
    with sqlite3.connect(db_file) as c:
        c.execute(
            "UPDATE sessions SET heartbeat_at = '2026-12-20T00:00:00.000000Z' WHERE name = 'dev'"
        )
    bus.touch_active(session_ref="dev")
    assert (
        bus.list_sessions(include_all=True)[0]["heartbeat_at"]
        > "2026-12-20T00:00:00.000000Z"
    )

    bus.set_turn(session_ref="dev", status="idle")
    with sqlite3.connect(db_file) as c:
        c.execute(
            "UPDATE sessions SET heartbeat_at = '2026-12-20T00:00:00.000000Z' WHERE name = 'dev'"
        )
    bus.touch_active(session_ref="dev")
    idle_row = bus.list_sessions(include_all=True)[0]
    assert (idle_row["status"], idle_row["heartbeat_at"]) == (
        "idle",
        "2026-12-20T00:00:00.000000Z",
    )

    # Manual summary edit while limited (without separator) is not wiped on next turn.
    bus.set_turn(session_ref="dev", status="limited", reason="limit hit")
    bus.update_status(session_ref="dev", summary="Fresh summary")
    bus.set_turn(session_ref="dev", status="active")
    assert bus.list_sessions(include_all=True)[0]["summary"] == "Fresh summary"

    # MCP responses drop internal turn_managed and host_pid fields.
    bus.set_turn(session_ref="dev", status="active", host_pid="darwin:host|123|456")
    compact = bus_mod._compact_mcp(bus.sync(session_ref="dev"))
    assert "turn_managed" not in compact["session"]
    assert "host_pid" not in compact["session"]

    # A new process may register under the old name: the old one says nothing about it.
    bus.register(name="dev", provider=after["provider"])
    again = bus.list_sessions(include_all=True)[0]
    assert (again["turn_managed"], again["host_pid"]) == (0, "")

    # leave resets turn_managed and host_pid.
    bus.set_turn(session_ref="dev", status="active", host_pid="darwin:host|123|456")
    bus.leave(session_ref="dev")
    left = bus.list_sessions(include_all=True)[0]
    assert (left["status"], left["turn_managed"], left["host_pid"]) == ("done", 0, "")
