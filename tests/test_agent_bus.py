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

    def _reply_soon():
        time.sleep(0.1)
        msgs = bus.inbox(session_ref="claude-a", unread_only=True, mark_read=True)
        if msgs:
            bus.send(
                from_ref="claude-a",
                to_ref="agy-b",
                kind="reply",
                reply_to=msgs[-1]["id"],
                body="all good",
            )

    t = threading.Thread(target=_reply_soon)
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
    snap = bus.sync(session_ref="codex-b", mark_read=True)
    assert [m["body"] for m in snap["unread"]] == ["hello from v1"]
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
