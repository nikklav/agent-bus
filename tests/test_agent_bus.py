"""Tests for agent-bus cross-agent SQLite coordination ledger."""

from __future__ import annotations

import json
import os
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
