"""Tests for the read-only live map server (``agent-bus live``)."""

from __future__ import annotations

import http.client
import json
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from agent_bus import AgentBus, __version__, live


@pytest.fixture
def bus_dir(tmp_path):
    return str(tmp_path / "project" / ".agent-bus")


@pytest.fixture
def server(bus_dir):
    srv = live.make_server(bus_dir, 0)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield srv
    srv.shutdown()
    srv.server_close()


class Tab:
    """A minimal EventSource."""

    def __init__(self, server) -> None:
        self.conn = http.client.HTTPConnection(*server.server_address, timeout=10)
        self.conn.request("GET", "/events")
        self.response = self.conn.getresponse()
        assert self.response.status == 200

    def next(self) -> tuple[str, dict]:
        name = ""
        while True:
            line = self.response.readline().decode().rstrip("\n")
            if line.startswith("event: "):
                name = line[7:]
            elif line.startswith("data: "):
                return name, json.loads(line[6:])

    def until(self, key: str) -> dict:
        """Skip to the next incremental event that carries ``key``."""
        while True:
            name, data = self.next()
            if name == "changes" and key in data:
                return data

    def close(self) -> None:
        self.response.close()
        self.conn.close()


@pytest.fixture
def open_tab(server):
    tabs = []

    def _open() -> Tab:
        tabs.append(Tab(server))
        return tabs[-1]

    yield _open
    for tab in tabs:
        tab.close()


def get(server, path: str, **headers: str) -> tuple[int, dict | str]:
    conn = http.client.HTTPConnection(*server.server_address, timeout=10)
    conn.request(
        "GET", path, headers={k.replace("_", "-"): v for k, v in headers.items()}
    )
    response = conn.getresponse()
    body = response.read().decode()
    conn.close()
    is_json = response.headers["Content-Type"].startswith("application/json")
    return response.status, json.loads(body) if is_json else body


def test_stream_starts_with_history_then_sends_only_changes(bus_dir, open_tab):
    bus = AgentBus(bus_dir)
    bus.register(name="api", provider="claude-code", topics=["tasks"])
    bus.register(name="ui", provider="codex")
    first = bus.send(from_ref="api", to_ref="ui", kind="request", body="ready?")

    tab = open_tab()
    name, snapshot = tab.next()
    assert name == "snapshot"
    assert snapshot["project"] == "project"
    assert snapshot["version"] == __version__
    assert {a["name"]: a["topics"] for a in snapshot["agents"]} == {
        "api": ["tasks"],
        "ui": [],
    }
    assert [m["id"] for m in snapshot["messages"]] == [first["id"]]

    reply = bus.send(from_ref="ui", to_ref="api", reply_to=first["id"], body="yes")
    assert [m["id"] for m in tab.until("messages")["messages"]] == [reply["id"]]
    # Replying acknowledges the parent, which only updates an old row.
    assert tab.until("acked")["acked"] == [first["id"]]

    bus.claim(session_ref="api", resource="src/")
    assert [c["resource"] for c in tab.until("claims")["claims"]] == ["src/"]
    bus.leave(session_ref="api")
    left = tab.until("claims")
    assert left["claims"] == []
    assert [(a["name"], a["status"]) for a in left["agents"]] == [("api", "done")]


def test_new_agent_arrives_no_later_than_its_first_message(bus_dir, open_tab):
    bus = AgentBus(bus_dir)
    bus.register(name="old", provider="codex")
    tab = open_tab()
    tab.next()
    # Two quick changes: the second lands inside the roster's re-read interval.
    for name in ("new-a", "new-b"):
        bus.register(name=name, provider="codex")
        bus.send(from_ref=name, to_ref="all", body="hello")
    known, seen = {"old"}, 0
    names = {s["id"]: s["name"] for s in bus.list_sessions()}
    while seen < 2:
        _, data = tab.next()
        known |= {a["name"] for a in data.get("agents", [])}
        for message in data.get("messages", []):
            assert names[message["from_session"]] in known
            seen += 1


def test_burst_larger_than_a_batch_arrives_complete_and_in_order(
    bus_dir, open_tab, monkeypatch
):
    monkeypatch.setattr(live, "_BATCH", 7)
    bus = AgentBus(bus_dir)
    bus.register(name="a", provider="codex")
    bus.send(from_ref="a", to_ref="all", body="first")
    tabs = [open_tab(), open_tab()]
    for tab in tabs:
        tab.next()
    sent = [bus.send(from_ref="a", to_ref="all", body=str(i))["id"] for i in range(30)]
    for tab in tabs:
        got: list[int] = []
        while len(got) < len(sent):
            got += [m["id"] for m in tab.until("messages")["messages"]]
        assert got == sent


def test_viewer_writes_nothing_and_creates_nothing(bus_dir, server, open_tab):
    tab = open_tab()
    assert tab.next()[1]["state"] == "missing"
    assert not Path(bus_dir).exists()

    # The same tab picks the bus up once an agent creates it.
    bus = AgentBus(bus_dir)
    bus.register(name="api", provider="claude-code")
    bus.register(name="ui", provider="codex")
    msg = bus.send(from_ref="api", to_ref="ui", body="hi")
    while True:
        name, data = tab.next()
        if name == "snapshot" and data["state"] == "ready":
            break
    bus.close()
    time.sleep(0.3)
    before = Path(bus_dir, "bus.db").read_bytes()
    open_tab().next()
    assert get(server, f"/api/message?id={msg['id']}")[0] == 200
    assert Path(bus_dir, "bus.db").read_bytes() == before
    assert [p.name for p in Path(bus_dir).iterdir()] == ["bus.db"]
    unread = AgentBus(bus_dir).inbox(session_ref="ui", unread_only=True)
    assert [m["id"] for m in unread] == [msg["id"]]


def test_replaced_bus_sends_a_fresh_snapshot(bus_dir, open_tab):
    with AgentBus(bus_dir) as bus:
        bus.register(name="before", provider="codex")
    tab = open_tab()
    old = tab.next()[1]
    db = Path(bus_dir, "bus.db")
    db.rename(db.with_suffix(".old"))
    with AgentBus(bus_dir) as bus:
        bus.register(name="after", provider="codex")
    while True:
        name, data = tab.next()
        if name == "snapshot" and data["agents"]:
            break
    assert [a["name"] for a in data["agents"]] == ["after"]
    assert data["bus"] != old["bus"]


def test_locked_bus_delays_an_update_without_losing_it(bus_dir, open_tab):
    bus = AgentBus(bus_dir)
    bus.register(name="a", provider="codex")
    tab = open_tab()
    tab.next()
    sent = bus.send(from_ref="a", to_ref="all", body="x")
    blocker = sqlite3.connect(bus.db_path, isolation_level=None, timeout=10)
    blocker.execute("BEGIN EXCLUSIVE")
    time.sleep(0.6)
    blocker.execute("ROLLBACK")
    blocker.close()
    assert [m["id"] for m in tab.until("messages")["messages"]] == [sent["id"]]


def test_v1_bus_is_reported_and_left_unmigrated(bus_dir, open_tab):
    Path(bus_dir).mkdir(parents=True)
    conn = sqlite3.connect(Path(bus_dir, "bus.db"))
    conn.execute(
        "CREATE TABLE messages (id INTEGER PRIMARY KEY, thread_id TEXT, reply_to INTEGER, "
        "from_session TEXT, to_session TEXT, kind TEXT, subject TEXT, body TEXT, "
        "refs_json TEXT, created_at TEXT, acked_at TEXT)"
    )
    conn.commit()
    conn.close()
    assert open_tab().next()[1]["state"] == "outdated"


def test_message_detail_has_full_body_and_thread_and_pages_history(bus_dir, server):
    bus = AgentBus(bus_dir)
    bus.register(name="a", provider="codex")
    body = "long " * 500
    root = bus.send(from_ref="a", to_ref="all", body=body, refs=["src/x.py"])
    other = bus.send(from_ref="a", to_ref="all", body="unrelated")
    reply = bus.send(from_ref="a", to_ref="all", reply_to=root["id"], body="ok")

    status, data = get(server, f"/api/message?id={root['id']}")
    assert status == 200
    assert data["message"]["body"] == body
    assert data["message"]["refs"] == ["src/x.py"]
    assert [m["id"] for m in data["thread"]] == [root["id"], reply["id"]]

    status, data = get(server, f"/api/older?id={reply['id']}")
    assert [m["id"] for m in data["messages"]] == [root["id"], other["id"]]
    assert data["more"] is False

    assert get(server, "/api/message?id=999")[0] == 404
    for bad in ("", "?id=x", "?id=-1", f"?id={2**64}"):
        assert get(server, f"/api/message{bad}")[0] == 400


def test_foreign_hosts_and_cross_site_requests_are_refused(bus_dir, server):
    port = server.server_address[1]
    assert server.server_address[0] == "127.0.0.1"
    assert get(server, "/", Host=f"localhost:{port}")[0] == 200
    for host in (f"evil.example:{port}", "127.0.0.1", ""):
        assert get(server, "/events", Host=host)[0] == 403
        assert get(server, "/", Host=host)[0] == 403
    for path in ("/events", "/api/older?id=1"):
        assert get(server, path, Sec_Fetch_Site="cross-site")[0] == 403
    assert get(server, "/../live.py")[0] == 404


def test_busy_port_falls_back_only_when_none_was_chosen(bus_dir, server, monkeypatch):
    taken = server.server_address[1]
    monkeypatch.setattr(live, "DEFAULT_PORT", taken)
    other = live.make_server(bus_dir)
    assert other.server_address[1] != taken
    other.server_close()
    with pytest.raises(RuntimeError, match=f"port {taken}"):
        live.make_server(bus_dir, taken)


def test_cli_serves_the_page_and_other_commands_never_load_it(tmp_path):
    base = [sys.executable, "-m", "agent_bus", "--bus-dir", str(tmp_path / "b")]
    proc = subprocess.Popen(
        [*base, "--json", "live", "--no-open", "--port", "0"],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        url = json.loads(proc.stdout.readline())["url"]
        conn = http.client.HTTPConnection(url.split("/")[2], timeout=10)
        for path in ("/", "/app.js", "/map.js", "/model.js", "/style.css"):
            conn.request("GET", path)
            response = conn.getresponse()
            assert response.status == 200
            assert response.read()
            assert "default-src 'none'" in response.headers["Content-Security-Policy"]
    finally:
        proc.terminate()
        proc.wait()

    code = (
        "import sys; from agent_bus.cli import main; main(['--bus-dir', sys.argv[1], "
        "'register', '--name', 'a', '--provider', 'codex']); "
        "print('agent_bus.live' in sys.modules, 'http.server' in sys.modules)"
    )
    out = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path / "b")],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert out.splitlines()[-1] == "False False"


def test_topics_with_open_requests_and_worktrees_follow_the_bus(bus_dir, open_tab):
    project = Path(bus_dir).parent
    (project / ".git").mkdir(parents=True)
    (project / ".git" / "HEAD").write_text("ref: refs/heads/main\n")
    bus = AgentBus(bus_dir)
    bus.register(name="ops", provider="codex", role="deployer", cwd=str(project))
    bus.topics_init(session_ref="ops")

    tab = open_tab()
    _, snapshot = tab.next()
    assert {t["name"]: t["open"] for t in snapshot["topics"]}["deploy-requests"] == 0
    assert [w["branch"] for w in snapshot["worktrees"]] == ["main"]
    assert snapshot["agents"][0]["worktree"] == str(project)

    bus.register(name="dev", provider="codex", cwd="/elsewhere")
    ask = bus.send(
        from_ref="dev", to_ref="#deploy-requests", kind="request", body="ship"
    )
    topics = tab.until("topics")["topics"]
    assert {t["name"]: t["open"] for t in topics}["deploy-requests"] == 1
    # The page places the marker by the topic of the claimed request.
    bus.claim_many(session_ref="ops", resources=[f"request:{ask['id']}", "src/"])
    claims = tab.until("claims")["claims"]
    assert {c["resource"]: c["topic"] for c in claims} == {
        f"request:{ask['id']}": "deploy-requests",
        "src/": None,
    }
    bus.send(from_ref="ops", to_ref="dev", reply_to=ask["id"], body="done")
    topics = tab.until("topics")["topics"]
    assert {t["name"]: t["open"] for t in topics}["deploy-requests"] == 0


def test_bus_from_before_topic_rules_still_shows(bus_dir, open_tab):
    AgentBus(bus_dir).register(name="a", provider="codex")
    with sqlite3.connect(Path(bus_dir) / "bus.db") as conn:
        conn.execute("DROP TABLE topics")
    _, snapshot = open_tab().next()
    assert (snapshot["state"], snapshot["topics"]) == ("ready", [])


def test_live_reports_turn_managed_and_detects_exited_process(
    bus_dir, server, open_tab, monkeypatch
):
    if sys.platform == "win32":
        pytest.skip("POSIX PID liveness checks are skipped on Windows")
    monkeypatch.setattr(live, "_LIVENESS_SECONDS", 0.05)
    bus = AgentBus(bus_dir)
    bus.register(name="plain", provider="windsurf")
    bus.register(name="worker", provider="claude-code")
    bus.register(name="remote", provider="claude-code")
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        local_pid = f"{live._LOCAL_HOST_PREFIX}|{live._LOCAL_BOOT_ID}|{proc.pid}"
        bus.set_turn(session_ref="worker", status="active", host_pid=local_pid)
        bus.set_turn(
            session_ref="remote",
            status="active",
            host_pid="linux:other-container|boot-x|999999",
        )
        tab = open_tab()
        _, snapshot = tab.next()
        by_name = {a["name"]: a for a in snapshot["agents"]}
        assert "host_pid" not in by_name["worker"]
        assert (by_name["plain"]["turn_managed"], by_name["plain"]["alive"]) == (
            False,
            None,
        )
        assert (by_name["worker"]["turn_managed"], by_name["worker"]["alive"]) == (
            True,
            True,
        )
        assert (by_name["remote"]["turn_managed"], by_name["remote"]["alive"]) == (
            True,
            None,
        )

        # Killing the host process flips alive -> False without touching bus.db.
        proc.terminate()
        proc.wait(timeout=5)
        updated = tab.until("agents")["agents"]
        worker = next(a for a in updated if a["name"] == "worker")
        assert worker["alive"] is False
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


def test_bus_from_v3_without_turn_columns_still_shows_and_migrates(bus_dir, open_tab):
    Path(bus_dir).mkdir(parents=True)
    with sqlite3.connect(Path(bus_dir) / "bus.db") as conn:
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
                's-1', 'a', 'codex', '', '', '', '', 'active', '', 0,
                '2026-12-27T00:00:00.000000Z', '2026-12-27T00:00:00.000000Z'
            );
            PRAGMA user_version = 3;
            """
        )
    tab = open_tab()
    _, snapshot = tab.next()
    assert snapshot["state"] == "ready"
    assert (
        snapshot["agents"][0]["turn_managed"],
        snapshot["agents"][0]["alive"],
    ) == (False, None)

    # In-place v3 -> v4 migration on the same inode is picked up live.
    AgentBus(bus_dir).set_turn(session_ref="a", status="active")
    agents = tab.until("agents")["agents"]
    assert agents[0]["turn_managed"] is True
