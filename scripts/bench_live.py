#!/usr/bin/env python3
"""Load generator and benchmark for ``agent-bus live``, on a temporary bus only.

python scripts/bench_live.py                    # measure; about a minute
python scripts/bench_live.py --play --agents 40 # keep traffic flowing to look at
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "src"))

from agent_bus import AgentBus  # noqa: E402
from agent_bus.cli import OPEN_KINDS  # noqa: E402

PROVIDERS = ("claude-code", "codex", "antigravity", "cursor")
ROLES = ("api", "ui", "tests", "docs", "search", "auth", "infra", "review")
TOPICS = ("tasks", "builds", "reviews", "releases", "schema", "incidents")
LINES = (
    ("request", "Can you check the pagination change before I merge it?"),
    ("reply", "Checked. The cursor is stable now and the tests pass."),
    ("note", "Rebased on main, no conflicts."),
    ("review", "Two comments on the retry loop, otherwise good."),
    ("decision", "We keep the old field for one release, then remove it."),
    ("blocker", "The migration test fails on an empty table."),
    ("handoff", "Parser is done. The remaining work is the error messages."),
)
ASKS = (
    "Merge the search branch, it is green",
    "Review the retry loop in the sync client",
    "Deploy the API to staging",
    "Find out why the build is twice as slow",
    "Write the migration for due dates",
)


class Load:
    def __init__(self, bus: AgentBus, agents: int, seed: int = 7) -> None:
        self.bus = bus
        self.random = random.Random(seed)
        self.jobs: list[tuple[float, str, str, int]] | None = None
        self.names = [
            f"{PROVIDERS[i % len(PROVIDERS)].split('-')[0]}-{ROLES[(i // len(PROVIDERS)) % 8]}-{i + 1}"
            for i in range(agents)
        ]
        for i, name in enumerate(self.names):
            bus.register(
                name=name,
                provider=PROVIDERS[i % len(PROVIDERS)],
                role=f"{ROLES[(i // len(PROVIDERS)) % 8]} work",
                summary="Working through the task list",
                topics=self.random.sample(TOPICS, 2),
            )
            if i % 9 == 0:
                bus.claim(session_ref=name, resource=f"src/module_{i}/")
            if i % 11 == 5:
                bus.update_status(session_ref=name, status="blocked")
            elif i % 4 == 3:
                bus.update_status(session_ref=name, status="idle")

    def send(self) -> float:
        """Send one message and return how long the call took, in ms."""
        sender, peer = self.random.sample(self.names, 2)
        roll = self.random.random()
        if roll < 0.04:
            target = "all"
        elif roll < 0.3:
            target = f"#{self.random.choice(TOPICS)}"
        else:
            target = peer
        kind, body = self.random.choice(LINES)
        if self.jobs is not None and target[0] == "#" and kind in OPEN_KINDS:
            kind, body = LINES[2]  # requests to topics come from work()
        start = time.perf_counter()
        self.bus.send(from_ref=sender, to_ref=target, kind=kind, body=body)
        return (time.perf_counter() - start) * 1000

    def add_queues(self) -> None:
        """Give the topics rules, so that requests posted to them stay open."""
        for topic in TOPICS:
            self.bus.topic_set(
                session_ref=self.names[0], name=topic, purpose=f"Ask about {topic}"
            )
        self.jobs = []

    def work(self) -> None:
        """Post a request, let somebody take one, and answer those that are done."""
        now = time.monotonic()
        for job in [job for job in self.jobs if job[0] < now]:
            self.jobs.remove(job)
            _, name, topic, request = job
            self.bus.send(
                **{"from_ref": name, "to_ref": f"#{topic}", "kind": "reply"},
                **{"reply_to": request, "body": "Done."},
            )
        if self.random.random() < 0.25:
            topic, sender = self.random.choice(TOPICS), self.random.choice(self.names)
            body = self.random.choice(ASKS)
            sent = self.bus.send(
                from_ref=sender, to_ref=f"#{topic}", kind="request", body=body
            )
            if self.random.random() < 0.85:
                name = self.random.choice([n for n in self.names if n != sender])
                self.bus.claim(session_ref=name, resource=f"request:{sent['id']}")
                ends = now + self.random.uniform(8, 40)
                self.jobs.append((ends, name, topic, sent["id"]))


def cli(bus_dir: str, *args: str) -> list[str]:
    return [
        sys.executable,
        str(REPO_ROOT / "src/agent_bus/cli.py"),
        "--bus-dir",
        bus_dir,
        *args,
    ]


class Viewer:
    """The real server plus streaming clients, each in its own process."""

    def __init__(self, bus_dir: str, tabs: int) -> None:
        self.server = subprocess.Popen(
            [sys.executable, "-m", "agent_bus", "--bus-dir", bus_dir]
            + ["--json", "live", "--no-open", "--port", "0"],
            cwd=REPO_ROOT / "src",
            stdout=subprocess.PIPE,
            text=True,
        )
        self.url = json.loads(self.server.stdout.readline())["url"]
        self.tabs = [
            subprocess.Popen(
                ["curl", "-sN", self.url + "events"], stdout=subprocess.DEVNULL
            )
            for _ in range(tabs)
        ]
        time.sleep(0.5)

    def usage(self) -> tuple[float, float]:
        """Return (CPU seconds used so far, resident memory in MB)."""
        out = subprocess.check_output(
            ["ps", "-o", "time=,rss=", "-p", str(self.server.pid)], text=True
        )
        cpu, rss = out.split()
        seconds = 0.0
        for part in cpu.replace("-", ":").split(":"):
            seconds = seconds * 60 + float(part)
        return seconds, int(rss) / 1024

    def close(self) -> None:
        for proc in (*self.tabs, self.server):
            proc.terminate()
            proc.wait()


def run_load(load: Load, seconds: float, burst: int) -> list[float]:
    """Send ``burst`` messages back to back at the start of every second."""
    took = []
    for tick in range(int(seconds)):
        end = time.monotonic() + 1
        took += [load.send() for _ in range(burst)]
        time.sleep(max(0.0, end - time.monotonic()))
        if tick and end < time.monotonic() - 0.5:
            print("  note: this machine cannot send the burst within a second")
    return took


def cli_sends(load: Load, bus_dir: str, count: int) -> list[float]:
    took = []
    for i in range(count):
        args = ("send", "--as", load.names[0], "--to", load.names[1], f"cli {i}")
        start = time.perf_counter()
        subprocess.run(cli(bus_dir, *args), check=True, stdout=subprocess.DEVNULL)
        took.append((time.perf_counter() - start) * 1000)
    return took


def describe(values: list[float]) -> str:
    ranked = sorted(values)
    return (
        f"median {statistics.median(ranked):6.2f} ms   "
        f"p95 {ranked[int(len(ranked) * 0.95)]:6.2f} ms   "
        f"p99 {ranked[int(len(ranked) * 0.99)]:6.2f} ms   n={len(ranked)}"
    )


def measure(args: argparse.Namespace, bus_dir: str) -> None:
    load = Load(AgentBus(bus_dir), args.agents)
    sends: dict[bool, list[float]] = {False: [], True: []}
    cold: dict[bool, list[float]] = {False: [], True: []}
    busy_cpu, busy_time, memory = 0.0, 0.0, 0.0
    idle_cpu = 0.0
    # Alternate, so drift on the machine lands on both sides equally.
    for viewing in (False, True, True, False, False, True):
        viewer = Viewer(bus_dir, args.tabs) if viewing else None
        before, start = viewer.usage()[0] if viewer else 0.0, time.monotonic()
        sends[viewing] += run_load(load, args.seconds, args.burst)
        if viewer:
            after, rss = viewer.usage()
            busy_cpu += after - before
            busy_time += time.monotonic() - start
            memory = max(memory, rss)
        cold[viewing] += cli_sends(load, bus_dir, 12)
        if viewer:
            time.sleep(1)
            before = viewer.usage()[0]
            time.sleep(3)
            idle_cpu += viewer.usage()[0] - before
            viewer.close()
    print(
        f"{args.agents} agents, {args.burst} messages burst every second, "
        f"{args.tabs} streaming clients"
    )
    print(f"send, viewer off      {describe(sends[False])}")
    print(f"send, viewer on       {describe(sends[True])}")
    print(f"CLI send, viewer off  {describe(cold[False])}")
    print(f"CLI send, viewer on   {describe(cold[True])}")
    print(f"server CPU under load {100 * busy_cpu / busy_time:.1f}% of one core")
    print(f"server CPU, quiet bus {100 * idle_cpu / 9:.1f}% of one core")
    print(f"server memory         {memory:.0f} MB")


def play(args: argparse.Namespace, bus_dir: str) -> None:
    load = Load(AgentBus(bus_dir), args.agents)
    load.add_queues()
    print(f"agent-bus --bus-dir {bus_dir} live", flush=True)
    while True:
        end = time.monotonic() + 1
        load.work()
        for _ in range(args.burst):
            load.send()
            time.sleep(0 if args.burst > 20 else 1 / args.burst / 1.5)
        time.sleep(max(0.0, end - time.monotonic()))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agents", type=int, default=200)
    parser.add_argument("--burst", type=int, default=100, help="messages per second")
    parser.add_argument("--tabs", type=int, default=3)
    parser.add_argument("--seconds", type=int, default=5, help="length of each phase")
    parser.add_argument("--play", action="store_true", help="send until Ctrl-C")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="agent-bus-bench-") as tmp:
        try:
            (play if args.play else measure)(args, str(Path(tmp) / ".agent-bus"))
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
