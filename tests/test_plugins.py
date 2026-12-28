from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from agent_bus import AgentBus, __version__, install_plugin, live
from agent_bus import main as cli_main
from agent_bus.cli import _iso

REPO_ROOT = Path(__file__).resolve().parent.parent
PLUGINS_DIR = REPO_ROOT / "plugins"
CLI_SOURCE = REPO_ROOT / "src" / "agent_bus" / "cli.py"
CORE_SOURCE = REPO_ROOT / "scripts" / "_hook_core.py"
_HAS_REPO_MARKETPLACES = (REPO_ROOT / ".claude-plugin" / "marketplace.json").is_file()
_REPO_ONLY = pytest.mark.skipif(
    not _HAS_REPO_MARKETPLACES,
    reason="repo marketplace and synced plugin bundles are not shipped in sdist",
)


def _run_hook(
    hook_script: Path,
    payload: dict,
    *,
    cwd: Path,
    env_extra: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env.pop("AGENT_BUS_AS", None)
    env.pop("AGENT_BUS_DIR", None)
    env.pop("CLAUDE_EFFORT", None)  # set when the suite runs inside Claude Code
    if env_extra:
        env.update(env_extra)
    return subprocess.run(
        [sys.executable, "-BS", str(hook_script)],
        input=json.dumps(payload),
        text=True,
        capture_output=True,
        cwd=str(cwd),
        env=env,
        check=True,
    )


def _run_cli(cli_script: Path, cwd: Path, *args: str) -> str:
    env = os.environ.copy()
    env.pop("AGENT_BUS_AS", None)
    env.pop("AGENT_BUS_DIR", None)
    proc = subprocess.run(
        [sys.executable, "-BS", str(cli_script), *args],
        text=True,
        capture_output=True,
        cwd=str(cwd),
        env=env,
        check=True,
    )
    return proc.stdout


@_REPO_ONLY
def test_manifests_and_marketplaces_are_valid() -> None:
    # Antigravity
    agy_root = PLUGINS_DIR / "antigravity"
    agy = json.loads((agy_root / "plugin.json").read_text(encoding="utf-8"))
    assert agy["name"] == "agent-bus"
    assert agy["version"] == __version__
    assert isinstance(agy["repository"], str)
    assert agy["repository"].startswith("https://")
    assert (agy_root / agy["logo"]).is_file()
    assert len(agy["suggestedPrompts"]) == 3
    assert (agy_root / "rules" / "AGENTS.md").is_file()
    assert (agy_root / "skills" / "agent-bus" / "SKILL.md").is_file()
    agy_hooks = json.loads((agy_root / "hooks.json").read_text(encoding="utf-8"))
    assert "agent-bus" in agy_hooks

    # Claude Code
    cc_root = PLUGINS_DIR / "claude-code"
    cc = json.loads(
        (cc_root / ".claude-plugin" / "plugin.json").read_text(encoding="utf-8")
    )
    assert cc["name"] == "agent-bus"
    assert cc["version"] == __version__
    assert (cc_root / "skills" / "agent-bus" / "SKILL.md").is_file()
    cc_hooks = json.loads(
        (cc_root / "hooks" / "hooks.json").read_text(encoding="utf-8")
    )
    assert set(cc_hooks["hooks"]) == {
        "SessionStart",
        "UserPromptSubmit",
        "PreToolUse",
        "PostToolUse",
        "PostToolUseFailure",
        "SubagentStart",
        "Stop",
        "SubagentStop",
        "StopFailure",
        "Interrupt",
        "SessionEnd",
    }

    cc_mkt = json.loads(
        (REPO_ROOT / ".claude-plugin" / "marketplace.json").read_text(encoding="utf-8")
    )
    assert cc_mkt["name"] == "agent-bus"
    assert cc_mkt["metadata"]["version"] == __version__
    assert cc_mkt["plugins"][0]["name"] == "agent-bus"
    assert cc_mkt["plugins"][0]["version"] == __version__
    assert (REPO_ROOT / cc_mkt["plugins"][0]["source"]).resolve() == cc_root.resolve()

    # Codex
    codex_root = PLUGINS_DIR / "codex"
    codex = json.loads(
        (codex_root / ".codex-plugin" / "plugin.json").read_text(encoding="utf-8")
    )
    assert codex["name"] == "agent-bus"
    assert codex["version"] == __version__
    assert (codex_root / codex["skills"] / "agent-bus" / "SKILL.md").is_file()
    assert (codex_root / codex["hooks"]).is_file()
    assert (codex_root / codex["interface"]["logo"]).is_file()
    codex_hooks = json.loads((codex_root / "hooks.json").read_text(encoding="utf-8"))
    assert set(codex_hooks["hooks"]) == {
        "SessionStart",
        "UserPromptSubmit",
        "PreToolUse",
        "PostToolUse",
        "Stop",
        "Interrupt",
        "SessionEnd",
        "PostModelRequest",
    }

    codex_mkt = json.loads(
        (REPO_ROOT / ".agents" / "plugins" / "marketplace.json").read_text(
            encoding="utf-8"
        )
    )
    assert codex_mkt["name"] == "agent-bus"
    assert codex_mkt["plugins"][0]["name"] == "agent-bus"
    assert (
        REPO_ROOT / codex_mkt["plugins"][0]["source"]["path"]
    ).resolve() == codex_root.resolve()

    # Cursor
    cursor_root = PLUGINS_DIR / "cursor"
    cursor = json.loads(
        (cursor_root / ".cursor-plugin" / "plugin.json").read_text(encoding="utf-8")
    )
    assert cursor["name"] == "agent-bus"
    assert cursor["version"] == __version__
    assert (cursor_root / cursor["skills"] / "agent-bus" / "SKILL.md").is_file()
    assert (cursor_root / cursor["rules"] / "agent-bus.mdc").is_file()
    assert (cursor_root / cursor["hooks"]).is_file()
    cursor_hooks = json.loads(
        (cursor_root / "hooks" / "hooks.json").read_text(encoding="utf-8")
    )
    assert cursor_hooks["version"] == 1
    assert set(cursor_hooks["hooks"]) == {
        "sessionStart",
        "beforeSubmitPrompt",
        "preToolUse",
        "postToolUse",
        "stop",
        "sessionEnd",
    }

    cursor_mkt = json.loads(
        (REPO_ROOT / ".cursor-plugin" / "marketplace.json").read_text(encoding="utf-8")
    )
    assert cursor_mkt["name"] == "agent-bus"
    assert cursor_mkt["metadata"]["version"] == __version__
    assert (
        REPO_ROOT / cursor_mkt["plugins"][0]["source"]
    ).resolve() == cursor_root.resolve()


@_REPO_ONLY
def test_routing_and_role_rules_are_the_same_in_every_skill() -> None:
    def section(path: Path) -> str:
        text = path.read_text(encoding="utf-8")
        return text.split("## Where a message goes\n")[1].split("\n## Scratchpad")[0]

    source = section(REPO_ROOT / "skills" / "agent-bus" / "SKILL.md")
    copies = sorted(PLUGINS_DIR.glob("*/skills/agent-bus/SKILL.md"))
    assert len(copies) == 4
    for copy in copies:
        assert section(copy) == source, copy


@_REPO_ONLY
@pytest.mark.parametrize("client", ["antigravity", "claude-code", "codex", "cursor"])
def test_bundled_scripts_match_source(client: str) -> None:
    bundled_cli = PLUGINS_DIR / client / "scripts" / "agent-bus"
    bundled_core = PLUGINS_DIR / client / "scripts" / "_hook_core.py"
    assert bundled_cli.is_file()
    assert bundled_core.is_file()
    assert bundled_cli.read_bytes() == CLI_SOURCE.read_bytes()
    assert bundled_core.read_bytes() == CORE_SOURCE.read_bytes()
    assert not (PLUGINS_DIR / client / "scripts" / "__pycache__").exists()


@_REPO_ONLY
def test_antigravity_hook_lifecycle(tmp_path: Path) -> None:
    plugin = PLUGINS_DIR / "antigravity"
    hook = plugin / "scripts" / "hook.py"
    cli = plugin / "scripts" / "agent-bus"

    repo = tmp_path / "repo"
    art = tmp_path / "artifacts"
    (repo / ".git").mkdir(parents=True)
    art.mkdir()

    base = {
        "conversationId": "conv-agy-1",
        "workspacePaths": [str(repo)],
        "artifactDirectoryPath": str(art),
        "cwd": str(repo),
    }

    assert (
        json.loads(
            _run_hook(
                hook, {**base, "hookEventName": "SessionStart"}, cwd=plugin
            ).stdout
        )
        == {}
    )
    assert (
        json.loads(
            _run_hook(
                hook,
                {**base, "hookEventName": "PreInvocation", "invocationNum": 0},
                cwd=plugin,
            ).stdout
        )
        == {}
    )
    assert json.loads(
        _run_hook(
            hook,
            {
                **base,
                "hookEventName": "PreToolUse",
                "toolCall": {
                    "id": "1",
                    "name": "edit_file",
                    "args": {"Path": str(repo / "src/api.py")},
                },
            },
            cwd=plugin,
        ).stdout
    ) == {"decision": "allow"}

    _run_cli(
        cli,
        repo,
        "register",
        "--name",
        "claude-api",
        "--provider",
        "claude-code",
        "--summary",
        "API",
    )
    _run_cli(
        cli, repo, "claim", "--as", "claude-api", "src/api/", "--note", "pagination"
    )

    ss = json.loads(
        _run_hook(hook, {**base, "hookEventName": "SessionStart"}, cwd=plugin).stdout
    )
    assert "claude-api" in ss["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert "src/api/" in ss["injectSteps"][0]["systemMessage"]["systemMessage"]

    # Register WITHOUT --sync when a broadcast already exists; must still deliver!
    _run_cli(
        cli, repo, "send", "--as", "claude-api", "--to", "all", "Pre-register note"
    )
    _run_cli(cli, repo, "register", "--name", "Agy-UI", "--provider", "antigravity")
    assert (
        json.loads(
            _run_hook(
                hook,
                {
                    **base,
                    "hookEventName": "PostToolUse",
                    "toolCall": {
                        "id": "2",
                        "name": "run_command",
                        "args": {
                            "CommandLine": 'agent-bus register --summary "fix a && b" --name Agy-UI --provider antigravity'
                        },
                    },
                },
                cwd=plugin,
            ).stdout
        )
        == {}
    )

    # Pre-existing unread message must be delivered (not masked by PostToolUse)
    pi0 = json.loads(
        _run_hook(
            hook,
            {**base, "hookEventName": "PreInvocation", "invocationNum": 0},
            cwd=plugin,
        ).stdout
    )
    assert (
        "Pre-register note" in pi0["injectSteps"][0]["systemMessage"]["systemMessage"]
    )

    # False-positive leave commands MUST NOT clear the handle
    for benign in (
        f"pytest {repo}/agent-bus -k leave",
        "echo agent-bus leave",
        "# agent-bus leave --as agy-ui",
    ):
        _run_hook(
            hook,
            {
                **base,
                "hookEventName": "PostToolUse",
                "toolCall": {
                    "id": "b",
                    "name": "run_command",
                    "args": {"CommandLine": benign},
                },
            },
            cwd=plugin,
        )

    # Send 12 unread messages -> first PreInvocation delivers 10, second delivers remaining 2!
    for i in range(12):
        _run_cli(
            cli, repo, "send", "--as", "claude-api", "--to", "agy-ui", f"batch-msg-{i}"
        )

    pi1 = json.loads(
        _run_hook(
            hook,
            {**base, "hookEventName": "PreInvocation", "invocationNum": 0},
            cwd=plugin,
        ).stdout
    )
    msg1 = pi1["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert "10 unread message(s)" in msg1
    assert "batch-msg-0" in msg1 and "batch-msg-9" in msg1

    pi2 = json.loads(
        _run_hook(
            hook,
            {**base, "hookEventName": "PreInvocation", "invocationNum": 1},
            cwd=plugin,
        ).stdout
    )
    msg2 = pi2["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert "2 unread message(s)" in msg2
    assert "batch-msg-10" in msg2 and "batch-msg-11" in msg2

    # Third PreInvocation short-circuits cleanly
    assert (
        json.loads(
            _run_hook(
                hook,
                {**base, "hookEventName": "PreInvocation", "invocationNum": 2},
                cwd=plugin,
            ).stdout
        )
        == {}
    )

    # PreToolUse claim guard
    conflict = json.loads(
        _run_hook(
            hook,
            {
                **base,
                "hookEventName": "PreToolUse",
                "toolCall": {
                    "id": "3",
                    "name": "edit_file",
                    "args": {"Path": str(repo / "src/api/routes.py")},
                },
            },
            cwd=plugin,
        ).stdout
    )
    assert conflict["decision"] == "ask"
    assert "claude-api" in conflict["reason"]

    # Own claim does not conflict
    _run_cli(cli, repo, "claim", "--as", "agy-ui", "src/ui/")
    own = json.loads(
        _run_hook(
            hook,
            {
                **base,
                "hookEventName": "PreToolUse",
                "toolCall": {
                    "id": "4",
                    "name": "edit_file",
                    "args": {"Path": str(repo / "src/ui/app.py")},
                },
            },
            cwd=plugin,
        ).stdout
    )
    assert own == {"decision": "allow"}

    # Antigravity automatically tracks model + effort from transcript.jsonl
    transcript_dir = art / ".system_generated" / "logs"
    transcript_dir.mkdir(parents=True, exist_ok=True)
    transcript = transcript_dir / "transcript.jsonl"
    transcript.write_text(
        json.dumps({"type": "PLANNER_RESPONSE", "model": "gemini-4-neon-high"}) + "\n",
        encoding="utf-8",
    )
    _run_hook(
        hook,
        {
            **base,
            "hookEventName": "PostToolUse",
            "toolCall": {
                "id": "4b",
                "name": "run_command",
                "args": {"CommandLine": "ls"},
            },
        },
        cwd=plugin,
    )
    sessions_after = json.loads(_run_cli(cli, repo, "--json", "sessions"))
    assert {s["name"]: s["model"] for s in sessions_after}[
        "agy-ui"
    ] == "gemini-4-neon-high"
    # Follows mid-session model/effort switch on PreInvocation
    with transcript.open("a", encoding="utf-8") as fh:
        fh.write(
            json.dumps({"type": "PLANNER_RESPONSE", "model": "gemini-4-neon-medium"})
            + "\n"
        )
    _run_hook(
        hook,
        {**base, "hookEventName": "PreInvocation", "invocationNum": 1},
        cwd=plugin,
    )
    sessions_after2 = json.loads(_run_cli(cli, repo, "--json", "sessions"))
    assert {s["name"]: s["model"] for s in sessions_after2}[
        "agy-ui"
    ] == "gemini-4-neon-medium"

    # Lowercase leave clears uppercase-registered Agy-UI
    _run_cli(cli, repo, "leave", "--as", "agy-ui")
    _run_hook(
        hook,
        {
            **base,
            "hookEventName": "PostToolUse",
            "toolCall": {
                "id": "5",
                "name": "run_command",
                "args": {"CommandLine": "agent-bus leave --as agy-ui"},
            },
        },
        cwd=plugin,
    )
    _run_cli(cli, repo, "send", "--as", "claude-api", "--to", "all", "after leave")
    assert (
        json.loads(
            _run_hook(
                hook,
                {**base, "hookEventName": "PreInvocation", "invocationNum": 0},
                cwd=plugin,
            ).stdout
        )
        == {}
    )


@_REPO_ONLY
def test_worktree_symlink_and_readonly_regressions(tmp_path: Path) -> None:
    plugin = PLUGINS_DIR / "antigravity"
    hook = plugin / "scripts" / "hook.py"
    cli = plugin / "scripts" / "agent-bus"

    # Main checkout + sibling worktree + nested .claude/worktrees/wt2 + symlinked path
    main_repo = tmp_path / "main-repo"
    (main_repo / ".git" / "worktrees" / "wt1").mkdir(parents=True)
    (main_repo / ".git" / "worktrees" / "wt2").mkdir(parents=True)
    (main_repo / ".git" / "worktrees" / "wt1" / "commondir").write_text(
        "../..\n", encoding="utf-8"
    )
    (main_repo / ".git" / "worktrees" / "wt2" / "commondir").write_text(
        "../..\n", encoding="utf-8"
    )

    sibling_wt = tmp_path / "sibling-wt1"
    (sibling_wt / "src" / "api").mkdir(parents=True)
    (sibling_wt / ".git").write_text(
        f"gitdir: {main_repo / '.git' / 'worktrees' / 'wt1'}\n", encoding="utf-8"
    )

    nested_wt = main_repo / ".claude" / "worktrees" / "wt2"
    (nested_wt / "src" / "api").mkdir(parents=True)
    (nested_wt / ".git").write_text(
        f"gitdir: {main_repo / '.git' / 'worktrees' / 'wt2'}\n", encoding="utf-8"
    )

    sym_wt = tmp_path / "sym-wt1"
    sym_wt.symlink_to(sibling_wt)

    # Peer registers and claims src/api/ from main checkout
    _run_cli(
        cli, main_repo, "register", "--name", "peer-a", "--provider", "claude-code"
    )
    _run_cli(cli, main_repo, "claim", "--as", "peer-a", "src/api/", "--note", "locked")

    art = tmp_path / "art"
    art.mkdir()

    # 1. Sibling worktree edit MUST trigger claim conflict
    c1 = json.loads(
        _run_hook(
            hook,
            {
                "conversationId": "wt-conv-1",
                "workspacePaths": [str(sibling_wt)],
                "artifactDirectoryPath": str(art),
                "cwd": str(sibling_wt),
                "hookEventName": "PreToolUse",
                "toolCall": {
                    "id": "1",
                    "name": "edit_file",
                    "args": {"Path": str(sibling_wt / "src/api/routes.py")},
                },
            },
            cwd=plugin,
        ).stdout
    )
    assert c1["decision"] == "ask" and "peer-a" in c1["reason"]

    # 2. Nested .claude/worktrees/wt2 edit MUST trigger claim conflict
    c2 = json.loads(
        _run_hook(
            hook,
            {
                "conversationId": "wt-conv-2",
                "workspacePaths": [str(nested_wt)],
                "artifactDirectoryPath": str(art),
                "cwd": str(nested_wt),
                "hookEventName": "PreToolUse",
                "toolCall": {
                    "id": "2",
                    "name": "edit_file",
                    "args": {"Path": str(nested_wt / "src/api/routes.py")},
                },
            },
            cwd=plugin,
        ).stdout
    )
    assert c2["decision"] == "ask" and "peer-a" in c2["reason"]

    # 3. Relative path from subdirectory + symlinked cwd MUST trigger claim conflict
    c3 = json.loads(
        _run_hook(
            hook,
            {
                "conversationId": "wt-conv-3",
                "workspacePaths": [str(sym_wt)],
                "artifactDirectoryPath": str(art),
                "cwd": str(sym_wt / "src" / "api"),
                "hookEventName": "PreToolUse",
                "toolCall": {
                    "id": "3",
                    "name": "edit_file",
                    "args": {"Path": "routes.py"},
                },
            },
            cwd=plugin,
        ).stdout
    )
    assert c3["decision"] == "ask" and "peer-a" in c3["reason"]

    # 4. Read-only bus.db fallback delivers unread messages without crashing
    _run_cli(
        cli, main_repo, "register", "--name", "reader-agy", "--provider", "antigravity"
    )
    _run_cli(
        cli, main_repo, "send", "--as", "peer-a", "--to", "reader-agy", "Read-only msg"
    )
    db_file = main_repo / ".agent-bus" / "bus.db"
    orig_mode = stat.S_IMODE(db_file.stat().st_mode)
    db_file.chmod(0o444)
    try:
        ro = json.loads(
            _run_hook(
                hook,
                {
                    "conversationId": "ro-conv",
                    "workspacePaths": [str(main_repo)],
                    "artifactDirectoryPath": str(art),
                    "cwd": str(main_repo),
                    "hookEventName": "PreInvocation",
                    "invocationNum": 0,
                },
                cwd=plugin,
                env_extra={"AGENT_BUS_AS": "reader-agy"},
            ).stdout
        )
        assert "Read-only msg" in ro["injectSteps"][0]["systemMessage"]["systemMessage"]
    finally:
        db_file.chmod(orig_mode)

    # 5. Relative --bus-dir in PostToolUse resolves against payload cwd, not plugin cwd
    custom_bus = tmp_path / "custom-repo" / "my-bus"
    (tmp_path / "custom-repo").mkdir()
    _run_cli(
        cli,
        tmp_path / "custom-repo",
        "--bus-dir",
        "./my-bus",
        "register",
        "--name",
        "custom-agy",
        "--provider",
        "antigravity",
    )
    _run_cli(
        cli,
        tmp_path / "custom-repo",
        "--bus-dir",
        "./my-bus",
        "register",
        "--name",
        "custom-peer",
        "--provider",
        "codex",
    )
    _run_cli(
        cli,
        tmp_path / "custom-repo",
        "--bus-dir",
        "./my-bus",
        "send",
        "--as",
        "custom-peer",
        "--to",
        "custom-agy",
        "Relative bus-dir ping",
    )
    _run_hook(
        hook,
        {
            "conversationId": "rel-bus-conv",
            "workspacePaths": [str(tmp_path / "custom-repo")],
            "artifactDirectoryPath": str(art),
            "cwd": str(tmp_path / "custom-repo"),
            "hookEventName": "PostToolUse",
            "toolCall": {
                "id": "rb",
                "name": "run_command",
                "args": {
                    "CommandLine": "agent-bus --bus-dir ./my-bus register --name custom-agy --provider antigravity"
                },
            },
        },
        cwd=plugin,
    )
    rb_out = json.loads(
        _run_hook(
            hook,
            {
                "conversationId": "rel-bus-conv",
                "workspacePaths": [str(tmp_path / "custom-repo")],
                "artifactDirectoryPath": str(art),
                "cwd": str(tmp_path / "custom-repo"),
                "hookEventName": "PreInvocation",
                "invocationNum": 0,
            },
            cwd=plugin,
            env_extra={"AGENT_BUS_DIR": str(custom_bus)},
        ).stdout
    )
    assert (
        "Relative bus-dir ping"
        in rb_out["injectSteps"][0]["systemMessage"]["systemMessage"]
    )


@_REPO_ONLY
def test_claude_code_hook_lifecycle(tmp_path: Path) -> None:
    plugin = PLUGINS_DIR / "claude-code"
    hook = plugin / "scripts" / "hook.py"
    cli = plugin / "scripts" / "agent-bus"

    repo = tmp_path / "repo"
    data = tmp_path / "claude-data"
    (repo / ".git").mkdir(parents=True)
    data.mkdir()
    env = {"CLAUDE_PLUGIN_DATA": str(data)}

    base = {"session_id": "cc-sess-1", "cwd": str(repo)}

    assert (
        _run_hook(
            hook, {**base, "hook_event_name": "SessionStart"}, cwd=repo, env_extra=env
        ).stdout
        == ""
    )
    assert (
        _run_hook(
            hook,
            {**base, "hook_event_name": "UserPromptSubmit"},
            cwd=repo,
            env_extra=env,
        ).stdout
        == ""
    )

    _run_cli(
        cli,
        repo,
        "register",
        "--name",
        "agy-ui",
        "--provider",
        "antigravity",
        "--summary",
        "UI",
    )
    _run_cli(cli, repo, "claim", "--as", "agy-ui", "src/ui/", "--note", "task list")

    ss = json.loads(
        _run_hook(
            hook, {**base, "hook_event_name": "SessionStart"}, cwd=repo, env_extra=env
        ).stdout
    )
    assert ss["hookSpecificOutput"]["hookEventName"] == "SessionStart"
    assert "agy-ui" in ss["hookSpecificOutput"]["additionalContext"]
    assert "Coordinator:" not in ss["hookSpecificOutput"]["additionalContext"]

    # Roles are named even when newer peers push them off the peer list.
    for name, role in (("lead", "Coordinator"), ("rev", "reviewer")):
        _run_cli(
            cli,
            repo,
            *("register", "--name", name, "--provider", "codex", "--role", role),
        )
    for i in range(8):
        _run_cli(cli, repo, "register", "--name", f"peer-{i}", "--provider", "codex")
    ss = json.loads(
        _run_hook(
            hook, {**base, "hook_event_name": "SessionStart"}, cwd=repo, env_extra=env
        ).stdout
    )
    context = ss["hookSpecificOutput"]["additionalContext"]
    assert "Coordinator: lead." in context
    assert "Reviewer: rev." in context
    assert "Integrator:" not in context

    _run_cli(cli, repo, "register", "--name", "claude-api", "--provider", "claude-code")
    _run_hook(
        hook,
        {
            **base,
            "hook_event_name": "PostToolUse",
            "tool_name": "Bash",
            "tool_input": {
                "command": "agent-bus register --name claude-api --provider claude-code --sync"
            },
            "tool_response": {"exit_code": 0},
        },
        cwd=repo,
        env_extra=env,
    )

    # Oversized message gets truncated cleanly
    big_body = "x" * 3000
    _run_cli(
        cli,
        repo,
        "send",
        "--as",
        "agy-ui",
        "--to",
        "claude-api",
        "--kind",
        "request",
        big_body,
    )
    ups1 = json.loads(
        _run_hook(
            hook,
            {**base, "hook_event_name": "UserPromptSubmit"},
            cwd=repo,
            env_extra=env,
        ).stdout
    )
    ctx = ups1["hookSpecificOutput"]["additionalContext"]
    assert ups1["hookSpecificOutput"]["hookEventName"] == "UserPromptSubmit"
    assert "...[truncated]" in ctx
    assert (
        _run_hook(
            hook,
            {**base, "hook_event_name": "UserPromptSubmit"},
            cwd=repo,
            env_extra=env,
        ).stdout
        == ""
    )

    # A message sent during a turn arrives after the next shell command, and only in
    # the session itself: a subagent would swallow it.
    _run_cli(cli, repo, "send", "--as", "agy-ui", "--to", "claude-api", "Stop now")
    after_command = {
        **base,
        "hook_event_name": "PostToolUse",
        "tool_name": "Bash",
        "tool_input": {"command": "ls"},
        "tool_response": {"exit_code": 0},
    }
    heard = [
        _run_hook(hook, payload, cwd=repo, env_extra=env).stdout
        for payload in ({**after_command, "agent_id": "a1"}, after_command)
    ]
    assert heard[0] == ""
    assert "Stop now" in heard[1]

    def model_after(extra_env: dict[str, str] | None = None, **payload):
        run_env = {**env, **(extra_env or {})}
        _run_hook(hook, {**after_command, **payload}, cwd=repo, env_extra=run_env)
        listed = json.loads(_run_cli(cli, repo, "--json", "sessions"))
        return {s["name"]: s["model"] for s in listed}["claude-api"]

    assert model_after(model="opus") == "opus"
    assert model_after(model="haiku", agent_id="a1") == "opus"
    assert model_after(model="sonnet") == "sonnet"
    # Thinking effort from payload (string and dict), without duplication
    assert model_after(model="claude-opus-5-6", effort="high") == "claude-opus-5-6-high"
    assert (
        model_after(model="claude-opus-5-6", effort={"level": "max"})
        == "claude-opus-5-6-max"
    )
    assert (
        model_after(model="claude-opus-5-6-high", effort="high")
        == "claude-opus-5-6-high"
    )
    # Transcript effort beats stale env var and ignores sidechain entries
    cc_transcript = tmp_path / "cc-transcript.jsonl"
    cc_transcript.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {"model": "claude-opus-5-6"},
                        "effort": "xhigh",
                        "perTurnEffort": "xhigh",
                    }
                ),
                json.dumps(
                    {
                        "type": "assistant",
                        "isSidechain": True,
                        "message": {"model": "claude-haiku-4-5"},
                        "effort": "low",
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    assert (
        model_after(
            extra_env={"CLAUDE_CODE_EFFORT_LEVEL": "low"},
            model="claude-opus-5-6",
            transcript_path=str(cc_transcript),
        )
        == "claude-opus-5-6-xhigh"
    )
    # Switching to a different model does not inherit stale transcript effort
    assert (
        model_after(
            model="claude-sonnet-4-6",
            transcript_path=str(cc_transcript),
        )
        == "claude-sonnet-4-6"
    )
    # Env fallback works when payload and transcript have no effort,
    # but does not override a matching transcript turn with no effort (e.g. non-thinking model)
    assert (
        model_after(
            extra_env={"CLAUDE_CODE_EFFORT_LEVEL": "medium"},
            model="claude-sonnet-4-6",
        )
        == "claude-sonnet-4-6-medium"
    )
    haiku_transcript = tmp_path / "haiku-transcript.jsonl"
    haiku_transcript.write_text(
        json.dumps({"type": "assistant", "message": {"model": "claude-haiku-4-5"}})
        + "\n",
        encoding="utf-8",
    )
    assert (
        model_after(
            extra_env={"CLAUDE_CODE_EFFORT_LEVEL": "high"},
            model="claude-haiku-4-5",
            transcript_path=str(haiku_transcript),
        )
        == "claude-haiku-4-5"
    )
    # Registering with --effort combines cleanly without duplication
    again = "agent-bus register --name claude-api --provider claude-code"
    _run_cli(
        cli, repo, *again.split()[1:], "--model", "claude-opus-5-6", "--effort", "high"
    )
    listed = json.loads(_run_cli(cli, repo, "--json", "sessions"))
    assert {s["name"]: s["model"] for s in listed}[
        "claude-api"
    ] == "claude-opus-5-6-high"
    _run_cli(
        cli,
        repo,
        *again.split()[1:],
        "--model",
        "gemini-4-neon-high",
        "--effort",
        "high",
    )
    listed2 = json.loads(_run_cli(cli, repo, "--json", "sessions"))
    assert {s["name"]: s["model"] for s in listed2}[
        "claude-api"
    ] == "gemini-4-neon-high"
    # Registering again without --model keeps the model, and a wrong one is corrected.
    _run_cli(cli, repo, *again.split()[1:])
    assert model_after() == "gemini-4-neon-high"
    _run_cli(cli, repo, *again.split()[1:], "--model", "guess")
    assert model_after(model="sonnet", tool_input={"command": again}) == "sonnet"

    conflict = json.loads(
        _run_hook(
            hook,
            {
                **base,
                "hook_event_name": "PreToolUse",
                "tool_name": "Edit",
                "tool_input": {"file_path": str(repo / "src/ui/list.tsx")},
            },
            cwd=repo,
            env_extra=env,
        ).stdout
    )
    assert conflict["hookSpecificOutput"]["permissionDecision"] == "ask"
    assert "agy-ui" in conflict["hookSpecificOutput"]["permissionDecisionReason"]


@_REPO_ONLY
def test_codex_hook_lifecycle(tmp_path: Path) -> None:
    plugin = PLUGINS_DIR / "codex"
    hook = plugin / "scripts" / "hook.py"
    cli = plugin / "scripts" / "agent-bus"

    repo = tmp_path / "repo"
    data = tmp_path / "codex-data"
    (repo / ".git").mkdir(parents=True)
    data.mkdir()
    env = {"PLUGIN_DATA": str(data)}

    base = {"session_id": "thr-codex-1", "cwd": str(repo)}

    assert (
        _run_hook(
            hook, {**base, "hook_event_name": "SessionStart"}, cwd=repo, env_extra=env
        ).stdout
        == ""
    )

    _run_cli(
        cli,
        repo,
        "register",
        "--name",
        "agy-auth",
        "--provider",
        "antigravity",
        "--summary",
        "OAuth",
    )
    _run_cli(
        cli, repo, "claim", "--as", "agy-auth", "src/auth/", "--note", "token refresh"
    )

    ss = json.loads(
        _run_hook(
            hook, {**base, "hook_event_name": "SessionStart"}, cwd=repo, env_extra=env
        ).stdout
    )
    assert ss["hookSpecificOutput"]["hookEventName"] == "SessionStart"
    assert "agy-auth" in ss["hookSpecificOutput"]["additionalContext"]

    _run_cli(cli, repo, "register", "--name", "codex-tests", "--provider", "codex")
    _run_hook(
        hook,
        {
            **base,
            "hook_event_name": "PostToolUse",
            "tool_name": "exec_command",
            "tool_input": {
                "cmd": [
                    "bash",
                    "-lc",
                    "agent-bus register --name codex-tests --provider codex --sync",
                ]
            },
            "tool_response": {"exit_code": 0},
        },
        cwd=repo,
        env_extra=env,
    )

    _run_cli(
        cli,
        repo,
        "send",
        "--as",
        "agy-auth",
        "--to",
        "codex-tests",
        "--kind",
        "review",
        "Please test refresh",
    )
    ups1 = json.loads(
        _run_hook(
            hook,
            {**base, "hook_event_name": "UserPromptSubmit"},
            cwd=repo,
            env_extra=env,
        ).stdout
    )
    assert "Please test refresh" in ups1["hookSpecificOutput"]["additionalContext"]
    assert (
        _run_hook(
            hook,
            {**base, "hook_event_name": "UserPromptSubmit"},
            cwd=repo,
            env_extra=env,
        ).stdout
        == ""
    )

    # Test apply_patch via tool_input.command with trailing ***, quotes, and *** Move to:
    patch = (
        "*** Begin Patch\n"
        '*** Update File: "src/other.py" ***\n'
        "*** Move to: src/auth/moved.py ***\n"
        "@@\n-a\n+b\n"
        "*** End Patch\n"
    )
    conflict = json.loads(
        _run_hook(
            hook,
            {
                **base,
                "hook_event_name": "PreToolUse",
                "tool_name": "apply_patch",
                "tool_input": {"command": patch},
            },
            cwd=repo,
            env_extra=env,
        ).stdout
    )
    assert conflict["hookSpecificOutput"]["permissionDecision"] == "deny"
    assert (
        "src/auth/moved.py"
        in conflict["hookSpecificOutput"]["permissionDecisionReason"]
    )

    # Codex records model + reasoning_effort from payload and turn_context transcript
    _run_hook(
        hook,
        {
            **base,
            "hook_event_name": "PostToolUse",
            "tool_name": "Bash",
            "tool_input": {"command": "ls"},
            "tool_response": {"exit_code": 0},
            "model": "gpt-5.3-codex",
            "reasoning_effort": "xhigh",
        },
        cwd=repo,
        env_extra=env,
    )
    codex_sessions = json.loads(_run_cli(cli, repo, "--json", "sessions"))
    assert {s["name"]: s["model"] for s in codex_sessions}[
        "codex-tests"
    ] == "gpt-5.3-codex-xhigh"
    codex_transcript = tmp_path / "codex-transcript.jsonl"
    codex_transcript.write_text(
        json.dumps(
            {
                "type": "turn_context",
                "payload": {"model": "gpt-5.3-codex", "effort": "medium"},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    _run_hook(
        hook,
        {
            **base,
            "hook_event_name": "PostToolUse",
            "tool_name": "Bash",
            "tool_input": {"command": "ls"},
            "tool_response": {"exit_code": 0},
            "transcript_path": str(codex_transcript),
        },
        cwd=repo,
        env_extra=env,
    )
    codex_sessions2 = json.loads(_run_cli(cli, repo, "--json", "sessions"))
    assert {s["name"]: s["model"] for s in codex_sessions2}[
        "codex-tests"
    ] == "gpt-5.3-codex-medium"


@_REPO_ONLY
def test_cursor_hook_lifecycle(tmp_path: Path) -> None:
    c_plugin = PLUGINS_DIR / "cursor"
    c_hook = c_plugin / "scripts" / "hook.py"
    c_cli = c_plugin / "scripts" / "agent-bus"

    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    data = tmp_path / "data"
    data.mkdir()
    c_env = {"CURSOR_PLUGIN_DATA": str(data)}
    c_base = {"conversation_id": "cur-1", "workspace_roots": [str(repo)]}

    assert (
        json.loads(
            _run_hook(
                c_hook,
                {**c_base, "hook_event_name": "sessionStart"},
                cwd=c_plugin,
                env_extra=c_env,
            ).stdout
        )
        == {}
    )

    _run_cli(
        c_cli, repo, "register", "--name", "claude-be", "--provider", "claude-code"
    )
    _run_cli(c_cli, repo, "claim", "--as", "claude-be", "src/db/", "--note", "schema")

    c_ss = json.loads(
        _run_hook(
            c_hook,
            {**c_base, "hook_event_name": "sessionStart"},
            cwd=c_plugin,
            env_extra=c_env,
        ).stdout
    )
    assert "claude-be" in c_ss["additional_context"]

    _run_cli(c_cli, repo, "register", "--name", "cursor-fe", "--provider", "cursor")
    _run_cli(
        c_cli, repo, "send", "--as", "claude-be", "--to", "cursor-fe", "Cursor ping"
    )
    c_ptu = json.loads(
        _run_hook(
            c_hook,
            {
                **c_base,
                "hook_event_name": "postToolUse",
                "tool_name": "Bash",
                "tool_input": {
                    "command": "agent-bus register --name cursor-fe --provider cursor"
                },
            },
            cwd=c_plugin,
            env_extra=c_env,
        ).stdout
    )
    assert "Cursor ping" in c_ptu["additional_context"]

    c_conflict = json.loads(
        _run_hook(
            c_hook,
            {
                **c_base,
                "hook_event_name": "preToolUse",
                "tool_name": "Edit",
                "tool_input": {"file_path": str(repo / "src/db/models.py")},
            },
            cwd=c_plugin,
            env_extra=c_env,
        ).stdout
    )
    assert c_conflict["permission"] == "ask"
    assert "claude-be" in c_conflict["user_message"]


@pytest.mark.parametrize(
    ("client", "start", "tool", "end"),
    [
        ("claude-code", "UserPromptSubmit", "PostToolUse", "Stop"),
        ("claude-code", "UserPromptSubmit", "PostToolUse", "Interrupt"),
        ("codex", "UserPromptSubmit", "PostToolUse", "Stop"),
        ("cursor", "beforeSubmitPrompt", "postToolUse", "stop"),
        ("antigravity", "PreInvocation", "PostToolUse", "Stop"),
    ],
)
def test_status_follows_the_turn(
    tmp_path: Path, client: str, start: str, tool: str, end: str
) -> None:
    repo, data = tmp_path / "repo", tmp_path / "data"
    (repo / ".git").mkdir(parents=True)
    data.mkdir()
    scripts = PLUGINS_DIR / client / "scripts"
    env = {
        "CLAUDE_PLUGIN_DATA": str(data),
        "PLUGIN_DATA": str(data),
        "XDG_STATE_HOME": str(data),
        "HOME": str(tmp_path),
    }
    bus = AgentBus(str(repo / ".agent-bus"))

    def fire(event: str, **extra: object) -> dict:
        payload = {
            **{"session_id": "s1", "conversation_id": "s1", "conversationId": "s1"},
            **{"hook_event_name": event, "hookEventName": event, "cwd": str(repo)},
            **{"workspace_roots": [str(repo)], "workspacePaths": [str(repo)]},
            **extra,
        }
        out = _run_hook(scripts / "hook.py", payload, cwd=repo, env_extra=env)
        return json.loads(out.stdout or "{}")

    def status() -> str:
        return bus.list_sessions()[0]["status"]

    bus.register(name="me", provider=client)
    command = {"command": f"agent-bus register --name me --provider {client}"}
    call = {"name": "run_command", "args": {"CommandLine": command["command"]}}
    fire(tool, tool_name="Bash", tool_input=command, toolCall=call)
    assert status() == "active"
    # Ending a turn must never tell the app to keep going.
    assert not {"decision", "followup_message"} & set(fire(end))
    assert status() == "idle"
    fire(start)
    assert status() == "active"

    # "blocked" gives way while a turn runs, and only the agent takes it back.
    bus.update_status(session_ref="me", status="blocked")
    fire(end)
    fire(start)
    assert status() == "active"
    fire(end)
    assert status() == "blocked"
    fire(start)
    bus.update_status(session_ref="me", status="active")
    fire(end)
    assert status() == "idle"
    # A session that left does not come back by itself.
    bus.leave(session_ref="me")
    fire(end)
    assert bus.list_sessions(include_all=True)[0]["status"] == "done"


@pytest.mark.parametrize(
    ("client", "event"),
    [
        ("claude-code", "UserPromptSubmit"),
        ("claude-code", "PostToolUse"),
        ("codex", "UserPromptSubmit"),
        ("cursor", "postToolUse"),
        ("antigravity", "PreInvocation"),
    ],
)
def test_agent_is_asked_once_whether_an_old_summary_still_holds(
    tmp_path: Path, client: str, event: str
) -> None:
    import sqlite3

    (tmp_path / ".git").mkdir()
    bus = AgentBus(str(tmp_path / ".agent-bus"))
    bus.register(name="me", provider=client, summary="Parser")
    data = str(tmp_path)
    env = {"CLAUDE_PLUGIN_DATA": data, "PLUGIN_DATA": data, "HOME": data}
    env |= {"CURSOR_PLUGIN_DATA": data, "XDG_STATE_HOME": data, "AGENT_BUS_AS": "me"}

    def fire() -> str:
        payload = {
            **{"session_id": "s1", "conversation_id": "s1", "conversationId": "s1"},
            **{"hook_event_name": event, "hookEventName": event, "cwd": data},
            **{"workspace_roots": [data], "workspacePaths": [data]},
            **{"tool_name": "Bash", "tool_input": {"command": "true"}},
        }
        hook = PLUGINS_DIR / client / "scripts" / "hook.py"
        return _run_hook(hook, payload, cwd=tmp_path, env_extra=env).stdout

    assert "summary" not in fire()
    with sqlite3.connect(bus.db_path) as conn:
        conn.execute("UPDATE sessions SET summary_at = ?", (_iso(-40 * 60),))
    for path in tmp_path.rglob("*agent_bus_state_*.json"):
        state = json.loads(path.read_text(encoding="utf-8"))
        state["remind_check"] = 0
        path.write_text(json.dumps(state), encoding="utf-8")
    asked = fire()
    assert "40m old" in asked and "Parser" in asked
    assert "summary" not in fire()


@pytest.mark.parametrize(
    ("client", "failure", "start"),
    [
        (
            "claude-code",
            {
                "hook_event_name": "StopFailure",
                "error": "rate_limit",
                "last_assistant_message": "You've hit your limit · resets 3pm",
            },
            "UserPromptSubmit",
        ),
        (
            "codex",
            {
                "hook_event_name": "PostModelRequest",
                "status": "failed",
                "error": "You've hit your usage limit · resets 3pm",
            },
            "UserPromptSubmit",
        ),
        (
            "antigravity",
            {
                "hookEventName": "Stop",
                "terminationReason": "ERROR",
                "error": "Quota exceeded, resets 3pm",
            },
            "PreInvocation",
        ),
    ],
)
def test_usage_limit_shows_until_the_next_turn(
    tmp_path: Path, client: str, failure: dict, start: str
) -> None:
    (tmp_path / ".git").mkdir()
    bus = AgentBus(str(tmp_path / ".agent-bus"))
    bus.register(name="peer", provider="codex")
    bus.register(name="me", provider=client, summary="Parser")
    data = str(tmp_path)
    env = {"CLAUDE_PLUGIN_DATA": data, "PLUGIN_DATA": data, "HOME": data}
    env["AGENT_BUS_AS"] = "me"

    def fire(event: dict) -> dict:
        ids = {"session_id": "s1", "conversationId": "s1"}
        hook = PLUGINS_DIR / client / "scripts" / "hook.py"
        payload = {**ids, "cwd": data, "workspacePaths": [data], **event}
        _run_hook(hook, payload, cwd=tmp_path, env_extra=env)
        return next(s for s in bus.list_sessions() if s["name"] == "me")

    fire({"hook_event_name": start, "hookEventName": start})
    fire(failure)
    # Closing the turn afterwards does not hide why it ended.
    me = fire({"hook_event_name": "Stop", "hookEventName": "Stop"})
    assert me["status"] == "limited"
    assert me["summary"].endswith("resets 3pm | Parser")
    sent = bus.send(from_ref="peer", to_ref="me", body="hi")
    assert "resets 3pm" in sent["target_warning"]
    me = fire({"hook_event_name": start, "hookEventName": start})
    assert (me["status"], me["summary"]) == ("active", "Parser")


@pytest.mark.parametrize(
    ("client", "end"), [("claude-code", "SubagentStop"), ("codex", "Stop")]
)
def test_a_registered_subagent_is_a_peer_of_its_own(
    tmp_path: Path, client: str, end: str
) -> None:
    (tmp_path / ".git").mkdir()
    bus = AgentBus(str(tmp_path / ".agent-bus"))
    data = str(tmp_path)
    env = {"CLAUDE_PLUGIN_DATA": data, "PLUGIN_DATA": data, "HOME": data}
    hook = PLUGINS_DIR / client / "scripts" / "hook.py"

    def fire(event: str, agent: str | None = None, command: str = "") -> str:
        payload = {
            **{"session_id": "s1", "cwd": data, "hook_event_name": event},
            **({"agent_id": agent} if agent else {}),
            **{"tool_name": "Bash", "tool_input": {"command": command}},
        }
        return _run_hook(hook, payload, cwd=tmp_path, env_extra=env).stdout

    def status() -> dict[str, str]:
        return {s["name"]: s["status"] for s in bus.list_sessions()}

    for name, agent in (("me", None), ("helper", "a1")):
        bus.register(name=name, provider=client)
        fire("PostToolUse", agent, f"agent-bus register --name {name}")
    bus.register(name="peer", provider="cursor")
    fire(end, "a1")
    assert status() == {"me": "active", "helper": "idle", "peer": "active"}
    fire("PostToolUse", "a1", "ls")
    assert status()["helper"] == "active"

    # One that never registered only borrows the handle, also when it writes as "me".
    fire("PostToolUse", "a2", "agent-bus sync --as me")
    fire(end, "a2")
    assert status()["me"] == "active"

    fire("Stop")
    assert status() == {"me": "idle", "helper": "active", "peer": "active"}
    for name in ("me", "helper"):
        bus.send(from_ref="peer", to_ref=name, body=f"for {name}")
    heard = [fire("PostToolUse", agent, "ls") for agent in ("a2", "a1")]
    heard.append(fire("UserPromptSubmit"))
    assert heard[0] == "" and "for me" not in heard[1] and "for me" in heard[2]
    if client == "claude-code":
        assert "for helper" in heard[1]


def test_claude_stays_active_while_its_subagents_run(tmp_path: Path) -> None:
    (tmp_path / ".git").mkdir()
    bus = AgentBus(str(tmp_path / ".agent-bus"))
    bus.register(name="me", provider="claude-code")
    env = {"CLAUDE_PLUGIN_DATA": str(tmp_path), "AGENT_BUS_AS": "me"}
    hook = PLUGINS_DIR / "claude-code" / "scripts" / "hook.py"
    for task, expected in (("subagent", "active"), ("shell", "idle")):
        payload = {
            **{"session_id": "s1", "cwd": str(tmp_path), "hook_event_name": "Stop"},
            "background_tasks": [{"id": "1", "type": task, "status": "running"}],
        }
        _run_hook(hook, payload, cwd=tmp_path, env_extra=env)
        assert bus.list_sessions()[0]["status"] == expected


@pytest.mark.parametrize(
    ("client", "pre", "post", "end", "long_tool", "read_tool"),
    [
        ("claude-code", "PreToolUse", "PostToolUse", "Stop", "Bash", "Read"),
        ("codex", "PreToolUse", "PostToolUse", "Stop", "exec_command", "read_file"),
        ("cursor", "preToolUse", "postToolUse", "stop", "Bash", "Read"),
        (
            "antigravity",
            "PreToolUse",
            "PostToolUse",
            "Stop",
            "run_command",
            "run_command",
        ),
    ],
)
def test_non_shell_and_pre_tool_hooks_track_turns_and_host_pid(
    tmp_path: Path,
    client: str,
    pre: str,
    post: str,
    end: str,
    long_tool: str,
    read_tool: str,
) -> None:
    repo, data = tmp_path / "repo", tmp_path / "data"
    (repo / ".git").mkdir(parents=True)
    data.mkdir()
    hook = PLUGINS_DIR / client / "scripts" / "hook.py"
    env = {
        "CLAUDE_PLUGIN_DATA": str(data),
        "PLUGIN_DATA": str(data),
        "CURSOR_PLUGIN_DATA": str(data),
        "XDG_STATE_HOME": str(data),
        "HOME": str(tmp_path),
    }
    bus = AgentBus(str(repo / ".agent-bus"))
    bus.register(name="peer", provider="codex")
    bus.claim(session_ref="peer", resource="src/locked.py")
    bus.register(name="me", provider=client)

    def fire(event: str, **extra: object) -> dict:
        payload = {
            **{"session_id": "s1", "conversation_id": "s1", "conversationId": "s1"},
            **{"hook_event_name": event, "hookEventName": event, "cwd": str(repo)},
            **{"workspace_roots": [str(repo)], "workspacePaths": [str(repo)]},
            **extra,
        }
        out = _run_hook(hook, payload, cwd=repo, env_extra=env)
        return json.loads(out.stdout or "{}")

    def me_row() -> dict:
        return next(s for s in bus.list_sessions() if s["name"] == "me")

    reg_cmd = f"agent-bus register --name me --provider {client}"
    fire(
        post,
        tool_name="Bash" if client != "antigravity" else "run_command",
        tool_input={"command": reg_cmd},
        toolCall={"name": "run_command", "args": {"CommandLine": reg_cmd}},
    )
    # 1st hook records ppid without publishing host_pid; 2nd hook verifies & publishes it.
    assert me_row()["turn_managed"] == 1
    assert me_row()["host_pid"] == ""

    fire(end)
    assert me_row()["status"] == "idle"
    if sys.platform != "win32":
        # The live map compares this with its own copy of the host identity.
        assert me_row()["host_pid"] == "|".join(
            [*live._local_host_identity(), str(os.getpid())]
        )

    # PreToolUse on a long tool flips idle -> active immediately without triggering claim checks.
    pre_out = fire(
        pre,
        tool_name=long_tool,
        tool_input={"command": "pytest", "file_path": str(repo / "src/locked.py")},
        toolCall={
            "name": long_tool,
            "args": {
                "CommandLine": "pytest",
                "Path": str(repo / "src/locked.py"),
            },
        },
    )
    assert me_row()["status"] == "active"
    assert "permissionDecision" not in pre_out.get("hookSpecificOutput", {})
    assert pre_out.get("decision") in (None, "allow")

    # Non-shell PostToolUse wakes an idle session (e.g. post-wait wakeup) without Bash.
    fire(end)
    assert me_row()["status"] == "idle"
    bus.send(from_ref="peer", to_ref="me", body="ping during read")
    read_out = fire(
        post,
        tool_name=read_tool,
        tool_input={"file_path": str(repo / "README.md")},
        toolCall={"name": read_tool, "args": {"CommandLine": "true"}},
    )
    assert me_row()["status"] == "active"
    # Non-shell PostToolUse does not inject/consume unread messages (avoids parallel Read races).
    if client != "antigravity":
        assert read_out == {}
        assert len(bus.inbox(session_ref="me", unread_only=True)) == 1

    # A new session that finds the name through sync drops the process of the old one.
    bus.set_turn(session_ref="me", status="active", host_pid="old-host|old-boot|1")
    sync_cmd = "agent-bus sync --as me"
    fire(
        post,
        **{key: "s2" for key in ("session_id", "conversation_id", "conversationId")},
        tool_name="Bash" if client != "antigravity" else "run_command",
        tool_input={"command": sync_cmd},
        toolCall={"name": "run_command", "args": {"CommandLine": sync_cmd}},
    )
    assert me_row()["host_pid"] == (
        "old-host|old-boot|1" if sys.platform == "win32" else ""
    )


def test_claude_failure_subagent_heartbeat_and_manual_status_cache(
    tmp_path: Path,
) -> None:
    import sqlite3

    repo, data = tmp_path / "repo", tmp_path / "data"
    (repo / ".git").mkdir(parents=True)
    data.mkdir()
    hook = PLUGINS_DIR / "claude-code" / "scripts" / "hook.py"
    env = {"CLAUDE_PLUGIN_DATA": str(data), "HOME": str(tmp_path)}
    bus = AgentBus(str(repo / ".agent-bus"))
    bus.register(name="me", provider="claude-code")

    def fire(event: str, **extra: object) -> str:
        payload = {
            "session_id": "s1",
            "cwd": str(repo),
            "hook_event_name": event,
            **extra,
        }
        return _run_hook(hook, payload, cwd=repo, env_extra=env).stdout

    def me_row() -> dict:
        return bus.list_sessions()[0]

    fire(
        "PostToolUse",
        tool_name="Bash",
        tool_input={"command": "agent-bus register --name me --provider claude-code"},
    )
    # PostToolUseFailure wakes an idle session (e.g. failing Bash test run).
    fire("Stop")
    assert me_row()["status"] == "idle"
    fire("PostToolUseFailure", tool_name="Bash", tool_input={"command": "pytest"})
    assert me_row()["status"] == "active"

    # Borrowed subagent refreshes parent heartbeat when parent is stale (>30s), never when idle.
    state_files = list(data.glob(".agent_bus_state_*.json"))
    assert len(state_files) == 1
    st = json.loads(state_files[0].read_text(encoding="utf-8"))
    st["turn"][3] -= 120  # backdate parent turn timestamp past 30s throttle
    state_files[0].write_text(json.dumps(st), encoding="utf-8")
    with sqlite3.connect(bus.db_path) as conn:
        conn.execute(
            "UPDATE sessions SET heartbeat_at = '2026-12-20T00:00:00.000000Z' WHERE name = 'me'"
        )
    fire(
        "PostToolUse",
        agent_id="sub-1",
        tool_name="Read",
        tool_input={"file_path": "a.py"},
    )
    assert me_row()["heartbeat_at"] > "2026-12-20T00:00:00.000000Z"
    assert me_row()["status"] == "active"

    # SubagentStart refreshes active parent too; Stop with busy subagent keeps active and refreshes.
    st = json.loads(state_files[0].read_text(encoding="utf-8"))
    st["turn"][3] -= 120
    state_files[0].write_text(json.dumps(st), encoding="utf-8")
    with sqlite3.connect(bus.db_path) as conn:
        conn.execute(
            "UPDATE sessions SET heartbeat_at = '2026-12-20T00:00:00.000000Z' WHERE name = 'me'"
        )
    fire(
        "Stop",
        background_tasks=[{"id": "1", "type": "subagent", "status": "running"}],
    )
    assert me_row()["status"] == "active"
    assert me_row()["heartbeat_at"] > "2026-12-20T00:00:00.000000Z"

    # Manual `agent-bus status --state active` after an idle turn clears stale turn cache so Stop works.
    fire("Stop")
    assert me_row()["status"] == "idle"
    bus.update_status(session_ref="me", status="active")
    fire(
        "PostToolUse",
        tool_name="Bash",
        tool_input={"command": "agent-bus status --as me --state active"},
    )
    assert me_row()["status"] == "active"
    fire("Stop")
    assert me_row()["status"] == "idle"


def test_install_plugin_all_auto_detect_codex_merge_and_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "home"
    home.mkdir()

    # Pre-seed an existing Codex marketplace with another plugin to verify merge preservation.
    codex_plugins_dir = home / ".agents" / "plugins"
    codex_plugins_dir.mkdir(parents=True)
    existing_mkt = {
        "name": "my-team",
        "interface": {"displayName": "My Team"},
        "plugins": [
            {"name": "other-tool", "source": {"source": "local", "path": "./other"}}
        ],
    }
    (codex_plugins_dir / "marketplace.json").write_text(
        json.dumps(existing_mkt, indent=2), encoding="utf-8"
    )

    res = install_plugin(install_all=True, home_dir=str(home))
    assert res["version"] == __version__
    by_client = {item["client"]: item for item in res["installed"]}
    assert set(by_client) == {
        "antigravity",
        "claude-code",
        "codex",
        "cursor",
    }

    for client, item in by_client.items():
        dest = Path(item["path"])
        assert dest.is_dir()
        cli_bin = dest / "scripts" / "agent-bus"
        core_mod = dest / "scripts" / "_hook_core.py"
        hook_bin = dest / "scripts" / "hook.py"
        assert cli_bin.is_file() and os.access(cli_bin, os.X_OK)
        assert core_mod.is_file()
        assert hook_bin.is_file() and os.access(hook_bin, os.X_OK)
        if client in ("antigravity", "codex"):
            assert (dest / "assets" / "logo.png").is_file()
        if _HAS_REPO_MARKETPLACES:
            assert (
                cli_bin.read_bytes()
                == (PLUGINS_DIR / client / "scripts" / "agent-bus").read_bytes()
            )
            assert (
                core_mod.read_bytes()
                == (PLUGINS_DIR / client / "scripts" / "_hook_core.py").read_bytes()
            )

    # Verify Codex marketplace merge preserved existing plugin and registered agent-bus idempotently.
    mkt_data = json.loads(
        (codex_plugins_dir / "marketplace.json").read_text(encoding="utf-8")
    )
    assert mkt_data["name"] == "my-team"
    names = [p["name"] for p in mkt_data["plugins"]]
    assert names == ["other-tool", "agent-bus"]
    install_plugin(clients=["codex"], home_dir=str(home))
    mkt_data2 = json.loads(
        (codex_plugins_dir / "marketplace.json").read_text(encoding="utf-8")
    )
    assert [p["name"] for p in mkt_data2["plugins"]] == ["other-tool", "agent-bus"]

    # Verify an installed hook actually runs cleanly out of the box.
    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    agy_hook = Path(by_client["antigravity"]["path"]) / "scripts" / "hook.py"
    out = _run_hook(
        agy_hook,
        {
            "conversationId": "c1",
            "workspacePaths": [str(repo)],
            "cwd": str(repo),
            "hookEventName": "SessionStart",
        },
        cwd=agy_hook.parent.parent,
    )
    assert json.loads(out.stdout) == {}

    # Auto-detection picks up only existing client dirs.
    home2 = tmp_path / "home2"
    (home2 / ".cursor").mkdir(parents=True)
    (home2 / ".gemini" / "antigravity").mkdir(parents=True)
    monkeypatch.setattr("shutil.which", lambda _cmd: None)
    detected = install_plugin(home_dir=str(home2))
    assert [i["client"] for i in detected["installed"]] == ["antigravity", "cursor"]

    # No clients detected -> friendly ValueError.
    empty_home = tmp_path / "empty-home"
    empty_home.mkdir()
    with pytest.raises(
        ValueError, match="no supported coding-agent directories detected"
    ):
        install_plugin(home_dir=str(empty_home))

    # --target-dir works for a single client and rejects multiple clients.
    custom = tmp_path / "custom-antigravity"
    single = install_plugin(
        clients=["antigravity"], target_dir=str(custom), home_dir=str(empty_home)
    )
    assert single["installed"][0]["path"] == str(custom.resolve())
    assert (custom / "plugin.json").is_file()
    with pytest.raises(ValueError, match="single client"):
        install_plugin(
            install_all=True, target_dir=str(custom), home_dir=str(empty_home)
        )

    # CLI invocation end-to-end with --json.
    home3 = tmp_path / "home3"
    home3.mkdir()
    monkeypatch.setenv("HOME", str(home3))
    rc = cli_main(["install-plugin", "--cursor", "--codex", "--json"])
    assert rc == 0
    cli_out = json.loads(capsys.readouterr().out)
    assert [i["client"] for i in cli_out["installed"]] == ["codex", "cursor"]
