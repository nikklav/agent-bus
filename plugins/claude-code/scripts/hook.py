#!/usr/bin/env python3
"""Claude Code lifecycle hook adapter for sqlite-agent-bus."""

from __future__ import annotations

import json
import os
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import _hook_core as core  # noqa: E402


def _emit(obj: dict) -> int:
    sys.stdout.write(json.dumps(obj, ensure_ascii=False))
    sys.stdout.flush()
    return 0


_STATE = {"namespace": "claude-code", "env_dirs": ("CLAUDE_PLUGIN_DATA",)}


def _tool_failed(payload: dict) -> bool:
    resp = payload.get("tool_response")
    if isinstance(resp, dict):
        if resp.get("is_error") or resp.get("interrupted"):
            return True
        code = resp.get("exit_code")
        if isinstance(code, int) and code != 0:
            return True
    return False


# Background work that keeps the session busy after its turn. A background shell
# does not count: it is usually `agent-bus wait`.
_BUSY_TASKS = {"subagent", "teammate", "workflow"}
_LIMIT_ERRORS = {"rate_limit", "billing_error"}
_SHELL_TOOLS = frozenset({"Bash"})
_EDIT_TOOLS = frozenset({"Edit", "Write", "MultiEdit", "NotebookEdit"})


def _record_turn(
    payload: dict,
    st_path: str | None,
    status: str,
    reason: str = "",
    *,
    remind: bool = False,
) -> str:
    try:
        return core.record_turn(
            status,
            reason=reason,
            remind=remind,
            cwd=payload.get("cwd") or os.getcwd(),
            st_path=st_path,
            cli_path=os.path.join(
                os.path.dirname(os.path.abspath(__file__)), "agent-bus"
            ),
        )
    except Exception:
        return ""  # the status is a courtesy; unread messages still have to arrive


def _touch_active(payload: dict, st_path: str | None, own_st_path: str | None) -> None:
    try:
        core.touch_active(
            cwd=payload.get("cwd") or os.getcwd(),
            st_path=st_path,
            own_st_path=own_st_path,
            cli_path=os.path.join(
                os.path.dirname(os.path.abspath(__file__)), "agent-bus"
            ),
        )
    except Exception:
        pass


def _record_model(payload: dict, cwd: str, st_path: str | None, cli_path: str) -> None:
    if payload.get("agent_id"):
        return
    core.record_model(
        payload.get("model"),
        effort=payload.get("effort") or payload.get("reasoning_effort"),
        fallback_effort=(
            os.environ.get("CLAUDE_CODE_EFFORT_LEVEL")
            or os.environ.get("CLAUDE_EFFORT")
        ),
        transcript_path=payload.get("transcript_path"),
        cwd=cwd,
        st_path=st_path,
        cli_path=cli_path,
    )


def main() -> int:
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            return 0
        event = str(payload.get("hook_event_name") or "")
        cwd = payload.get("cwd") or os.getcwd()
        cli_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "agent-bus")
        st_path, borrowed = core.acting_state_path(payload, **_STATE)

        if event == "SessionStart":
            text = core.session_start_summary(
                cwd=cwd,
                workspace_paths=None,
                provider="claude-code",
                cli_path=cli_path,
            )
            if text:
                return _emit(
                    {
                        "hookSpecificOutput": {
                            "hookEventName": "SessionStart",
                            "additionalContext": text,
                        }
                    }
                )
            return 0

        if event == "StopFailure" and payload.get("error") in _LIMIT_ERRORS:
            text = payload.get("last_assistant_message") or payload.get("error_details")
            _record_turn(
                payload, st_path, "limited", core.limit_reason(text, known=True)
            )
            return 0

        if event == "SubagentStart":
            if borrowed:
                _touch_active(payload, st_path, core.own_state_path(payload, **_STATE))
            else:
                _record_turn(payload, st_path, "active")
            return 0

        if event == "SubagentStop":
            if borrowed:
                _touch_active(payload, st_path, core.own_state_path(payload, **_STATE))
            else:
                _record_turn(payload, st_path, "idle")
            return 0

        if event in ("Stop", "StopFailure", "Interrupt", "SessionEnd"):
            tasks = payload.get("background_tasks") if event == "Stop" else None
            busy = any(t.get("type") in _BUSY_TASKS for t in tasks or ())
            if not borrowed:
                _record_turn(payload, st_path, "active" if busy else "idle")
            return 0

        if event == "UserPromptSubmit":
            reminder = ""
            if not borrowed:
                reminder = _record_turn(payload, st_path, "active", remind=True)
                _record_model(payload, cwd, st_path, cli_path)
            text = core.check_unread_text(
                cwd=cwd,
                workspace_paths=None,
                st_path=st_path,
                cli_path=cli_path,
            )
            text = "\n".join(filter(None, (text, reminder)))
            if text:
                return _emit(
                    {
                        "hookSpecificOutput": {
                            "hookEventName": "UserPromptSubmit",
                            "additionalContext": text,
                        }
                    }
                )
            return 0

        if event == "PreToolUse":
            if borrowed:
                _touch_active(payload, st_path, core.own_state_path(payload, **_STATE))
            else:
                _record_turn(payload, st_path, "active")
            tool_name = str(payload.get("tool_name") or "")
            if not tool_name or tool_name in _EDIT_TOOLS:
                targets = core.extract_target_paths(
                    payload.get("tool_input"),
                    tool_name=tool_name,
                )
                conflicts = core.check_claim_conflicts(
                    targets,
                    cwd=cwd,
                    workspace_paths=None,
                    st_path=st_path,
                    cli_path=cli_path,
                )
                if conflicts:
                    reason = core.format_claim_conflict_reason(
                        conflicts,
                        action_hint="Coordinate via agent-bus or approve to edit anyway.",
                    )
                    return _emit(
                        {
                            "hookSpecificOutput": {
                                "hookEventName": "PreToolUse",
                                "permissionDecision": "ask",
                                "permissionDecisionReason": reason,
                            }
                        }
                    )
            return 0

        if event == "PostToolUseFailure":
            if borrowed:
                _touch_active(payload, st_path, core.own_state_path(payload, **_STATE))
            else:
                _record_turn(payload, st_path, "active")
            return 0

        if event == "PostToolUse":
            tool_name = str(payload.get("tool_name") or "")
            is_shell = not tool_name or tool_name in _SHELL_TOOLS
            own_st_path = core.own_state_path(payload, **_STATE)
            if is_shell and not _tool_failed(payload):
                cmd = core.extract_command_string(payload.get("tool_input"))
                core.record_post_tool_actions(
                    cmd,
                    cwd=cwd,
                    workspace_paths=None,
                    st_path=own_st_path,
                    hints=not payload.get("agent_id"),
                )
                st_path, borrowed = core.acting_state_path(payload, **_STATE)
            if borrowed:
                _touch_active(payload, st_path, own_st_path)
                return 0
            reminder = _record_turn(payload, st_path, "active", remind=is_shell)
            if is_shell:
                _record_model(payload, cwd, st_path, cli_path)
                text = core.check_unread_text(
                    cwd=cwd,
                    workspace_paths=None,
                    st_path=st_path,
                    cli_path=cli_path,
                )
                text = "\n".join(filter(None, (text, reminder)))
                if text:
                    return _emit(
                        {
                            "hookSpecificOutput": {
                                "hookEventName": "PostToolUse",
                                "additionalContext": text,
                            }
                        }
                    )
            return 0

        return 0
    except Exception:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
