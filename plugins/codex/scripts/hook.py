#!/usr/bin/env python3
"""OpenAI Codex lifecycle hook adapter for sqlite-agent-bus."""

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


_STATE = {"namespace": "codex", "env_dirs": ("PLUGIN_DATA", "CODEX_PLUGIN_DATA")}
_SHELL_TOOLS = frozenset({"Bash", "shell", "exec_command", "shell_command"})
_EDIT_TOOLS = frozenset({"Write", "Edit", "apply_patch"})


def _tool_failed(payload: dict) -> bool:
    resp = payload.get("tool_response")
    if isinstance(resp, dict):
        if resp.get("is_error") or resp.get("interrupted"):
            return True
        code = resp.get("exit_code")
        if isinstance(code, int) and code != 0:
            return True
    return False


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
                provider="codex",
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

        if event == "PostModelRequest":
            failed = payload.get("status") == "failed" and not borrowed
            reason = core.limit_reason(payload.get("error")) if failed else ""
            if reason:
                _record_turn(payload, st_path, "limited", reason)
            return 0

        if event in ("Stop", "Interrupt", "SessionEnd"):
            if not borrowed:
                _record_turn(payload, st_path, "idle")
            return 0

        if event == "UserPromptSubmit":
            reminder = ""
            if not borrowed:
                reminder = _record_turn(payload, st_path, "active", remind=True)
                if not payload.get("agent_id"):
                    core.record_model(
                        payload.get("model"),
                        effort=payload.get("effort") or payload.get("reasoning_effort"),
                        transcript_path=payload.get("transcript_path"),
                        cwd=cwd,
                        st_path=st_path,
                        cli_path=cli_path,
                    )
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
                        action_hint=(
                            "Coordinate via agent-bus (or wait for release / take over "
                            "with `agent-bus claim --force`) before editing."
                        ),
                    )
                    return _emit(
                        {
                            "hookSpecificOutput": {
                                "hookEventName": "PreToolUse",
                                "permissionDecision": "deny",
                                "permissionDecisionReason": reason,
                            }
                        }
                    )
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
            _record_turn(payload, st_path, "active")
            # The payload's transcript is the session's, not a subagent's.
            if is_shell and not payload.get("agent_id"):
                core.record_model(
                    payload.get("model"),
                    effort=payload.get("effort") or payload.get("reasoning_effort"),
                    transcript_path=payload.get("transcript_path"),
                    cwd=cwd,
                    st_path=st_path,
                    cli_path=cli_path,
                )
            return 0

        return 0
    except Exception:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
