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


def _record_turn(
    payload: dict, st_path: str | None, status: str, reason: str = ""
) -> None:
    try:
        core.record_turn(
            status,
            reason=reason,
            cwd=payload.get("cwd") or os.getcwd(),
            st_path=st_path,
            cli_path=os.path.join(
                os.path.dirname(os.path.abspath(__file__)), "agent-bus"
            ),
        )
    except Exception:
        pass  # the status is a courtesy; unread messages still have to arrive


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

        if event in ("Stop", "SubagentStop", "StopFailure", "Interrupt", "SessionEnd"):
            tasks = payload.get("background_tasks") if event == "Stop" else None
            busy = any(t.get("type") in _BUSY_TASKS for t in tasks or ())
            if not busy and not borrowed:
                _record_turn(payload, st_path, "idle")
            return 0

        if event == "UserPromptSubmit":
            _record_turn(payload, st_path, "active")
            text = core.check_unread_text(
                cwd=cwd,
                workspace_paths=None,
                st_path=st_path,
                cli_path=cli_path,
            )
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
            targets = core.extract_target_paths(
                payload.get("tool_input"),
                tool_name=str(payload.get("tool_name") or ""),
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

        if event == "PostToolUse":
            if not _tool_failed(payload):
                cmd = core.extract_command_string(payload.get("tool_input"))
                core.record_post_tool_actions(
                    cmd,
                    cwd=cwd,
                    workspace_paths=None,
                    st_path=core.own_state_path(payload, **_STATE),
                    hints=not payload.get("agent_id"),
                )
                st_path, borrowed = core.acting_state_path(payload, **_STATE)
            if borrowed:
                return 0
            _record_turn(payload, st_path, "active")
            # The payload's transcript and effort are the session's, not a subagent's.
            if not payload.get("agent_id"):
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
            text = core.check_unread_text(
                cwd=cwd,
                workspace_paths=None,
                st_path=st_path,
                cli_path=cli_path,
            )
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
