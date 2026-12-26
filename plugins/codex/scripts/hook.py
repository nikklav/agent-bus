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


def _state_path(payload: dict) -> str | None:
    return core.state_path_for(
        payload.get("session_id"),
        namespace="codex",
        env_dirs=("PLUGIN_DATA", "CODEX_PLUGIN_DATA"),
    )


def _tool_failed(payload: dict) -> bool:
    resp = payload.get("tool_response")
    if isinstance(resp, dict):
        if resp.get("is_error") or resp.get("interrupted"):
            return True
        code = resp.get("exit_code")
        if isinstance(code, int) and code != 0:
            return True
    return False


def _record_turn(payload: dict, status: str, reason: str = "") -> None:
    try:
        core.record_turn(
            status,
            reason=reason,
            cwd=payload.get("cwd") or os.getcwd(),
            st_path=_state_path(payload),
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
            failed = payload.get("status") == "failed" and not payload.get("agent_id")
            reason = core.limit_reason(payload.get("error")) if failed else ""
            if reason:
                _record_turn(payload, "limited", reason)
            return 0

        if event in ("Stop", "Interrupt", "SessionEnd"):
            if not payload.get("agent_id"):
                _record_turn(payload, "idle")
            return 0

        if event == "UserPromptSubmit":
            if not payload.get("agent_id"):
                _record_turn(payload, "active")
            text = core.check_unread_text(
                cwd=cwd,
                workspace_paths=None,
                st_path=_state_path(payload),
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
                st_path=_state_path(payload),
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
            if not _tool_failed(payload):
                cmd = core.extract_command_string(payload.get("tool_input"))
                core.record_post_tool_actions(
                    cmd,
                    cwd=cwd,
                    workspace_paths=None,
                    st_path=_state_path(payload),
                )
            if not payload.get("agent_id"):
                _record_turn(payload, "active")
                core.record_model(
                    payload.get("model"),
                    effort=payload.get("effort") or payload.get("reasoning_effort"),
                    transcript_path=payload.get("transcript_path"),
                    cwd=cwd,
                    st_path=_state_path(payload),
                    cli_path=cli_path,
                )
            return 0

        return 0
    except Exception:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
