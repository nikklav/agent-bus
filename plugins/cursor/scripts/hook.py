#!/usr/bin/env python3
"""Cursor lifecycle hook adapter for sqlite-agent-bus."""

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


_SHELL_TOOLS = frozenset({"Bash", "Shell", "Terminal", "run_terminal_cmd"})
_EDIT_TOOLS = frozenset(
    {"Write", "Edit", "MultiEdit", "StrReplace", "write_file", "edit_file"}
)


def _state_path(payload: dict) -> str | None:
    sid = payload.get("conversation_id") or payload.get("session_id")
    return core.state_path_for(
        sid,
        namespace="cursor",
        env_dirs=("CURSOR_PLUGIN_DATA", "PLUGIN_DATA"),
    )


def _record_turn(
    payload: dict, status: str, reason: str = "", *, remind: bool = False
) -> str:
    try:
        return core.record_turn(
            status,
            reason=reason,
            remind=remind,
            cwd=payload.get("cwd"),
            workspace_paths=payload.get("workspace_roots"),
            st_path=_state_path(payload),
            cli_path=os.path.join(
                os.path.dirname(os.path.abspath(__file__)), "agent-bus"
            ),
        )
    except Exception:
        return ""  # the status is a courtesy; unread messages still have to arrive


def main() -> int:
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            return 0
        event = str(payload.get("hook_event_name") or "")
        cwd = payload.get("cwd")
        roots = payload.get("workspace_roots")
        cli_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "agent-bus")

        if event == "sessionStart":
            text = core.session_start_summary(
                cwd=cwd,
                workspace_paths=roots,
                provider="cursor",
                cli_path=cli_path,
            )
            if text:
                return _emit({"additional_context": text})
            return _emit({})

        if event == "beforeSubmitPrompt":
            _record_turn(payload, "active")
            return _emit({"continue": True})

        if event in ("stop", "sessionEnd"):
            _record_turn(payload, "idle")
            return _emit({})

        if event == "preToolUse":
            _record_turn(payload, "active")
            tool_name = str(payload.get("tool_name") or "")
            if not tool_name or tool_name in _EDIT_TOOLS:
                targets = core.extract_target_paths(
                    payload.get("tool_input"),
                    tool_name=tool_name,
                )
                conflicts = core.check_claim_conflicts(
                    targets,
                    cwd=cwd,
                    workspace_paths=roots,
                    st_path=_state_path(payload),
                    cli_path=cli_path,
                )
                if conflicts:
                    reason = core.format_claim_conflict_reason(
                        conflicts,
                        action_hint="Coordinate via agent-bus or confirm to edit anyway.",
                    )
                    return _emit(
                        {
                            "permission": "ask",
                            "user_message": reason,
                            "agent_message": reason,
                        }
                    )
            return _emit({})

        if event == "postToolUse":
            st_path = _state_path(payload)
            tool_name = str(payload.get("tool_name") or "")
            is_shell = not tool_name or tool_name in _SHELL_TOOLS
            if is_shell and not payload.get("error"):
                cmd = core.extract_command_string(payload.get("tool_input"))
                core.record_post_tool_actions(
                    cmd,
                    cwd=cwd,
                    workspace_paths=roots,
                    st_path=st_path,
                )
            reminder = _record_turn(payload, "active", remind=is_shell)
            if is_shell:
                core.record_model(
                    payload.get("model"),
                    effort=payload.get("effort") or payload.get("reasoning_effort"),
                    transcript_path=payload.get("transcript_path"),
                    cwd=cwd,
                    workspace_paths=roots,
                    st_path=st_path,
                    cli_path=cli_path,
                )
                text = core.check_unread_text(
                    cwd=cwd,
                    workspace_paths=roots,
                    st_path=st_path,
                    cli_path=cli_path,
                )
                text = "\n".join(filter(None, (text, reminder)))
                if text:
                    return _emit({"additional_context": text})
            return _emit({})

        return _emit({})
    except Exception:
        return _emit({})


if __name__ == "__main__":
    raise SystemExit(main())
