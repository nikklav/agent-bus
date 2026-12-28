#!/usr/bin/env python3
"""Antigravity lifecycle hook adapter for sqlite-agent-bus."""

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
    art_dir = payload.get("artifactDirectoryPath")
    primary = (
        os.path.join(art_dir.strip(), "scratch")
        if isinstance(art_dir, str) and art_dir.strip()
        else None
    )
    return core.state_path_for(
        payload.get("conversationId"),
        namespace="antigravity",
        primary_dir=primary,
        env_dirs=("PLUGIN_DATA",),
    )


def _transcript_path(payload: dict) -> str | None:
    tp = payload.get("transcriptPath")
    if isinstance(tp, str) and tp.strip():
        return tp.strip()
    art_dir = payload.get("artifactDirectoryPath")
    if isinstance(art_dir, str) and art_dir.strip():
        return os.path.join(
            art_dir.strip(), ".system_generated", "logs", "transcript.jsonl"
        )
    return None


def _record_turn(
    payload: dict, status: str, reason: str = "", *, remind: bool = False
) -> str:
    try:
        return core.record_turn(
            status,
            reason=reason,
            remind=remind,
            cwd=payload.get("cwd"),
            workspace_paths=payload.get("workspacePaths"),
            st_path=_state_path(payload),
            cli_path=os.path.join(
                os.path.dirname(os.path.abspath(__file__)), "agent-bus"
            ),
        )
    except Exception:
        return ""  # the status is a courtesy; unread messages still have to arrive


def main() -> int:
    event = ""
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            payload = {}
        event = str(payload.get("hookEventName") or "")
        cwd = payload.get("cwd")
        workspaces = payload.get("workspacePaths")
        cli_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "agent-bus")

        if event == "SessionStart":
            text = core.session_start_summary(
                cwd=cwd,
                workspace_paths=workspaces,
                provider="antigravity",
                cli_path=cli_path,
            )
            if text:
                return _emit(
                    {"injectSteps": [{"systemMessage": {"systemMessage": text}}]}
                )
            return _emit({})

        if event == "PreInvocation":
            st_path = _state_path(payload)
            reminder = _record_turn(payload, "active", remind=True)
            core.record_model(
                payload.get("model"),
                effort=payload.get("effort") or payload.get("reasoning_effort"),
                transcript_path=_transcript_path(payload),
                cwd=cwd,
                workspace_paths=workspaces,
                st_path=st_path,
                cli_path=cli_path,
            )
            text = core.check_unread_text(
                cwd=cwd,
                workspace_paths=workspaces,
                st_path=st_path,
                cli_path=cli_path,
            )
            text = "\n".join(filter(None, (text, reminder)))
            if text:
                return _emit(
                    {"injectSteps": [{"systemMessage": {"systemMessage": text}}]}
                )
            return _emit({})

        if event == "Stop":
            reason = core.limit_reason(payload.get("error"))
            _record_turn(payload, "limited" if reason else "idle", reason)
            return _emit({})

        if event == "PreToolUse":
            _record_turn(payload, "active")
            tc = payload.get("toolCall")
            args = tc.get("args") if isinstance(tc, dict) else None
            tname = str(tc.get("name") or "") if isinstance(tc, dict) else ""
            if tname not in ("run_command", "invoke_subagent", "run_workflow"):
                targets = core.extract_target_paths(args, tool_name=tname)
                conflicts = core.check_claim_conflicts(
                    targets,
                    cwd=cwd,
                    workspace_paths=workspaces,
                    st_path=_state_path(payload),
                    cli_path=cli_path,
                )
                if conflicts:
                    reason = core.format_claim_conflict_reason(
                        conflicts,
                        action_hint="Coordinate via agent-bus or confirm to edit anyway.",
                    )
                    return _emit({"decision": "ask", "reason": reason})
            return _emit({"decision": "allow"})

        if event == "PostToolUse":
            st_path = _state_path(payload)
            if not payload.get("error"):
                tc = payload.get("toolCall")
                args = tc.get("args") if isinstance(tc, dict) else None
                cmd = core.extract_command_string(args)
                core.record_post_tool_actions(
                    cmd,
                    cwd=cwd,
                    workspace_paths=workspaces,
                    st_path=st_path,
                )
            _record_turn(payload, "active")
            core.record_model(
                payload.get("model"),
                effort=payload.get("effort") or payload.get("reasoning_effort"),
                transcript_path=_transcript_path(payload),
                cwd=cwd,
                workspace_paths=workspaces,
                st_path=st_path,
                cli_path=cli_path,
            )
            return _emit({})

        return _emit({})
    except Exception:
        if event == "PreToolUse":
            return _emit({"decision": "allow"})
        return _emit({})


if __name__ == "__main__":
    raise SystemExit(main())
