"""Shared, zero-dependency core for sqlite-agent-bus editor/CLI lifecycle hooks.

Hardened for cross-platform git worktrees, macOS symlinks, read-only mounts,
TOCTOU-safe SQLite FileChangeCounter checks, secure per-user state storage,
and strict command-position shell parsing.
"""

from __future__ import annotations

import json
import os
import sys
import time

sys.dont_write_bytecode = True

_SQLITE_MAGIC = b"SQLite format 3\x00"
_NAME_CHARS = frozenset("abcdefghijklmnopqrstuvwxyz0123456789_-")
_HOOK_BUSY_TIMEOUT_MS = 1500
_MAX_BODY_CHARS = 2000
_MAX_TOTAL_CHARS = 8000
_CLI_MOD = None


def find_git_info(start_dir: str) -> tuple[str | None, str | None, str | None]:
    """Return ``(worktree_root, git_dir, common_git_dir)`` without spawning git."""
    cur = os.path.abspath(start_dir)
    while True:
        dot_git = os.path.join(cur, ".git")
        if os.path.isdir(dot_git):
            return cur, dot_git, dot_git
        if os.path.isfile(dot_git):
            try:
                with open(dot_git, encoding="utf-8") as fh:
                    first = fh.readline().strip()
            except OSError:
                return None, None, None
            if first.startswith("gitdir:"):
                raw = first[7:].strip()
                git_dir = (
                    os.path.normpath(os.path.join(cur, raw))
                    if not os.path.isabs(raw)
                    else os.path.normpath(raw)
                )
                common_dir = git_dir
                commondir_file = os.path.join(git_dir, "commondir")
                if os.path.isfile(commondir_file):
                    try:
                        with open(commondir_file, encoding="utf-8") as fh:
                            cd = fh.readline().strip()
                        if cd:
                            common_dir = (
                                os.path.normpath(os.path.join(git_dir, cd))
                                if not os.path.isabs(cd)
                                else os.path.normpath(cd)
                            )
                    except OSError:
                        pass
                return cur, git_dir, common_dir
        parent = os.path.dirname(cur)
        if parent == cur:
            return None, None, None
        cur = parent


def _canon_dir(path: str) -> str:
    """Resolve symlinks across all existing ancestor components for stable path comparison."""
    return os.path.realpath(path)


def _pick_base_dir(
    cwd: str | None,
    workspace_paths: list[str] | None,
    target_path: str | None = None,
) -> str | None:
    """Pick the active base directory, preferring the workspace containing target_path."""
    roots: list[str] = []
    if isinstance(workspace_paths, list):
        for item in workspace_paths:
            if isinstance(item, str) and item.strip():
                roots.append(os.path.abspath(os.path.expanduser(item.strip())))

    cwd_abs: str | None = None
    if isinstance(cwd, str) and cwd.strip():
        cwd_abs = os.path.abspath(os.path.expanduser(cwd.strip()))

    if target_path and roots:
        exp = os.path.expanduser(target_path)
        if os.path.isabs(exp):
            real_target = _canon_dir(exp)
            best_root: str | None = None
            best_len = -1
            for r in roots:
                if not os.path.isdir(r):
                    continue
                real_r = os.path.realpath(r)
                if real_target == real_r or real_target.startswith(real_r + os.sep):
                    if len(real_r) > best_len:
                        best_root = r
                        best_len = len(real_r)
            if best_root is not None:
                return best_root

    if cwd_abs and os.path.isdir(cwd_abs):
        return cwd_abs
    for r in roots:
        if os.path.isdir(r):
            return r
    return None


def resolve_paths(
    cwd: str | None,
    workspace_paths: list[str] | None = None,
    *,
    bus_dir_override: str | None = None,
    target_path: str | None = None,
) -> tuple[str | None, str | None, str | None]:
    """Return ``(effective_cwd, worktree_root, bus_dir)``."""
    base = _pick_base_dir(cwd, workspace_paths, target_path=target_path)
    if not base:
        if bus_dir_override:
            ov = os.path.expanduser(bus_dir_override)
            if os.path.isabs(ov):
                return None, None, _canon_dir(ov)
        env_dir = os.environ.get("AGENT_BUS_DIR")
        if env_dir:
            return None, None, _canon_dir(os.path.expanduser(env_dir))
        return None, None, None

    wt_root, _, common_git = find_git_info(base)
    worktree_root = wt_root or base

    if bus_dir_override:
        ov = os.path.expanduser(bus_dir_override)
        resolved = ov if os.path.isabs(ov) else os.path.normpath(os.path.join(base, ov))
        return base, worktree_root, _canon_dir(resolved)

    env_dir = os.environ.get("AGENT_BUS_DIR")
    if env_dir:
        ev = os.path.expanduser(env_dir)
        resolved = ev if os.path.isabs(ev) else os.path.normpath(os.path.join(base, ev))
        return base, worktree_root, _canon_dir(resolved)

    if common_git:
        bus_dir = os.path.join(os.path.dirname(common_git), ".agent-bus")
    else:
        bus_dir = os.path.join(worktree_root, ".agent-bus")
    return base, worktree_root, _canon_dir(bus_dir)


def read_db_change_sig(db_path: str) -> tuple[int, int, int, int] | None:
    """Read ``(st_ino, st_mtime_ns, file_change_counter, st_size)`` without sqlite3."""
    if os.path.exists(db_path + "-journal") or os.path.exists(db_path + "-wal"):
        return None
    try:
        fd = os.open(db_path, os.O_RDONLY)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if st.st_size < 100:
            return None
        raw = os.pread(fd, 28, 0)
        if len(raw) < 28 or raw[:16] != _SQLITE_MAGIC:
            return None
        if raw[18] == 2 or raw[19] == 2:
            return None
        counter = int.from_bytes(raw[24:28], "big")
        return (st.st_ino, st.st_mtime_ns, counter, st.st_size)
    except OSError:
        return None
    finally:
        os.close(fd)


def read_seen_stamp(bus_dir: str, session_ref: str) -> tuple[int, int, int, int] | None:
    safe = "".join(
        ch if ch in _NAME_CHARS else "_" for ch in session_ref.strip().lower()
    )
    path = os.path.join(bus_dir, f".seen-{safe}")
    try:
        with open(path, encoding="ascii") as fh:
            parts = fh.read().strip().split(":")
        if len(parts) == 4:
            return (int(parts[0]), int(parts[1]), int(parts[2]), int(parts[3]))
    except (OSError, ValueError):
        pass
    return None


def load_cli(cli_path: str | None = None):
    """Lazily load the bundled single-file agent-bus CLI without writing .pyc files."""
    global _CLI_MOD
    if _CLI_MOD is not None:
        return _CLI_MOD
    import importlib.machinery
    import importlib.util

    sys.dont_write_bytecode = True
    if not cli_path:
        cli_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "agent-bus")
    loader = importlib.machinery.SourceFileLoader("agent_bus_bundled", cli_path)
    spec = importlib.util.spec_from_loader("agent_bus_bundled", loader)
    if spec is None:
        raise RuntimeError(f"unable to load {cli_path}")
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    _CLI_MOD = mod
    return mod


def _is_safe_private_dir(path: str) -> bool:
    import stat

    try:
        st = os.lstat(path)
    except OSError:
        return False
    if not stat.S_ISDIR(st.st_mode) or stat.S_ISLNK(st.st_mode):
        return False
    getuid = getattr(os, "getuid", None)
    if getuid is not None:
        if st.st_uid != getuid():
            return False
        if (st.st_mode & 0o077) != 0:
            return False
    return True


def _ensure_private_dir(path: str, *, strict_tmp: bool = False) -> bool:
    if os.path.lexists(path):
        if not strict_tmp:
            return os.path.isdir(path) and not os.path.islink(path)
        return _is_safe_private_dir(path)
    try:
        os.makedirs(path, mode=0o700, exist_ok=True)
    except OSError:
        return False
    if strict_tmp:
        try:
            os.chmod(path, 0o700)
        except OSError:
            pass
        return _is_safe_private_dir(path)
    return os.path.isdir(path) and not os.path.islink(path)


def state_path_for(
    session_id: str | None,
    *,
    namespace: str,
    primary_dir: str | None = None,
    env_dirs: tuple[str, ...] = (),
) -> str | None:
    """Resolve a safe, collision-free per-session state file path."""
    if not isinstance(session_id, str) or not session_id.strip():
        return None
    import hashlib

    digest = hashlib.sha256(session_id.strip().encode("utf-8")).hexdigest()[:24]
    filename = f".agent_bus_state_{digest}.json"

    if isinstance(primary_dir, str) and primary_dir.strip():
        d = os.path.abspath(os.path.expanduser(primary_dir.strip()))
        if _ensure_private_dir(d):
            return os.path.join(d, filename)

    for var in env_dirs:
        val = os.environ.get(var)
        if val and val.strip():
            d = os.path.abspath(os.path.expanduser(val.strip()))
            if _ensure_private_dir(d):
                return os.path.join(d, filename)

    # Prefer user-owned state/cache dirs over shared /tmp.
    candidates: list[tuple[str, bool]] = []
    for env_var in ("XDG_STATE_HOME", "XDG_RUNTIME_DIR"):
        val = os.environ.get(env_var)
        if val and val.strip():
            candidates.append(
                (
                    os.path.join(
                        os.path.expanduser(val.strip()), "agent-bus-hooks", namespace
                    ),
                    False,
                )
            )
    home = os.path.expanduser("~")
    if home and home != "~":
        candidates.append(
            (os.path.join(home, ".cache", "agent-bus-hooks", namespace), False)
        )

    import tempfile

    uid = getattr(os, "getuid", lambda: 0)()
    candidates.append(
        (
            os.path.join(tempfile.gettempdir(), f"agent-bus-hooks-{namespace}-{uid}"),
            True,
        )
    )

    for d, strict in candidates:
        if _ensure_private_dir(d, strict_tmp=strict):
            return os.path.join(d, filename)
    return None


def own_state_path(
    payload: dict, *, namespace: str, env_dirs: tuple[str, ...]
) -> str | None:
    """Return the state file of whoever the hook fired in; each subagent has its own."""
    session_id, agent_id = payload.get("session_id"), payload.get("agent_id")
    if session_id and agent_id:
        session_id = f"{session_id}/{agent_id}"
    return state_path_for(session_id, namespace=namespace, env_dirs=env_dirs)


def acting_state_path(
    payload: dict, *, namespace: str, env_dirs: tuple[str, ...]
) -> tuple[str | None, bool]:
    """Return the state file that holds the handle in use, and whether it is borrowed.

    A subagent that registered on the bus is a peer of its own. Any other subagent
    borrows its session's handle: its turns are not the session's, and a message
    handed to it would be lost to the session.
    """
    path = own_state_path(payload, namespace=namespace, env_dirs=env_dirs)
    if not payload.get("agent_id") or load_state(path).get("sessions"):
        return path, False
    session = {"session_id": payload.get("session_id")}
    return own_state_path(session, namespace=namespace, env_dirs=env_dirs), True


def load_state(path: str | None) -> dict:
    if not path or not os.path.isfile(path) or os.path.islink(path):
        return {}
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def save_state(path: str | None, state: dict) -> None:
    if not path:
        return
    parent = os.path.dirname(path)
    if not os.path.isdir(parent) or os.path.islink(parent):
        return
    import secrets

    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    tmp = os.path.join(parent, f".tmp-{os.getpid()}-{secrets.token_hex(6)}")
    fd = -1
    try:
        fd = os.open(tmp, flags, 0o600)
        data = json.dumps(state, ensure_ascii=False).encode("utf-8")
        with os.fdopen(fd, "wb") as fh:
            fd = -1
            fh.write(data)
        os.replace(tmp, path)
    except OSError:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            os.unlink(tmp)
        except OSError:
            pass


def get_session_handle(state: dict, bus_dir: str) -> str | None:
    sessions = state.get("sessions")
    if isinstance(sessions, dict):
        entry = sessions.get(bus_dir)
        if isinstance(entry, dict):
            h = entry.get("handle")
            if isinstance(h, str) and h.strip():
                return h.strip().lower()
    env_as = os.environ.get("AGENT_BUS_AS")
    if env_as and env_as.strip():
        return env_as.strip().lower()
    return None


def _is_env_assignment(tok: str) -> bool:
    if "=" not in tok:
        return False
    name = tok.split("=", 1)[0]
    return (
        bool(name)
        and (name[0].isalpha() or name[0] == "_")
        and all(c.isalnum() or c == "_" for c in name)
    )


def _is_agent_bus_exe(tok: str) -> bool:
    norm = tok.replace("\\", "/")
    base = norm.rsplit("/", 1)[-1].lower()
    return base in ("agent-bus", "agent-bus.exe")


def _is_python_exe(tok: str) -> bool:
    norm = tok.replace("\\", "/")
    base = norm.rsplit("/", 1)[-1].lower()
    if base.endswith(".exe"):
        base = base[:-4]
    return base in ("python", "python3", "py") or base.startswith("python3.")


def _find_cli_args_in_segment(
    tokens: list[str],
) -> tuple[list[str] | None, dict[str, str]]:
    """If segment invokes agent-bus in command position, return (cli_args, inline_env)."""
    inline_env: dict[str, str] = {}
    i = 0
    while i < len(tokens) and _is_env_assignment(tokens[i]):
        k, v = tokens[i].split("=", 1)
        inline_env[k] = v
        i += 1
    if i >= len(tokens):
        return None, inline_env

    # Skip `env [-S] [VAR=VAL ...]` wrapper
    cmd0 = tokens[i].replace("\\", "/").rsplit("/", 1)[-1].lower()
    if cmd0 == "env":
        i += 1
        while i < len(tokens):
            if tokens[i].startswith("-"):
                i += 1
                continue
            if _is_env_assignment(tokens[i]):
                k, v = tokens[i].split("=", 1)
                inline_env[k] = v
                i += 1
                continue
            break
        if i >= len(tokens):
            return None, inline_env

    tok = tokens[i]
    if _is_agent_bus_exe(tok):
        return tokens[i + 1 :], inline_env

    base = tok.replace("\\", "/").rsplit("/", 1)[-1].lower()
    if base in ("uvx", "uvx.exe"):
        j = i + 1
        while j < len(tokens) and tokens[j].startswith("-"):
            j += 1
        if j < len(tokens) and tokens[j].lower() in ("sqlite-agent-bus", "agent-bus"):
            return tokens[j + 1 :], inline_env
        return None, inline_env

    if base in ("uv", "uv.exe") and i + 1 < len(tokens) and tokens[i + 1] == "run":
        j = i + 2
        while j < len(tokens) and tokens[j].startswith("-"):
            j += 1
        if j < len(tokens):
            sub_args, sub_env = _find_cli_args_in_segment(tokens[j:])
            inline_env.update(sub_env)
            return sub_args, inline_env
        return None, inline_env

    if _is_python_exe(tok):
        j = i + 1
        while j < len(tokens):
            t = tokens[j]
            if t == "-m" and j + 1 < len(tokens):
                mod = tokens[j + 1]
                if mod in ("agent_bus", "agent_bus.cli"):
                    return tokens[j + 2 :], inline_env
                return None, inline_env
            if t in ("-c", "-"):
                return None, inline_env
            if t.startswith("-"):
                j += 1
                continue
            # Direct script path invocation: python3 ... /path/to/agent-bus or cli.py
            script_base = t.replace("\\", "/").rsplit("/", 1)[-1].lower()
            if script_base in ("agent-bus", "agent-bus.py") or t.replace(
                "\\", "/"
            ).endswith("/agent_bus/cli.py"):
                return tokens[j + 1 :], inline_env
            return None, inline_env

    return None, inline_env


def _split_shell_segments(cmd: str) -> list[list[str]]:
    """Tokenize shell command respecting quotes/comments, splitting only on unquoted operators."""
    import shlex

    lex = shlex.shlex(cmd, posix=True, punctuation_chars=";&|\n")
    lex.whitespace_split = True
    lex.commenters = "#"
    operators = {"&&", "||", ";", "|", "&", "\n"}
    segments: list[list[str]] = []
    cur: list[str] = []
    try:
        for tok in lex:
            if tok in operators:
                if cur:
                    segments.append(cur)
                    cur = []
            else:
                cur.append(tok)
    except ValueError:
        return []
    if cur:
        segments.append(cur)
    return segments


def extract_agent_bus_actions(
    cmd: str, base_cwd: str | None = None
) -> list[tuple[str, str | None, str | None, str | None]]:
    """Parse agent-bus commands in command position.

    Returns ``(action, normalized_handle, bus_dir_override, effective_cwd)`` tuples.
    """
    if "agent-bus" not in cmd and "agent_bus" not in cmd:
        return []

    segments = _split_shell_segments(cmd)
    if not segments:
        return []

    eff_cwd = base_cwd
    actions: list[tuple[str, str | None, str | None, str | None]] = []

    for seg in segments:
        if not seg:
            continue
        if seg[0] == "cd" and len(seg) >= 2 and not seg[1].startswith("-"):
            target = os.path.expanduser(seg[1])
            if os.path.isabs(target):
                eff_cwd = os.path.normpath(target)
            elif eff_cwd:
                eff_cwd = os.path.normpath(os.path.join(eff_cwd, target))
            continue

        rest, inline_env = _find_cli_args_in_segment(seg)
        if rest is None:
            continue

        bus_dir_ov: str | None = inline_env.get("AGENT_BUS_DIR")
        as_val: str | None = inline_env.get("AGENT_BUS_AS")
        subcmd: str | None = None
        sub_idx = 0
        while sub_idx < len(rest):
            t = rest[sub_idx]
            if t == "--bus-dir" and sub_idx + 1 < len(rest):
                bus_dir_ov = rest[sub_idx + 1]
                sub_idx += 2
                continue
            if t.startswith("--bus-dir="):
                bus_dir_ov = t.split("=", 1)[1]
                sub_idx += 1
                continue
            if t in ("--json", "-j") or t.startswith("-"):
                sub_idx += 1
                continue
            subcmd = t
            sub_idx += 1
            break

        if not subcmd:
            continue

        sub_tokens = rest[sub_idx:]
        name_val: str | None = None
        j = 0
        while j < len(sub_tokens):
            t = sub_tokens[j]
            if t == "--":
                break
            if t == "--name" and j + 1 < len(sub_tokens):
                name_val = sub_tokens[j + 1]
                j += 2
                continue
            if t.startswith("--name="):
                name_val = t.split("=", 1)[1]
                j += 1
                continue
            if t == "--as" and j + 1 < len(sub_tokens):
                as_val = sub_tokens[j + 1]
                j += 2
                continue
            if t.startswith("--as="):
                as_val = t.split("=", 1)[1]
                j += 1
                continue
            if t == "--bus-dir" and j + 1 < len(sub_tokens):
                bus_dir_ov = sub_tokens[j + 1]
                j += 2
                continue
            if t.startswith("--bus-dir="):
                bus_dir_ov = t.split("=", 1)[1]
                j += 1
                continue
            j += 1

        if subcmd == "register" and name_val and name_val.strip():
            actions.append(("register", name_val.strip().lower(), bus_dir_ov, eff_cwd))
        elif subcmd == "leave":
            norm_as = as_val.strip().lower() if as_val and as_val.strip() else None
            actions.append(("leave", norm_as, bus_dir_ov, eff_cwd))
        elif subcmd == "status":
            norm_as = as_val.strip().lower() if as_val and as_val.strip() else None
            actions.append(("status", norm_as, bus_dir_ov, eff_cwd))
        elif (
            as_val
            and as_val.strip()
            and subcmd
            in ("sync", "send", "claim", "note", "subscribe", "inbox", "wait")
        ):
            actions.append(("hint", as_val.strip().lower(), bus_dir_ov, eff_cwd))

    return actions


def extract_command_string(tool_input: object) -> str:
    """Extract a shell command string from dict/list tool_input payloads."""
    if not isinstance(tool_input, dict):
        return ""
    import shlex

    for key in ("CommandLine", "command", "cmd"):
        val = tool_input.get(key)
        if isinstance(val, str):
            return val
        if isinstance(val, list) and val:
            parts = [str(x) for x in val]
            for idx in range(1, len(parts) - 1):
                if parts[idx] in ("-c", "-lc"):
                    return parts[idx + 1]
            return shlex.join(parts)
    return ""


def _strip_patch_path(raw: str) -> str:
    s = raw.strip()
    if s.endswith("***"):
        s = s[:-3].strip()
    if len(s) >= 2 and s[0] == s[-1] and s[0] in ('"', "'"):
        s = s[1:-1].strip()
    return s


def extract_target_paths(tool_input: object, tool_name: str = "") -> list[str]:
    """Extract file paths from edit/write/notebook/apply_patch tool inputs."""
    paths: list[str] = []
    patch_text = ""

    if isinstance(tool_input, str):
        patch_text = tool_input
    elif isinstance(tool_input, dict):
        for key in (
            "Path",
            "TargetFile",
            "file_path",
            "notebook_path",
            "path",
            "target_file",
        ):
            val = tool_input.get(key)
            if isinstance(val, str) and val.strip():
                paths.append(val.strip())
        patch_keys = ("input", "patch", "raw_input")
        if tool_name == "apply_patch":
            patch_keys = ("input", "patch", "raw_input", "command")
        for key in patch_keys:
            val = tool_input.get(key)
            if isinstance(val, str) and val.strip():
                patch_text = val
                break
        if not patch_text:
            cmd_val = tool_input.get("command")
            if isinstance(cmd_val, str) and "*** Begin Patch" in cmd_val:
                patch_text = cmd_val
    else:
        return []

    if patch_text:
        for line in patch_text.splitlines():
            for prefix in (
                "*** Update File: ",
                "*** Add File: ",
                "*** Delete File: ",
                "*** Move to: ",
            ):
                if line.startswith(prefix):
                    p = _strip_patch_path(line[len(prefix) :])
                    if p:
                        paths.append(p)
                    break
    return paths


def record_post_tool_actions(
    cmd: str,
    *,
    cwd: str | None,
    workspace_paths: list[str] | None,
    st_path: str | None,
    hints: bool = True,
) -> None:
    """Update per-session handle state from a succeeded shell command.

    ``hints`` also takes the handle from ``--as`` when none is known.
    """
    if not cmd or ("agent-bus" not in cmd and "agent_bus" not in cmd):
        return
    base, _, _ = resolve_paths(cwd, workspace_paths)
    actions = extract_agent_bus_actions(cmd, base_cwd=base)
    if not actions or not st_path:
        return

    state = load_state(st_path)
    sessions = state.setdefault("sessions", {})
    if not isinstance(sessions, dict):
        sessions = {}
        state["sessions"] = sessions

    changed = False
    for action, handle, bus_dir_ov, eff_cwd in actions:
        _, _, bus_dir = resolve_paths(
            eff_cwd or cwd, workspace_paths, bus_dir_override=bus_dir_ov
        )
        if not bus_dir:
            continue
        if action == "register" and handle:
            sessions[bus_dir] = {"handle": handle}
            # Registering may have overwritten model, turn state, and host_pid.
            state.pop("model", None)
            state.pop("turn", None)
            state.pop("host_pid", None)
            changed = True
        elif action == "leave":
            cur = sessions.get(bus_dir)
            cur_handle = (
                str(cur.get("handle", "")).strip().lower()
                if isinstance(cur, dict)
                else ""
            )
            if cur_handle and (not handle or cur_handle == handle):
                sessions.pop(bus_dir, None)
                state.pop("turn", None)
                state.pop("host_pid", None)
                changed = True
        elif action == "status":
            if hints and handle and bus_dir not in sessions:
                sessions[bus_dir] = {"handle": handle}
                changed = True
            cur = sessions.get(bus_dir)
            cur_handle = (
                str(cur.get("handle", "")).strip().lower()
                if isinstance(cur, dict)
                else ""
            )
            if "turn" in state and (
                not handle or not cur_handle or cur_handle == handle
            ):
                state.pop("turn", None)
                changed = True
        elif action == "hint" and hints and handle and bus_dir not in sessions:
            sessions[bus_dir] = {"handle": handle}
            changed = True

    if changed:
        save_state(st_path, state)


_TRANSCRIPT_TAIL_BYTES = 262_144  # 256 KiB


def _effort_str(effort: object) -> str:
    if isinstance(effort, dict):
        effort = effort.get("level") or effort.get("effort")
    if isinstance(effort, str):
        return effort.strip()
    return ""


def format_model(model: object, effort: object = None) -> str:
    """Combine a model identifier with its thinking/reasoning effort without duplicating."""
    if not isinstance(model, str) or not model.strip():
        return ""
    base = model.strip()
    eff = _effort_str(effort)
    if not eff:
        return base
    bl, el = base.lower(), eff.lower()
    if (
        bl.endswith(f"-{el}")
        or bl.endswith(f"/{el}")
        or bl.endswith(f" ({el})")
        or bl.endswith(f" {el}")
    ):
        return base
    return f"{base}-{eff}"


def read_transcript_model_effort(
    transcript_path: object,
) -> tuple[str | None, str | None]:
    """Read the latest model and thinking effort from the tail of a JSONL transcript."""
    if not isinstance(transcript_path, str) or not transcript_path.strip():
        return None, None
    path = transcript_path.strip()
    try:
        size = os.path.getsize(path)
        if size <= 0:
            return None, None
        start = max(0, size - _TRANSCRIPT_TAIL_BYTES)
        with open(path, "rb") as fh:
            if start:
                fh.seek(start)
            chunk = fh.read()
    except OSError:
        return None, None
    lines = chunk.splitlines()
    if start and lines:
        lines = lines[1:]  # drop partial leading line
    for raw_line in reversed(lines):
        if not raw_line.strip():
            continue
        try:
            obj = json.loads(raw_line)
        except (ValueError, UnicodeDecodeError):
            continue
        if not isinstance(obj, dict) or obj.get("isSidechain"):
            continue
        t = obj.get("type")
        if t == "assistant":
            msg = obj.get("message")
            m = (msg.get("model") if isinstance(msg, dict) else None) or obj.get(
                "requestedModel"
            )
            model_str = m.strip() if isinstance(m, str) and m.strip() else None
            eff_str = _effort_str(obj.get("perTurnEffort") or obj.get("effort")) or None
            if model_str or eff_str:
                return model_str, eff_str
            continue
        if t == "turn_context":
            p = obj.get("payload")
            if isinstance(p, dict):
                m = p.get("model")
                model_str = m.strip() if isinstance(m, str) and m.strip() else None
                eff_str = (
                    _effort_str(p.get("effort") or p.get("reasoning_effort")) or None
                )
                if model_str or eff_str:
                    return model_str, eff_str
            continue
        m = obj.get("model")
        if isinstance(m, str) and m.strip():
            eff_str = (
                _effort_str(obj.get("effort") or obj.get("reasoning_effort")) or None
            )
            return m.strip(), eff_str
    return None, None


def _same_model_base(a: str, b: str) -> bool:
    return a.split("[", 1)[0].strip().lower() == b.split("[", 1)[0].strip().lower()


def record_model(
    model: object,
    *,
    effort: object = None,
    fallback_effort: object = None,
    transcript_path: object = None,
    cwd: str | None,
    workspace_paths: list[str] | None = None,
    st_path: str | None,
    cli_path: str | None = None,
) -> None:
    """Keep the session's model and effort on the bus current; opens the bus only on a change."""
    model_str = model.strip() if isinstance(model, str) and model.strip() else ""
    effort_str = _effort_str(effort)
    if not model_str and not transcript_path:
        return
    _, _, bus_dir = resolve_paths(cwd, workspace_paths)
    if not bus_dir or not os.path.isfile(os.path.join(bus_dir, "bus.db")):
        return
    state = load_state(st_path)
    me = get_session_handle(state, bus_dir)
    if not me:
        return
    transcript_matched = False
    if (not model_str or not effort_str) and transcript_path:
        t_model, t_effort = read_transcript_model_effort(transcript_path)
        if not model_str and t_model:
            model_str = t_model
        if t_model and model_str and _same_model_base(t_model, model_str):
            transcript_matched = True
            if not effort_str and t_effort:
                effort_str = t_effort
        elif not effort_str and t_effort and not t_model:
            effort_str = t_effort
    if not effort_str and not transcript_matched:
        effort_str = _effort_str(fallback_effort)
    label = format_model(model_str, effort_str)
    if not label:
        return
    seen = [bus_dir, me, label]
    if state.get("model") == seen:
        return
    cli = load_cli(cli_path)
    with cli.AgentBus(bus_dir, busy_timeout_ms=_HOOK_BUSY_TIMEOUT_MS) as bus:
        bus.set_model(session_ref=me, model=label)
    state["model"] = seen
    save_state(st_path, state)


_TURN_REFRESH_SECONDS = 30
_REMIND_CHECK_SECONDS = 300
_TRANSIENT_SHELLS = frozenset(
    {"sh", "dash", "bash", "zsh", "fish", "ash", "ksh", "mksh", "busybox", "env"}
)
_HOST_IDENTITY: tuple[str, str] | None = None
_LIMIT_WORDS = (
    "usage limit",
    "session limit",
    "weekly limit",
    "rate limit",
    "spend limit",
    "quota",
    "too many requests",
)


def host_identity() -> tuple[str, str]:
    """Return ``(host_prefix, boot_or_ns_id)`` for same-OS PID liveness checks."""
    global _HOST_IDENTITY
    if _HOST_IDENTITY is not None:
        return _HOST_IDENTITY
    if sys.platform == "win32":
        _HOST_IDENTITY = ("", "")
        return _HOST_IDENTITY
    import socket

    try:
        host = socket.gethostname().replace("|", "_")
    except OSError:
        host = ""
    if not host:
        _HOST_IDENTITY = ("", "")
        return _HOST_IDENTITY
    prefix = f"{sys.platform}:{host}"
    boot = ""
    if sys.platform == "darwin":
        try:
            import ctypes
            import ctypes.util
            import struct

            lib = ctypes.util.find_library("c")
            if lib:
                libc = ctypes.CDLL(lib)
                buf = ctypes.create_string_buffer(16)
                size = ctypes.c_size_t(16)
                if (
                    libc.sysctlbyname(
                        b"kern.boottime", buf, ctypes.byref(size), None, 0
                    )
                    == 0
                ):
                    sec = struct.unpack("q", buf.raw[:8])[0]
                    if sec > 0:
                        boot = str(sec)
        except Exception:
            pass
    elif sys.platform.startswith("linux"):
        parts: list[str] = []
        try:
            with open("/proc/sys/kernel/random/boot_id", encoding="ascii") as fh:
                b = fh.read().strip()
            if b:
                parts.append(b)
        except OSError:
            pass
        try:
            ns = os.readlink("/proc/1/ns/pid")
            if ns:
                parts.append(ns)
        except OSError:
            pass
        boot = "/".join(parts).replace("|", "_")
    _HOST_IDENTITY = (prefix, boot)
    return _HOST_IDENTITY


def _resolve_parent_pid() -> int:
    """Return the hosting ancestor PID, skipping transient shells on Linux."""
    if sys.platform == "win32":
        return 0
    pid = os.getppid()
    if pid <= 1:
        return 0
    if sys.platform.startswith("linux"):
        for _ in range(6):
            if pid <= 1:
                return 0
            try:
                with open(
                    f"/proc/{pid}/comm", encoding="utf-8", errors="replace"
                ) as fh:
                    comm = fh.read().strip().lower()
            except OSError:
                return pid
            if comm not in _TRANSIENT_SHELLS:
                return pid
            try:
                with open(
                    f"/proc/{pid}/stat", encoding="utf-8", errors="replace"
                ) as fh:
                    stat_txt = fh.read()
                rparen = stat_txt.rfind(")")
                if rparen < 0:
                    return 0
                fields = stat_txt[rparen + 2 :].split()
                ppid = int(fields[1])
            except (OSError, ValueError, IndexError):
                return 0
            if ppid <= 1 or ppid == pid:
                return 0
            pid = ppid
        return 0
    return pid


def _stable_host_pid(state: dict, bus_dir: str, me: str) -> tuple[str | None, bool]:
    """Verify parent PID stability across two hook calls before publishing it."""
    ppid = _resolve_parent_pid()
    if ppid <= 1:
        return None, False
    prefix, boot = host_identity()
    if not prefix:
        return None, False
    prev_ppid = state.get("ppid")
    cur_entry = state.get("host_pid")
    cur_published = (
        cur_entry[2]
        if isinstance(cur_entry, list)
        and len(cur_entry) == 3
        and cur_entry[:2] == [bus_dir, me]
        else ""
    )
    if prev_ppid == ppid:
        candidate = f"{prefix}|{boot}|{ppid}"
        if candidate != cur_published:
            state["host_pid"] = [bus_dir, me, candidate]
            return candidate, True
        return None, False
    state["ppid"] = ppid
    if cur_published:
        state["host_pid"] = [bus_dir, me, ""]
        return "", True
    return None, True


def limit_reason(error: object, *, known: bool = False) -> str:
    """Return an error as one short line if it says that the usage limit is reached.

    ``known`` skips the check for apps that name the kind of error themselves.
    """
    text = " ".join(error.split()) if isinstance(error, str) else ""
    if not known and not any(word in text.lower() for word in _LIMIT_WORDS):
        return ""
    text = text.removeprefix("API Error: ").replace("|", "/")
    return text[:120] or "Usage limit reached"


def record_turn(
    status: str,
    *,
    reason: str = "",
    cwd: str | None,
    workspace_paths: list[str] | None = None,
    st_path: str | None,
    cli_path: str | None = None,
    track_pid: bool = True,
    remind: bool = False,
) -> str:
    """Show the session as active while a turn runs, then as idle or limited.

    Opens the bus only when that changes, when the host process identity is first
    confirmed, and periodically during a turn so heartbeats stay current.

    Pass ``remind`` only when the app shows the agent what the hook returns: the
    result is then the bus's question whether the agent's status and summary still
    hold, or "" when none is due.
    """
    _, _, bus_dir = resolve_paths(cwd, workspace_paths)
    if not bus_dir or not os.path.isfile(os.path.join(bus_dir, "bus.db")):
        return ""
    state = load_state(st_path)
    me = get_session_handle(state, bus_dir)
    if not me:
        return ""
    host_pid_update: str | None = None
    pid_dirty = False
    if track_pid and st_path:
        host_pid_update, pid_dirty = _stable_host_pid(state, bus_dir, me)
    turn, now = [bus_dir, me, status], time.time()
    last = state.get("turn")
    remind = remind and now - state.get("remind_check", 0) >= _REMIND_CHECK_SECONDS
    if (
        isinstance(last, list)
        and last[:3] == turn
        and host_pid_update is None
        and not remind
    ):
        if status != "active" or now - last[3] < _TURN_REFRESH_SECONDS:
            if pid_dirty and state.get("ppid"):
                save_state(st_path, state)
            return ""
    cli = load_cli(cli_path)
    with cli.AgentBus(bus_dir, busy_timeout_ms=_HOOK_BUSY_TIMEOUT_MS) as bus:
        reminder = bus.set_turn(
            session_ref=me,
            status=status,
            reason=reason,
            host_pid=host_pid_update,
            remind=remind,
        )
    state["turn"] = [*turn, now]
    if remind:
        state["remind_check"] = now
    save_state(st_path, state)
    return reminder


def touch_active(
    *,
    cwd: str | None,
    workspace_paths: list[str] | None = None,
    st_path: str | None,
    own_st_path: str | None = None,
    cli_path: str | None = None,
) -> None:
    """Refresh an active parent session's heartbeat while a borrowed subagent works."""
    _, _, bus_dir = resolve_paths(cwd, workspace_paths)
    if not bus_dir or not os.path.isfile(os.path.join(bus_dir, "bus.db")):
        return
    parent_state = load_state(st_path)
    me = get_session_handle(parent_state, bus_dir)
    if not me:
        return
    now = time.time()
    parent_turn = parent_state.get("turn")
    if (
        isinstance(parent_turn, list)
        and len(parent_turn) >= 4
        and parent_turn[:2] == [bus_dir, me]
    ):
        if parent_turn[2] != "active":
            return
        if now - parent_turn[3] < _TURN_REFRESH_SECONDS:
            return
    own_state = load_state(own_st_path) if own_st_path else {}
    last_touch = own_state.get("touch")
    if (
        isinstance(last_touch, list)
        and len(last_touch) >= 3
        and last_touch[:2] == [bus_dir, me]
        and now - last_touch[2] < _TURN_REFRESH_SECONDS
    ):
        return
    cli = load_cli(cli_path)
    with cli.AgentBus(bus_dir, busy_timeout_ms=_HOOK_BUSY_TIMEOUT_MS) as bus:
        bus.touch_active(session_ref=me)
    if own_st_path:
        own_state["touch"] = [bus_dir, me, now]
        save_state(own_st_path, own_state)


_ROLE_RULES = {
    "coordinator": "Ask it when no topic fits and you do not know whose work it is.",
    "reviewer": "Request a review of a feature's plan, and of the finished work "
    "before you call it done.",
    "integrator": "Request the merge of approved work; do not merge, push to the "
    "main branch, or release yourself.",
    "deployer": "Request deploys; do not deploy yourself.",
}


def session_start_summary(
    *,
    cwd: str | None,
    workspace_paths: list[str] | None,
    provider: str,
    cli_path: str | None = None,
) -> str | None:
    """Return a compact startup notice if an active bus with peers/claims exists."""
    _, _, bus_dir = resolve_paths(cwd, workspace_paths)
    if not bus_dir:
        return None
    db_path = os.path.join(bus_dir, "bus.db")
    if not os.path.isfile(db_path):
        return None

    cli = load_cli(cli_path)
    with cli.AgentBus(bus_dir, busy_timeout_ms=_HOOK_BUSY_TIMEOUT_MS) as bus:
        peers = bus.list_sessions(include_all=False)
        claims = bus.list_claims()

    if not peers and not claims:
        return None

    lines = [f"[agent-bus] Active coordination bus detected at {bus_dir}."]
    if peers:
        peer_strs = []
        now_s = time.time()
        for p in peers[:8]:
            short = {**p, "summary": p["summary"][:60]}
            peer_strs.append(
                f"{p['name']} ({p['provider']}, {cli._state_text(p)}"
                f"{cli._summary_text(short, now_s)})"
            )
        extra = f" (+{len(peers) - 8} more)" if len(peers) > 8 else ""
        lines.append(f"Active peers: {', '.join(peer_strs)}{extra}")
        for role, rule in _ROLE_RULES.items():
            names = [p["name"] for p in peers if p["role"].strip().lower() == role]
            if names:
                lines.append(f"{role.capitalize()}: {', '.join(names)}. {rule}")
    if claims:
        claim_strs = [f"{c['resource']} ({c['holder_name']})" for c in claims[:8]]
        extra = f" (+{len(claims) - 8} more)" if len(claims) > 8 else ""
        lines.append(f"Active claims: {', '.join(claim_strs)}{extra}")
    lines.append(
        f"Use the `agent-bus` skill to register (`--provider {provider}`) before coordinating or editing claimed paths."
    )
    return "\n".join(lines)


def format_unread(me: str, msgs: list[dict]) -> str:
    """Format unread messages with per-message and total length caps."""
    lines = [f"[agent-bus] {len(msgs)} unread message(s) for {me}:"]
    total = len(lines[0])
    truncated = False

    for m in msgs:
        target = f"#{m['topic']}" if m.get("topic") else (m.get("to_name") or "all")
        meta = [f"#{m['id']}", f"[{m['kind']}]", f"{m['from_name']} -> {target}"]
        if m.get("thread_id"):
            meta.append(f"({m['thread_id']})")
        if m.get("reply_to"):
            meta.append(f"reply-to #{m['reply_to']}")
        if m.get("subject"):
            meta.append(f"subj: {m['subject']}")
        block_lines = ["- " + " ".join(meta)]
        body = (m.get("body") or "").strip()
        if len(body) > _MAX_BODY_CHARS:
            body = body[:_MAX_BODY_CHARS] + " ...[truncated]"
        if body:
            for bline in body.splitlines():
                block_lines.append(f"  {bline}")
        refs = m.get("refs") or []
        if refs:
            block_lines.append(f"  refs: {', '.join(refs[:10])}")
        block = "\n".join(block_lines)
        if total + len(block) + 1 > _MAX_TOTAL_CHARS and len(lines) > 1:
            truncated = True
            break
        lines.append(block)
        total += len(block) + 1

    if truncated:
        lines.append(
            "[agent-bus] Output truncated — run `agent-bus inbox` or `agent-bus thread <id>` for full messages."
        )
    return "\n".join(lines)


def check_unread_text(
    *,
    cwd: str | None,
    workspace_paths: list[str] | None,
    st_path: str | None,
    cli_path: str | None = None,
    limit: int = 10,
) -> str | None:
    """Zero-idle-overhead TOCTOU-safe unread check; falls back to read-only if needed."""
    _, _, bus_dir = resolve_paths(cwd, workspace_paths)
    if not bus_dir:
        return None
    db_path = os.path.join(bus_dir, "bus.db")
    if not os.path.isfile(db_path):
        return None

    state = load_state(st_path)
    me = get_session_handle(state, bus_dir)
    if not me:
        return None

    # Fast 4-byte FileChangeCounter probe matching cli.py's TOCTOU-safe .seen-<handle> stamp.
    cur_sig = read_db_change_sig(db_path)
    if cur_sig is not None and read_seen_stamp(bus_dir, me) == cur_sig:
        return None

    cli = load_cli(cli_path)
    with cli.AgentBus(bus_dir, busy_timeout_ms=_HOOK_BUSY_TIMEOUT_MS) as bus:
        try:
            msgs = bus.check(
                session_ref=me,
                mark_read=True,
                if_registered=True,
                limit=limit,
            )
        except Exception as exc:
            if "readonly" in str(exc).lower():
                msgs = bus.check(
                    session_ref=me,
                    mark_read=False,
                    if_registered=True,
                    limit=limit,
                )
            else:
                raise

    if not msgs:
        return None
    return format_unread(me, msgs)


def check_claim_conflicts(
    targets: list[str],
    *,
    cwd: str | None,
    workspace_paths: list[str] | None,
    st_path: str | None,
    cli_path: str | None = None,
) -> list[dict]:
    """Check target paths against active peer claims, worktree- and symlink-aware."""
    if not targets:
        return []

    # Group targets by resolved (worktree_root, bus_dir) for multi-root workspaces.
    grouped: dict[tuple[str, str], list[str]] = {}
    for target in targets:
        eff_cwd, wt_root, bus_dir = resolve_paths(
            cwd, workspace_paths, target_path=target
        )
        if not wt_root or not bus_dir:
            continue
        db_path = os.path.join(bus_dir, "bus.db")
        if not os.path.isfile(db_path):
            continue

        exp = os.path.expanduser(target)
        if os.path.isabs(exp):
            abs_target = os.path.normpath(exp)
        else:
            rel_base = eff_cwd or wt_root
            abs_target = os.path.normpath(os.path.join(rel_base, exp))

        real_wt = os.path.realpath(wt_root)
        real_target = _canon_dir(abs_target)
        try:
            rel = os.path.relpath(real_target, real_wt)
        except ValueError:
            continue
        if rel == ".." or rel.startswith(f"..{os.sep}") or os.path.isabs(rel):
            continue

        rel_posix = rel.replace(os.sep, "/")
        bucket = grouped.setdefault((real_wt, bus_dir), [])
        if rel_posix not in bucket:
            bucket.append(rel_posix)

    if not grouped:
        return []

    state = load_state(st_path)
    cli = load_cli(cli_path)
    all_conflicts: list[dict] = []
    for (_, bus_dir), rel_paths in grouped.items():
        me = get_session_handle(state, bus_dir)
        with cli.AgentBus(bus_dir, busy_timeout_ms=_HOOK_BUSY_TIMEOUT_MS) as bus:
            all_conflicts.extend(bus.check_claims(rel_paths, exclude_session=me))
    return all_conflicts


def format_claim_conflict_reason(conflicts: list[dict], *, action_hint: str) -> str:
    parts = []
    for item in conflicts[:3]:
        c = item["claim"]
        note = f" — {c['note']}" if c.get("note") else ""
        parts.append(
            f"'{item['target']}' overlaps '{c['resource']}' held by {c['holder_name']} "
            f"({c['holder_provider']}) until {c['expires_at']}{note}"
        )
    return f"agent-bus claim conflict: {'; '.join(parts)}. {action_hint}"
