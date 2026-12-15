#!/usr/bin/env python3
"""Sync bundled CLI, shared hook core, and version strings across all provider plugins."""

from __future__ import annotations

import json
import os
import re
import shutil
import stat
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
CLI_SRC = REPO_ROOT / "src" / "agent_bus" / "cli.py"
CORE_SRC = REPO_ROOT / "scripts" / "_hook_core.py"
PLUGINS_DIR = REPO_ROOT / "plugins"
PLUGIN_NAMES = ("antigravity", "claude-code", "codex", "cursor", "gemini-cli")


def _read_version() -> str:
    text = CLI_SRC.read_text(encoding="utf-8")
    m = re.search(r'^__version__\s*=\s*"([^"]+)"', text, re.M)
    if not m:
        raise RuntimeError("could not find __version__ in src/agent_bus/cli.py")
    return m.group(1)


def _set_json_version(path: Path, version: str) -> None:
    data = json.loads(path.read_text(encoding="utf-8"))
    if "version" in data:
        data["version"] = version
    if isinstance(data.get("metadata"), dict) and "version" in data["metadata"]:
        data["metadata"]["version"] = version
    if isinstance(data.get("plugins"), list):
        for entry in data["plugins"]:
            if isinstance(entry, dict) and "version" in entry:
                entry["version"] = version
    path.write_text(
        json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )


def main() -> int:
    version = _read_version()
    for name in PLUGIN_NAMES:
        pdir = PLUGINS_DIR / name
        sdir = pdir / "scripts"
        sdir.mkdir(parents=True, exist_ok=True)

        # Remove stray bytecode caches inside plugins.
        pycache = sdir / "__pycache__"
        if pycache.exists():
            shutil.rmtree(pycache)

        cli_dst = sdir / "agent-bus"
        shutil.copyfile(CLI_SRC, cli_dst)
        os.chmod(
            cli_dst,
            os.stat(cli_dst).st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH,
        )

        core_dst = sdir / "_hook_core.py"
        shutil.copyfile(CORE_SRC, core_dst)

        hook_dst = sdir / "hook.py"
        if hook_dst.is_file():
            os.chmod(
                hook_dst,
                os.stat(hook_dst).st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH,
            )

    manifest_paths = [
        PLUGINS_DIR / "antigravity" / "plugin.json",
        PLUGINS_DIR / "claude-code" / ".claude-plugin" / "plugin.json",
        PLUGINS_DIR / "codex" / ".codex-plugin" / "plugin.json",
        PLUGINS_DIR / "cursor" / ".cursor-plugin" / "plugin.json",
        PLUGINS_DIR / "gemini-cli" / "gemini-extension.json",
        REPO_ROOT / ".claude-plugin" / "marketplace.json",
        REPO_ROOT / ".cursor-plugin" / "marketplace.json",
    ]
    for mf in manifest_paths:
        if mf.is_file():
            _set_json_version(mf, version)

    print(f"Synced {len(PLUGIN_NAMES)} plugins to version {version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
