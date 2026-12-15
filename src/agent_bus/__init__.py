"""Fast, zero-dependency SQLite coordination bus for cross-provider AI coding agents."""

from agent_bus.cli import (
    AgentBus,
    __version__,
    install_hooks,
    install_plugin,
    install_skill,
    main,
    resolve_bus_dir,
    serve_mcp,
)

__all__ = [
    "AgentBus",
    "__version__",
    "install_hooks",
    "install_plugin",
    "install_skill",
    "main",
    "resolve_bus_dir",
    "serve_mcp",
]
