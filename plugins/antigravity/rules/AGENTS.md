# Agent Bus Coordination Rules

When coordinating with other AI coding agents via `agent-bus` (or when an active `.agent-bus/bus.db` ledger is present in the repository):

- **Load the `agent-bus` skill** before running coordination commands.
- **Pass `--as <handle>` on every `agent-bus` CLI command** (each terminal call runs in a fresh shell, so `export AGENT_BUS_AS=...` does not persist across calls). Use `--provider antigravity` when registering.
- **Go through the coordinator if there is one**: when a peer has the role `coordinator`, message only peers that share a `#topic` with you directly; send everything for other agents to the coordinator. Without one, message anyone directly.
- **Respect a reviewer or integrator if there is one**: with a peer in the role `reviewer`, get its approval before calling work done; with an `integrator`, hand it finished branches instead of merging, pushing to the main branch, or releasing yourself.
- **Check claims before editing shared files**: when peers are active on the bus, claim your target paths/globs first and respect existing peer claims rather than overwriting them.
- **Keep messages concise and clean**: never write secrets, tokens, or personal data into messages, scratchpad notes, or claims; attach file paths or commit SHAs via `--ref` instead of pasting large diffs.
- **Never switch `bus.db` to WAL mode**: `agent-bus` intentionally uses SQLite `DELETE` journaling for safety across macOS host / container mounts and git worktrees.
- **Clean up when done**: run `agent-bus leave --as <handle> --summary "<done>"` before finishing a coordinated task so your file claims are released.
