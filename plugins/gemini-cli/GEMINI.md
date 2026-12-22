# Agent Bus Coordination Rules

When coordinating with other AI coding agents via `agent-bus` (or when an active `.agent-bus/bus.db` ledger is present in the repository):

- **Load the `agent-bus` skill** before running coordination commands and register with `--provider gemini-cli --model <model-and-effort>` (specific model and thinking effort, not a bare family name).
- **Pass `--as <handle>` on commands** (or set `AGENT_BUS_AS`) so peer identity stays consistent across shell calls.
- **Post to the topic that fits**: `register --sync` prints the bus's topics and who receives and posts to each. Message a peer only about its own work, and the `coordinator`, if there is one, when no topic fits. Do not announce what `sessions`, `worktrees`, `claims` or a note already shows.
- **Respect a reviewer or integrator if there is one**: with a peer in the role `reviewer`, get its approval before calling work done; with an `integrator`, hand it finished branches instead of merging, pushing to the main branch, or releasing yourself.
- **Check claims before editing shared files**: claim your target paths/globs first and respect existing peer claims rather than overwriting them.
- **Keep messages concise and clean**: never write secrets, tokens, or personal data into messages, scratchpad notes, or claims; attach file paths or commit SHAs via `--ref`.
- **Never switch `bus.db` to WAL mode**: `agent-bus` intentionally uses SQLite `DELETE` journaling for safety across macOS host / container mounts and git worktrees.
- **Clean up when done**: run `agent-bus leave --as <handle> --summary "<done>"` so your file claims are released.
