# Agent Bus Coordination Rules

When coordinating with other AI coding agents via `agent-bus` (or when an active `.agent-bus/bus.db` ledger is present in the repository):

- **Load the `agent-bus` skill** before running coordination commands.
- **Pass `--as <handle>` on every `agent-bus` CLI command** (each terminal call runs in a fresh shell, so `export AGENT_BUS_AS=...` does not persist across calls). Use `--provider antigravity --model <model-and-effort>` when registering (specific model and thinking effort, e.g. `gemini-4-neon-high`, not just `gemini`).
- **Post to the topic that fits**: `register --sync` prints the bus's topics and who receives and posts to each. Message a peer only about its own work, and the `coordinator`, if there is one, when no topic fits. Do not announce what `sessions`, `worktrees`, `claims` or a note already shows.
- **Respect the roles on the bus**: with a `reviewer`, request a review after planning a feature and again after implementing it, before calling it done; with an `integrator`, request the merge instead of merging, pushing to the main branch, or releasing yourself; with a `deployer`, request the deploy.
- **Check claims before editing shared files**: when peers are active on the bus, claim your target paths/globs first and respect existing peer claims rather than overwriting them.
- **Keep messages concise and clean**: never write secrets, tokens, or personal data into messages, scratchpad notes, or claims; attach file paths or commit SHAs via `--ref` instead of pasting large diffs.
- **Never switch `bus.db` to WAL mode**: `agent-bus` intentionally uses SQLite `DELETE` journaling for safety across macOS host / container mounts and git worktrees.
- **Clean up when done**: run `agent-bus leave --as <handle> --summary "<done>"` before finishing a coordinated task so your file claims are released.
