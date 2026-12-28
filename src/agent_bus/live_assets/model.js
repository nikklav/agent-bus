// In-memory view of the bus: agents, claims, and a bounded window of messages.

export const KINDS = {
  request: "Q", reply: "A", review: "V", blocker: "B",
  decision: "D", handoff: "H", note: "N", system: "S",
};
export const MAX_MESSAGES = 5000;
const SNAPSHOT_SIZE = 500;
const PAST_AFTER_MS = 2 * 3600 * 1000;
// Apps without turn hooks leave an agent "active" for good, and so does an
// interrupt that the app does not report, so after this long without a sign of
// life an agent no longer counts as working.
const QUIET_AFTER_MS = 30 * 60 * 1000;

export class Model {
  constructor() {
    this.bus = null;
    this.reset();
  }

  reset() {
    this.state = "connecting";
    this.project = "";
    this.version = "";
    this.agents = new Map();
    this.claims = [];
    this.jobs = []; // requests in progress: {id, agent, topic, since, title}
    this.topics = new Map(); // topics with rules, by name
    this.worktrees = [];
    this.messages = []; // oldest first
    this.hasOlder = false;
  }

  /** Load a full snapshot. Older messages already loaded for the same bus stay. */
  load(snapshot) {
    const known = this.bus === snapshot.bus ? this.messages : [];
    this.bus = snapshot.bus;
    this.state = snapshot.state;
    this.project = snapshot.project;
    this.version = snapshot.version;
    this.agents = new Map();
    snapshot.agents.forEach((agent) => this.#putAgent(agent));
    this.#setClaims(snapshot.claims);
    this.#setTopics(snapshot.topics);
    this.worktrees = snapshot.worktrees;
    const fresh = snapshot.messages;
    const joins = known.length && fresh.length && known.at(-1).id >= fresh[0].id - 1;
    if (joins) {
      const kept = known.filter((m) => m.id < fresh[0].id);
      this.messages = kept.concat(fresh);
    } else {
      this.messages = fresh;
      this.hasOlder = fresh.length === SNAPSHOT_SIZE;
    }
    this.messages.forEach(prepare);
  }

  /** Apply one incremental event; returns new messages, finished jobs, and wake-ups. */
  apply(changes) {
    const jobs = this.jobs;
    let woken = false;
    changes.agents?.forEach((agent) => this.#putAgent(agent));
    changes.seen?.forEach(([id, at]) => {
      const agent = this.agents.get(id);
      if (!agent) return;
      const wasPast = agent.past, wasState = agent.state;
      agent.seenAt = Date.parse(at);
      if (wasPast !== undefined && (this.isPast(agent) !== wasPast || this.stateOf(agent) !== wasState)) {
        woken = true;
      }
    });
    changes.removed?.forEach((id) => this.agents.delete(id));
    if (changes.claims) this.#setClaims(changes.claims);
    if (changes.topics) this.#setTopics(changes.topics);
    if (changes.worktrees) this.worktrees = changes.worktrees;
    const acked = new Set(changes.acked);
    if (acked.size) {
      const first = Math.min(...changes.acked);
      for (let i = this.messages.length - 1; i >= 0 && this.messages[i].id >= first; i--) {
        if (acked.has(this.messages[i].id)) this.messages[i].acked = 1;
      }
    }
    const added = changes.messages ?? [];
    for (const message of added) {
      prepare(message);
      this.messages.push(message);
      const sender = this.agents.get(message.from_session);
      if (sender) {
        const wasPast = sender.past, wasState = sender.state;
        sender.seenAt = Math.max(sender.seenAt, message.at);
        if (wasPast !== undefined && (this.isPast(sender) !== wasPast || this.stateOf(sender) !== wasState)) {
          woken = true;
        }
      }
    }
    // Trim in chunks so a sustained burst does not shift the array every batch.
    if (this.messages.length > MAX_MESSAGES * 1.1) {
      this.messages = this.messages.slice(-MAX_MESSAGES);
      this.hasOlder = true;
    }
    return { added, finished: jobs.filter((job) => acked.has(job.id)), woken };
  }

  addOlder({ messages, more }) {
    messages.forEach(prepare);
    const first = this.messages[0]?.id ?? Infinity;
    this.messages = messages.filter((m) => m.id < first).concat(this.messages);
    this.hasOlder = more;
  }

  #putAgent(agent) {
    agent.seenAt = Date.parse(agent.heartbeat_at) || 0;
    agent.holds = this.agents.get(agent.id)?.holds ?? 0;
    this.agents.set(agent.id, agent);
  }

  #setClaims(claims) {
    claims.forEach((claim) => { claim.expiresAt = Date.parse(claim.expires_at); });
    this.claims = claims;
    this.countClaims();
  }

  #setTopics(topics) {
    this.topics = new Map(topics.map((topic) => [topic.name, topic]));
    this.countClaims();
  }

  openRequests() {
    let open = 0;
    for (const topic of this.topics.values()) open += topic.open;
    return open;
  }

  liveClaims(now = Date.now()) {
    return this.claims.filter((claim) => claim.expiresAt > now);
  }

  /** Leases expire by the clock, without any change to the ledger. */
  countClaims() {
    for (const agent of this.agents.values()) agent.holds = 0;
    this.jobs = [];
    for (const claim of this.liveClaims()) {
      const agent = this.agents.get(claim.session_id);
      if (claim.topic) {
        const id = Number(claim.resource.slice("request:".length));
        const request = this.topics.get(claim.topic)?.requests.find((r) => r.id === id);
        this.jobs.push({
          id, agent: claim.session_id, topic: claim.topic,
          since: Date.parse(claim.claimed_at), title: request?.title ?? "",
        });
      } else if (agent) agent.holds += 1;
    }
    this.jobs.sort((a, b) => a.since - b.since);
    const taken = new Set(this.jobs.map((job) => job.id));
    for (const topic of this.topics.values()) {
      topic.taken = this.jobs.filter((job) => job.topic === topic.name).length;
      topic.waiting = topic.requests.filter((request) => !taken.has(request.id));
      topic.waitingSince = topic.waiting.length ? Date.parse(topic.waiting[0].created_at) : Infinity;
    }
  }

  /** "limited", "blocked", "waiting" (for an answer), "working", "idle", "left" or "silent". */
  stateOf(agent, now = Date.now()) {
    if (agent.status === "done") return "left";
    if (this.isPast(agent, now)) return "silent";
    if (agent.status === "active") {
      return agent.alive === false || now - agent.seenAt > QUIET_AFTER_MS ? "idle" : "working";
    }
    return agent.status === "blocked" && agent.blocked_on ? "waiting" : agent.status;
  }

  /** Name of the agent working on a request, or "" while nobody has taken it. */
  takerOf(message) {
    const claim = !message.acked && this.liveClaims().find((c) => c.resource === `request:${message.id}`);
    return claim ? this.nameOf(claim.session_id) : "";
  }

  /** When an agent at its usage limit can go on, in the app's words. */
  resetOf(agent) {
    return agent.status === "limited" ? /\bresets? [^|]*?(?= \||$)/i.exec(agent.summary)?.[0] ?? "" : "";
  }

  isPast(agent, now = Date.now()) {
    return agent.status === "done" || now - agent.seenAt > PAST_AFTER_MS;
  }

  nameOf(id) {
    return this.agents.get(id)?.name ?? id;
  }

  targetOf(message) {
    if (message.topic) return `#${message.topic}`;
    return message.to_session ? this.nameOf(message.to_session) : "all";
  }

  /** Messages in the last minute, in words; "+" when older ones are not loaded. */
  perMinute(now = Date.now()) {
    let count = 0;
    for (let i = this.messages.length - 1; i >= 0; i--) {
      if (now - this.messages[i].at > 60_000) return words(count, "");
      count += 1;
    }
    return words(count, this.hasOlder ? "+" : "");
  }
}

const words = (count, more) => `${count}${more} message${count === 1 && !more ? "" : "s"}`;

function prepare(message) {
  message.at ??= Date.parse(message.created_at);
  if (!(message.kind in KINDS)) message.kind = "note";
}
