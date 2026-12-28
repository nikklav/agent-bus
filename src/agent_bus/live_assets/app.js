// Page wiring: event stream, side panel, selection, and history replay.

import { KINDS, MAX_MESSAGES, Model } from "/model.js";
import { TransitMap } from "/map.js";

const ROW = 58;
const PANEL_MS = 250; // side panel refresh at most four times a second
const HIDDEN_CLOSE_MS = 5000;
const REPLAY_COUNT = 150;
const REPLAY_MS = 30_000;
const VISIT_MS = 60_000;

const $ = (id) => document.getElementById(id);
const model = new Model();
const mutedKinds = new Set();
let tab = "messages";
let focus = null; // agent or topic the message list is narrowed to
let reading = null; // message open in the detail view
let showPast = false;
const visiting = new Map(); // past agent id -> until when a message keeps it on the map
let replay = null;

/** Build an element. Children become text nodes, so bus content is never markup. */
function h(tag, props = {}, ...children) {
  const el = document.createElement(tag);
  for (const [name, value] of Object.entries(props)) {
    if (name === "data") Object.assign(el.dataset, value);
    else if (name.startsWith("aria-") || name === "role") el.setAttribute(name, value);
    else el[name] = value;
  }
  el.append(...children.filter((child) => child !== null && child !== undefined && child !== ""));
  return el;
}

function ago(ms) {
  const s = Math.max(0, Math.round((Date.now() - ms) / 1000));
  if (s < 5) return "just now";
  if (s < 60) return `${s} s ago`;
  if (s < 3600) return `${Math.floor(s / 60)} min ago`;
  if (s < 86400) return `${Math.floor(s / 3600)} h ago`;
  return `${Math.floor(s / 86400)} d ago`;
}

/** How long something has lasted, in words. */
function lasting(ms) {
  const minutes = Math.floor((Date.now() - ms) / 60_000);
  if (minutes < 1) return "under 1 min";
  return minutes < 60 ? `${minutes} min` : `${Math.floor(minutes / 60)} h ${minutes % 60} min`;
}

const timeOnly = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit" });
const dayAndTime = new Intl.DateTimeFormat(undefined, { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" });
const midnight = () => new Date().setHours(0, 0, 0, 0);
let today = midnight();
const clock = (ms) => (ms ? (ms >= today ? timeOnly : dayAndTime).format(ms) : "");
const plural = (count, word) => `${count} ${word}${count === 1 ? "" : "s"}`;
const badge = (kind) => h("span", { className: "badge", data: { kind }, title: kind }, KINDS[kind]);
const stateName = (state) => (state === "limited" ? "at a usage limit" : state);
const stateLabel = (agent) => {
  const state = agent.status === "active" && agent.alive === false ? "idle (process exited)" : stateName(agent.state);
  if (!agent.blocked_on) return state;
  const job = model.jobs.find(({ id }) => id === agent.blocked_on);
  return (state === "waiting" ? `waiting for #${agent.blocked_on}` : `${state}, waits for #${agent.blocked_on}`)
    + (job ? ` (${model.nameOf(job.agent)} is on it)` : "");
};
const summaryAge = (agent) => (agent.summary_old ? `written ${ago(Date.parse(agent.summary_at))}` : "");
const jobsOf = (agent) => model.jobs.filter((job) => job.agent === agent.id);
const stopClass = (agent) =>
  `stop ${agent.past ? "past" : agent.state === "working" && jobsOf(agent).length ? "taken" : agent.state}`;

// -- virtual list ----------------------------------------------------------

/** Listbox that keeps only the visible rows in the DOM and recycles them. */
class VirtualList {
  constructor(host, onPick) {
    this.host = host;
    this.onPick = onPick;
    this.items = [];
    this.pool = [];
    this.cursor = -1;
    this.spacer = h("div", { className: "spacer" });
    host.append(this.spacer);
    host.addEventListener("scroll", () => this.draw(), { passive: true });
    host.addEventListener("click", (event) => {
      const row = event.target.closest(".row");
      if (row) this.pick(row.index);
    });
    host.addEventListener("keydown", (event) => {
      const step = { ArrowDown: 1, ArrowUp: -1, PageDown: 8, PageUp: -8 }[event.key];
      if (step) this.move(this.cursor + step);
      else if (event.key === "Home") this.move(0);
      else if (event.key === "Enter" && this.cursor >= 0) this.pick(this.cursor);
      else return;
      event.preventDefault();
    });
    new ResizeObserver(() => this.draw()).observe(host);
  }

  /** `items` newest first. `added` rows on top keep a scrolled view in place. */
  show(items, fill, added = 0) {
    this.items = items;
    this.fill = fill;
    this.spacer.style.height = `${items.length * ROW}px`;
    if (added && this.host.scrollTop > 0) this.host.scrollTop += added * ROW;
    if (added && this.cursor >= 0) this.cursor += added;
    if (this.cursor >= items.length) this.cursor = -1;
    this.draw(true);
  }

  top() {
    this.cursor = -1;
    this.host.scrollTop = 0;
  }

  move(index) {
    if (!this.items.length) return;
    this.cursor = Math.min(this.items.length - 1, Math.max(0, index));
    const y = this.cursor * ROW, { scrollTop, clientHeight } = this.host;
    if (y < scrollTop) this.host.scrollTop = y;
    else if (y + ROW > scrollTop + clientHeight) this.host.scrollTop = y + ROW - clientHeight;
    this.draw(true);
  }

  pick(index) {
    if (this.items[index]) this.onPick(this.items[index]);
  }

  draw(refill = false) {
    if (!this.fill) return;
    const first = Math.floor(this.host.scrollTop / ROW);
    const count = Math.ceil(this.host.clientHeight / ROW) + 1;
    while (this.pool.length < count) {
      const row = h("div", { className: "row", role: "option", id: `row-${this.pool.length}` });
      this.pool.push(row);
      this.spacer.append(row);
    }
    this.host.removeAttribute("aria-activedescendant");
    // Row `i` always lands in slot `i % size`, so a scroll refills only new rows.
    const size = this.pool.length;
    for (let i = first; i < first + size; i++) {
      const row = this.pool[i % size], item = this.items[i];
      row.hidden = !item;
      if (!item) { row.item = null; continue; }
      if (refill || row.item !== item || row.index !== i) {
        row.item = item;
        row.index = i;
        row.style.transform = `translateY(${i * ROW}px)`;
        row.classList.toggle("cursor", i === this.cursor);
        row.setAttribute("aria-selected", i === this.cursor);
        this.fill(row, item);
      }
      if (i === this.cursor) this.host.setAttribute("aria-activedescendant", row.id);
    }
    if (first + count >= this.items.length - 4) maybeLoadOlder();
  }
}

/** Set a row's four cells, creating them once per recycled row. */
function cells(row, lead, title, aside, text) {
  if (!row.cells) {
    row.cells = [h("i"), h("b", { dir: "auto" }), h("time"), h("span", { className: "text", dir: "auto" })];
    row.append(...row.cells);
  }
  const [mark, name, side, body] = row.cells;
  mark.className = lead.className;
  mark.textContent = lead.text ?? "";
  if (lead.kind) mark.dataset.kind = lead.kind;
  name.textContent = title;
  side.textContent = aside;
  body.textContent = text;
}

const inProgress = (message) => {
  const taker = model.takerOf(message);
  return taker && `In progress: ${taker}`;
};

function messageRow(row, message) {
  cells(row, { className: "badge", kind: message.kind, text: KINDS[message.kind] },
    `${model.nameOf(message.from_session)} → ${model.targetOf(message)}`,
    `${message.acked ? "✓ " : ""}${clock(message.at)}`,
    [inProgress(message), message.subject || message.preview].filter(Boolean).join(". "));
}

/** An agent's state, with the topics it took requests from. */
function doing(agent) {
  const topics = [...new Set(jobsOf(agent).map((job) => `#${job.topic}`))].join(", ");
  const state = stateLabel(agent);
  if (!topics) return state;
  return agent.state === "working" ? `working on ${topics}` : `${state} with ${topics} unfinished`;
}

const progressOf = (topic) => (topic.taken ? `${topic.taken} of ${topic.open} in progress` : "");

function agentRow(row, agent) {
  cells(row, { className: stopClass(agent) }, agent.name, ago(agent.seenAt),
    [`${agent.model || agent.provider}, ${doing(agent)}`, agent.summary || agent.role, summaryAge(agent)].filter(Boolean).join(". "));
}

function claimRow(row, claim) {
  const minutes = Math.max(1, Math.round((claim.expiresAt - Date.now()) / 60_000));
  cells(row, { className: "claim" }, claim.resource, `${minutes} min left`,
    [model.nameOf(claim.session_id), claim.note].filter(Boolean).join(": "));
}

const STATES = ["blocked", "limited", "working", "waiting", "idle", "silent", "left"]; // in order of interest
const audience = (who) => (who === "everyone" || who === "subscribers" ? who : `role ${who.split(",").join(" or ")}`);
const agentsIn = (path) => [...model.agents.values()].filter((a) => !a.past && a.worktree === path);

function topicRow(row, topic) {
  const symbol = topic.open > topic.taken ? "open" : "open taken";
  cells(row, topic.open ? { className: symbol, text: topic.open } : { className: "topic" }, `#${topic.name}`,
    progressOf(topic) || plural(topic.members, "agent"),
    topic.purpose || (topic.deliver ? `Delivered to ${audience(topic.deliver)}` : "No rules"));
}

function worktreeRow(row, tree) {
  const here = tree.agents.map((a) => a.name).join(", ");
  cells(row, { className: tree.agents.length ? "stop" : "stop past" }, tree.path.split("/").pop(),
    tree.exists ? tree.main ? "main checkout" : "" : "folder missing",
    `${here || "Nobody working here"}. ${tree.branch || "No branch"}`);
}

/** Topics with rules first, then the ones agents simply subscribed to. */
function allTopics() {
  const members = new Map([...model.topics.keys()].map((name) => [name, 0]));
  for (const agent of model.agents.values()) {
    if (!agent.past) for (const name of agent.topics) members.set(name, (members.get(name) ?? 0) + 1);
  }
  return [...members].map(([name, count]) => ({ name, open: 0, ...model.topics.get(name), members: count }))
    .sort((a, b) => b.open - a.open || !a.deliver - !b.deliver || a.name.localeCompare(b.name));
}

// -- side panel ------------------------------------------------------------

const list = new VirtualList($("list"), (item) => {
  if (tab === "messages") openMessage(item.id);
  else if (tab === "topics") select({ type: "topic", id: item.name });
  else if (tab === "worktrees") { if (item.agents.length) select({ type: "agent", id: item.agents[0].id }); }
  else select({ type: "agent", id: tab === "agents" ? item.id : item.session_id });
});
let shownTopId = 0;
let unseen = 0;
let panelTimer = 0;
let panelStale = false;

function matches(message, query) {
  if (mutedKinds.has(message.kind)) return false;
  if (focus?.type === "topic" && message.topic !== focus.id) return false;
  if (focus?.type === "agent" && message.from_session !== focus.id && message.to_session !== focus.id) return false;
  if (!query) return true;
  message.haystack ??= `${message.subject}\n${message.preview}\n${message.thread_id}`.toLowerCase();
  return message.haystack.includes(query)
    || model.nameOf(message.from_session).includes(query)
    || model.targetOf(message).includes(query);
}

function refreshPanel() {
  panelStale = false;
  const query = $("search").value.trim().toLowerCase();
  let items, fill, empty, added = 0;
  if (tab === "messages") {
    items = [];
    for (let i = model.messages.length - 1; i >= 0; i--) {
      if (matches(model.messages[i], query)) items.push(model.messages[i]);
    }
    while (shownTopId && added < items.length && items[added].id > shownTopId) added++;
    fill = messageRow;
    empty = model.messages.length ? "No messages match these filters." : "No messages yet.";
    if ($("list").scrollTop > 0) unseen += added;
    shownTopId = Math.max(shownTopId, items[0]?.id ?? 0);
  } else if (tab === "agents") {
    items = [...model.agents.values()]
      .filter((a) => `${a.name} ${a.provider} ${a.model} ${a.role} ${a.summary} ${a.branch}`.toLowerCase().includes(query))
      .sort((a, b) => STATES.indexOf(a.state) - STATES.indexOf(b.state) || a.name.localeCompare(b.name));
    fill = agentRow;
    empty = model.agents.size ? "No agents match." : "No agents have registered.";
  } else if (tab === "topics") {
    items = allTopics().filter((t) => `#${t.name} ${t.purpose ?? ""}`.toLowerCase().includes(query));
    fill = topicRow;
    empty = query ? "No topics match." : "No topics yet. Run agent-bus topics init to create the standard ones.";
  } else if (tab === "worktrees") {
    items = model.worktrees
      .map((w, index) => ({ ...w, main: index === 0, agents: agentsIn(w.path) }))
      .filter((w) => `${w.path} ${w.branch} ${w.agents.map((a) => a.name).join(" ")}`.toLowerCase().includes(query))
      .sort((a, b) => !a.agents.length - !b.agents.length);
    fill = worktreeRow;
    empty = query ? "No worktrees match." : "This bus is not in a git repository.";
  } else {
    items = model.liveClaims()
      .filter((c) => `${c.resource} ${c.note} ${model.nameOf(c.session_id)}`.toLowerCase().includes(query));
    fill = claimRow;
    empty = query ? "No claims match." : "No files are claimed right now.";
  }
  list.show(items, fill, added);
  $("list-empty").hidden = items.length > 0;
  $("list-empty").textContent = empty;
  showUnseen();
  showFocus();
}

function showUnseen() {
  if (tab !== "messages" || $("list").scrollTop === 0) unseen = 0;
  $("newer").hidden = !unseen;
  $("newer").textContent = plural(unseen, "new message");
}

function refreshPanelSoon() {
  panelStale = true;
  panelTimer ||= setTimeout(() => {
    panelTimer = 0;
    if (panelStale && !document.hidden) refreshPanel();
  }, PANEL_MS);
}

function resetList() {
  shownTopId = unseen = 0;
  list.top();
  refreshPanel();
}

function setTab(next) {
  tab = next;
  for (const button of document.querySelectorAll("nav button")) {
    button.setAttribute("aria-selected", button.dataset.tab === tab);
  }
  $("search").value = "";
  $("search").placeholder = `Filter ${tab}`;
  $("search").setAttribute("aria-label", `Filter ${tab}`);
  $("list").setAttribute("aria-label", tab[0].toUpperCase() + tab.slice(1));
  resetList();
}

let focusKey = "";
function showFocus() {
  const box = $("focus");
  box.hidden = !focus || tab !== "messages";
  if (box.hidden) { focusKey = ""; return; }
  const agent = focus.type === "agent" ? model.agents.get(focus.id) : null;
  const claims = agent ? model.liveClaims().filter((c) => c.session_id === agent.id && !c.topic) : [];
  const rules = agent ? null : model.topics.get(focus.id);
  const jobs = model.jobs.filter((job) => (agent ? job.agent : job.topic) === focus.id);
  const members = agent ? [] : [...model.agents.values()].filter((a) => a.topics.includes(focus.id));
  // Rebuild only on change, so links in the card stay clickable under load.
  const key = JSON.stringify([focus, agent && { ...agent, seenAt: ago(agent.seenAt), heartbeat_at: 0 }, agent && [summaryAge(agent), stateLabel(agent)],
    claims.map((c) => c.resource), members.map((a) => a.id), rules, jobs.map((j) => [j.id, lasting(j.since), model.agents.get(j.agent)?.state]),
    rules?.waiting.length && lasting(rules.waitingSince)]);
  if (key === focusKey) return;
  focusKey = key;
  const clear = h("button", { type: "button", className: "plain", onclick: () => select(null) }, "Show all messages");
  const link = (type, id, label) =>
    h("button", { type: "button", className: "plain", onclick: () => select({ type, id }) }, label);
  const open = (id, title) =>
    h("button", { type: "button", className: "plain", onclick: () => openMessage(id) }, title || `#${id}`);
  const jobLine = (job, other) => h("p", { className: "job", dir: "auto" }, h("i", { className: model.agents.has(job.agent) ? stopClass(model.agents.get(job.agent)) : "stop past" }),
    other === "topic" ? link("topic", job.topic, `#${job.topic}`) : link("agent", job.agent, model.nameOf(job.agent)),
    open(job.id, job.title), h("span", { className: "soft" }, lasting(job.since)));
  if (agent) {
    const label = stateLabel(agent);
    box.replaceChildren(
      h("div", { className: "split" }, h("h2", {}, agent.name), clear),
      h("p", { className: "soft" }, `${[agent.provider, agent.model].filter(Boolean).join(", ")}. ${
        label[0].toUpperCase()}${label.slice(1)}, seen ${ago(agent.seenAt)}.`),
      ...jobs.map((job) => jobLine(job, "topic")),
      agent.role ? h("p", { dir: "auto" }, agent.role) : "",
      agent.summary ? h("p", { dir: "auto" }, agent.summary,
        summaryAge(agent) && h("span", { className: "soft" }, ` (${summaryAge(agent)})`)) : "",
      agent.branch ? h("p", { className: "soft" }, `Branch ${agent.branch}`) : "",
      agent.worktree ? h("p", { className: "soft" }, `Worktree ${agent.worktree.split("/").pop()}`) : "",
      agent.topics.length ? h("p", { className: "tags" }, ...agent.topics.map((t) => link("topic", t, `#${t}`))) : "",
      claims.length ? h("p", {}, `Holds ${claims.map((c) => c.resource).join(", ")}`) : "",
    );
  } else {
    box.replaceChildren(
      h("div", { className: "split" }, h("h2", {}, focus.type === "topic" ? `#${focus.id}` : focus.id), clear),
      rules?.purpose ? h("p", { dir: "auto" }, rules.purpose) : "",
      rules ? h("p", { className: "soft" }, `Delivered to ${audience(rules.deliver)}. ${
        rules.post === "everyone" ? "Everyone" : `Only ${audience(rules.post)}`} may post${
        rules.max_chars ? `, up to ${rules.max_chars} characters` : ""}.`) : "",
      ...jobs.map((job) => jobLine(job, "agent")),
      ...(rules?.waiting ?? []).slice(0, 5).map((request) => h("p", { className: "job", dir: "auto" },
        h("i", { className: "stop idle" }), "Nobody yet", open(request.id, request.title),
        h("span", { className: "soft" }, lasting(Date.parse(request.created_at))))),
      rules?.waiting.length > 5
        ? h("p", { className: "soft" }, `and ${plural(rules.open - rules.taken - 5, "more request")} waiting`) : "",
      members.length
        ? h("p", { className: "tags" }, ...members.slice(0, 40).map((a) => link("agent", a.id, a.name)),
          members.length > 40 ? `and ${members.length - 40} more` : "")
        : h("p", { className: "soft" }, "Nobody here receives it."),
    );
  }
}

function select(target) {
  focus = target;
  closeMessage();
  if (target && tab !== "messages") setTab("messages");
  else resetList();
  map.setFocus(focus, null);
}

let loadingOlder = false;
async function maybeLoadOlder() {
  if (loadingOlder || tab !== "messages" || !model.hasOlder || model.messages.length >= MAX_MESSAGES) return;
  loadingOlder = true;
  const bus = model.bus;
  try {
    const response = await fetch(`/api/older?id=${model.messages[0].id}`);
    if (!response.ok) throw new Error(response.statusText);
    const page = await response.json();
    if (bus === model.bus) model.addOlder(page);
    refreshPanelSoon();
  } catch {
    // The stream status already reports a lost server; scrolling retries.
  } finally {
    loadingOlder = false;
  }
}

async function openMessage(id) {
  reading = id;
  const box = $("detail");
  const back = h("button", { type: "button", className: "back", onclick: () => { closeMessage(); $("list").focus(); } }, "Back to messages");
  let data, failure = "Could not reach the server. Start agent-bus live again, then reopen this message.";
  try {
    const response = await fetch(`/api/message?id=${id}`);
    if (response.ok) data = await response.json();
    else if (response.status === 404) failure = "This message has been pruned from the bus.";
  } catch { /* reported below */ }
  if (reading !== id) return;
  box.hidden = false;
  box.scrollTop = 0;
  if (!data) {
    box.replaceChildren(back, h("p", {}, failure));
    back.focus();
    return;
  }
  const { message, thread } = data;
  if (!(message.kind in KINDS)) message.kind = "note";
  box.replaceChildren(
    back,
    h("div", { className: "kind-line" }, badge(message.kind),
      h("span", {}, message.kind),
      h("span", { className: "soft" }, new Date(message.created_at).toLocaleString()),
      message.acked ? h("span", { className: "soft" }, "✓ acknowledged") : "",
      inProgress(message) ? h("strong", {}, inProgress(message)) : ""),
    h("h2", {}, `${model.nameOf(message.from_session)} → ${model.targetOf(message)}`),
    message.subject ? h("p", { dir: "auto" }, h("strong", {}, message.subject)) : "",
    h("pre", {}, message.body),
    message.refs.length ? h("h3", {}, "References") : "",
    message.refs.length ? h("ul", { className: "refs" }, ...message.refs.map((ref) => h("li", {}, String(ref)))) : "",
    h("h3", {}, thread.length > 1 ? `Thread, ${plural(thread.length, "message")}` : "Only message in its thread"),
    ...(thread.length > 1 ? thread.map((item) => {
      item.at = Date.parse(item.created_at);
      if (!(item.kind in KINDS)) item.kind = "note";
      const row = h("button", { type: "button", className: "row", onclick: () => openMessage(item.id) });
      if (item.id === message.id) row.setAttribute("aria-current", "true");
      messageRow(row, item);
      return row;
    }) : []),
  );
  back.focus();
  map.setFocus(focus, message);
}

function closeMessage() {
  reading = null;
  $("detail").hidden = true;
  $("detail").replaceChildren();
  map.setFocus(focus, null);
}

// -- map and header --------------------------------------------------------

const map = new TransitMap($("map"), {
  lines: $("map-lines"), flow: $("map-flow"), marks: $("map-marks"), traffic: $("map-traffic"),
}, {
  onSelect: select,
  onHover: showTooltip,
});

const short = (text) => (text.length > 60 ? `${text.slice(0, 59)}…` : text);

function showTooltip(target, node) {
  const tip = $("tooltip");
  tip.hidden = !target;
  if (!target) return;
  const agent = target.type === "agent" && model.agents.get(target.id);
  const jobs = model.jobs.filter((job) => (agent ? job.agent : job.topic) === target.id);
  const waiting = agent ? [] : model.topics.get(target.id)?.waiting ?? [];
  const line = (...parts) => h("div", { dir: "auto" }, parts.filter(Boolean).join(", "));
  tip.replaceChildren(...(agent
    ? [h("strong", {}, agent.name), `${agent.model || agent.provider}, ${stateLabel(agent)}, seen ${ago(agent.seenAt)}`,
      ...jobs.slice(0, 4).map((job) => line(`#${job.topic}: ${short(job.title) || `request ${job.id}`}`, lasting(job.since))),
      agent.summary ? h("div", { dir: "auto" }, agent.summary.slice(0, 160), summaryAge(agent) && ` (${summaryAge(agent)})`) : ""]
    : [h("strong", {}, `#${target.id}`), node.members.length ? plural(node.members.length, "subscriber") : "Nobody here receives it",
      ...jobs.slice(0, 6).map((job) => line(`${model.nameOf(job.agent)}: ${short(job.title) || `request ${job.id}`}`, lasting(job.since))),
      waiting.length ? line(`${plural(waiting.length, "request")} waiting`, `the oldest for ${lasting(Date.parse(waiting[0].created_at))}`) : ""]));
  const { offsetWidth: w, offsetHeight: t } = tip, { clientWidth, clientHeight } = $("map");
  const x = Math.min(clientWidth - w - 8, Math.max(8, node.x - w / 2));
  const y = node.y + 20 + t > clientHeight ? node.y - t - 20 : node.y + 20;
  tip.style.transform = `translate(${x}px, ${y}px)`;
}

function refreshMap() {
  const now = Date.now();
  const shown = [], topics = new Map();
  const counts = { working: 0, waiting: 0, idle: 0, blocked: 0, limited: 0 };
  for (const agent of model.agents.values()) {
    agent.past = model.isPast(agent, now);
    agent.state = model.stateOf(agent, now);
    agent.resets = model.resetOf(agent);
    if (agent.state in counts) counts[agent.state] += 1;
    if (agent.past && !showPast && !(visiting.get(agent.id) > now)) continue;
    shown.push(agent);
    for (const topic of agent.topics) {
      if (!topics.has(topic)) topics.set(topic, []);
      topics.get(topic).push(agent.id);
    }
  }
  // A request nobody receives is worth seeing, so open requests keep a topic on the map.
  for (const { name, open } of model.topics.values()) if (open && !topics.has(name)) topics.set(name, []);
  for (const { topic } of model.jobs) if (!topics.has(topic)) topics.set(topic, []);
  map.show({ agents: shown, subscriptions: topics, messages: model.messages, rules: model.topics, jobs: model.jobs });
  $("project").textContent = model.project || "agent-bus";
  $("version").textContent = model.version && `agent-bus ${model.version}`;
  document.title = model.project ? `${model.project} live` : "agent-bus live";
  $("summary").textContent = model.state === "ready"
    ? [...Object.entries(counts).filter(([, count]) => count).map(([state, count]) => `${count} ${stateName(state)}`),
      model.openRequests() && plural(model.openRequests(), "open request"),
      `${model.perMinute(now)} in the last minute`].filter(Boolean).join(", ")
    : "";
  $("replay").disabled = !model.messages.length;
  showNotice(shown.length);
}

const NOTICES = {
  missing: ["No bus in this project yet", "This map fills in as soon as an agent registers."],
  outdated: ["This bus uses an older format", "Run any agent-bus command in the project to upgrade it. This map then loads by itself."],
  unreadable: ["The bus file can't be read", "Check that .agent-bus/bus.db is a readable agent-bus ledger. This map keeps trying."],
};
let noticeKey = "";
function showNotice(shown) {
  const box = $("notice");
  const past = model.agents.size;
  let key = "";
  if (model.state in NOTICES) key = model.state;
  else if (model.state === "ready" && !shown) key = past ? `past${past}` : "missing";
  box.hidden = !key;
  if (key === noticeKey) return;
  noticeKey = key;
  if (!key) return;
  if (key.startsWith("past")) {
    box.replaceChildren(
      h("h2", {}, "No agents active in the last 2 hours"),
      h("p", {}, "New arrivals appear here on their own."),
      h("button", { type: "button", onclick: () => { showPast = true; refreshMap(); } }, `Show ${plural(past, "past agent")}`),
    );
  } else {
    const [title, text] = NOTICES[key];
    box.replaceChildren(h("h2", {}, title), h("p", {}, text),
      key === "missing" ? h("code", {}, "agent-bus register --name me --provider claude-code") : "");
  }
}

// -- replay ----------------------------------------------------------------

function toggleReplay() {
  if (replay) return stopReplay();
  const queue = model.messages.filter((m) => !mutedKinds.has(m.kind)).slice(-REPLAY_COUNT);
  if (!queue.length) return;
  // Keep the rhythm of the conversation but squeeze the long silences.
  const gaps = queue.map((m, i) => (i ? Math.sqrt(Math.max(0, m.at - queue[i - 1].at) + 1) : 0));
  const total = gaps.reduce((sum, gap) => sum + gap, 0) || 1;
  const scale = Math.min(REPLAY_MS / total, 60);
  bringBack(queue, REPLAY_MS * 1.5);
  $("replay").textContent = "Stop replay";
  replay = { index: 0 };
  const step = () => {
    const message = queue[replay.index++];
    if (!message) return stopReplay();
    map.run([message]);
    showStatus(`Replaying ${clock(message.at)}`);
    replay.timer = setTimeout(step, Math.min(1200, Math.max(30, (gaps[replay.index] ?? 40) * scale)));
  };
  replay.timer = setTimeout(step, 600);
}

/** Put the ends of these messages on the map even if they left long ago. */
function bringBack(messages, forMs) {
  let missing = false;
  for (const message of messages) {
    for (const id of [message.from_session, message.to_session]) {
      if (!model.agents.get(id)?.past) continue;
      missing ||= !visiting.has(id);
      visiting.set(id, Date.now() + forMs);
    }
  }
  if (missing) refreshMap();
}

function stopReplay() {
  if (!replay) return;
  clearTimeout(replay.timer);
  replay = null;
  $("replay").textContent = "Replay history";
  showStatus();
  for (const id of visiting.keys()) visiting.set(id, Date.now() + 4000);
}

// -- stream ----------------------------------------------------------------

let source = null;
let link = "connecting";
let retryTimer = 0;

function showStatus(text) {
  const words = {
    connecting: "Connecting",
    live: "Live",
    lost: "Server stopped. Run agent-bus live again to reconnect",
  };
  $("status").dataset.state = link;
  $("status").textContent = (link === "live" && text) || words[link];
}

function connect() {
  if (source) return;
  clearTimeout(retryTimer);
  source = new EventSource("/events");
  source.addEventListener("snapshot", (event) => {
    link = "live";
    const before = model.bus;
    model.load(JSON.parse(event.data));
    if (before !== model.bus) {
      stopReplay();
      focus = null;
      closeMessage();
    }
    if (!replay) showStatus();
    refreshMap();
    refreshPanelSoon();
  });
  source.addEventListener("changes", (event) => {
    const changes = JSON.parse(event.data);
    const { added, finished, woken } = model.apply(changes);
    if (changes.agents || changes.removed || changes.claims || changes.topics || woken) refreshMap();
    const shown = mutedKinds.size ? added.filter((m) => !mutedKinds.has(m.kind)) : added;
    bringBack(shown, VISIT_MS);
    map.run(shown);
    map.finish(finished);
    refreshPanelSoon();
  });
  source.onerror = () => {
    if (link !== "lost") {
      link = "lost";
      showStatus();
    }
    // The browser retries dropped connections itself, but not refused requests.
    if (source?.readyState === EventSource.CLOSED) {
      disconnect();
      retryTimer = setTimeout(connect, 2000);
    }
  };
}

function disconnect() {
  source?.close();
  source = null;
}

// A hidden tab stops drawing at once and soon drops its stream, which lets the
// server go idle; coming back loads a snapshot of whatever it missed.
let hiddenTimer = 0;
document.addEventListener("visibilitychange", () => {
  clearTimeout(hiddenTimer);
  if (document.hidden) {
    stopReplay();
    map.clearTraffic();
    hiddenTimer = setTimeout(() => { clearTimeout(retryTimer); disconnect(); }, HIDDEN_CLOSE_MS);
  } else {
    connect();
    refreshMap();
    refreshPanel();
  }
});

setInterval(() => {
  if (document.hidden) return;
  today = midnight();
  model.countClaims();
  for (const [id, until] of visiting) if (until < Date.now()) visiting.delete(id);
  refreshMap();
  refreshPanel();
}, 5000);

// -- controls --------------------------------------------------------------

for (const [kind] of Object.entries(KINDS)) {
  $("kinds").append(h("button", {
    type: "button",
    "aria-pressed": "true",
    onclick: (event) => {
      if (!mutedKinds.delete(kind)) mutedKinds.add(kind);
      event.currentTarget.setAttribute("aria-pressed", !mutedKinds.has(kind));
      resetList();
    },
  }, badge(kind), kind));
}
for (const button of document.querySelectorAll("nav button")) {
  button.onclick = () => { closeMessage(); setTab(button.dataset.tab); };
}
$("search").oninput = resetList;
$("newer").onclick = () => { list.top(); unseen = 0; refreshPanel(); };
$("list").addEventListener("scroll", () => { if (unseen) showUnseen(); }, { passive: true });
$("replay").onclick = toggleReplay;
document.addEventListener("keydown", (event) => {
  if (event.key !== "Escape") return;
  if (reading) { closeMessage(); $("list").focus(); }
  else if (focus) select(null);
});

showStatus();
if (!document.hidden) connect();
