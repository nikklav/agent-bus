// Canvas transit map. Agents are stops on a loop line, topics are interchanges
// inside it, and messages are vehicles that run between them.
//
// Two layers keep frames cheap: `base` (line, stops, labels, worn routes) is
// repainted only when it changes, `traffic` (vehicles, flashes) every frame.
// Frames are requested only while something moves; a quiet map draws nothing.

import { KINDS } from "/model.js";

const MAX_STOPS = 300;
const MAX_TOPICS = 14;
const MAX_VEHICLES = 240;
const MAX_FLASHES = 240;
const MAX_WAVES = 4;
const MAX_FANOUT = 40;
const MAX_WORN_ROUTES = 50;
const WORN_FROM_LAST = 500;
const BASE_REPAINT_MS = 1000; // for traffic-driven changes; layout repaints at once
const TAIL = 90;
const TOPIC_WIDTH = 125; // px between topics that keep their labels apart
const TOPIC_HEIGHT = 60;
const MODEL_ROOM = 40; // px between stops needed for a second label line
const FLASH_MS = 900;
const WAVE_MS = 1700;
const STILL_MS = 1400; // how long a route stays lit with reduced motion
const FONT = '"Avenir Next", Avenir, "Segoe UI Variable", "Segoe UI", "Noto Sans", system-ui, sans-serif';

const clamp = (value, low, high) => Math.min(high, Math.max(low, value));
const ease = (t) => (t < 0.5 ? 2 * t * t : 1 - (2 - 2 * t) ** 2 / 2);

export class TransitMap {
  constructor(host, base, traffic, { onSelect, onHover }) {
    this.host = host;
    this.baseCanvas = base;
    this.trafficCanvas = traffic;
    this.base = base.getContext("2d");
    this.traffic = traffic.getContext("2d");
    this.onSelect = onSelect;
    this.onHover = onHover;
    this.stops = new Map();
    this.order = [];
    this.zones = [];
    this.topics = new Map();
    this.rules = new Map(); // topic name -> its rules and unanswered requests
    this.hiddenTopics = 0;
    this.worn = [];
    this.routes = new Map();
    this.vehicles = [];
    this.flashes = [];
    this.waves = [];
    this.selected = null; // {type: "agent" | "topic", id}
    this.hovered = null;
    this.tracked = null; // message whose route stays lit
    this.frame = 0;
    this.baseDirty = true;
    this.baseTimer = 0;
    this.settling = false;
    this.reduced = matchMedia("(prefers-reduced-motion: reduce)");
    this.dark = matchMedia("(prefers-color-scheme: dark)");
    this.dark.addEventListener("change", () => this.#readTheme());
    this.#readTheme();
    new ResizeObserver(() => this.#resize()).observe(host);
    host.addEventListener("pointermove", (event) => this.#point(event));
    host.addEventListener("pointerleave", () => this.#hover(null));
    traffic.addEventListener("click", (event) => onSelect(this.#hit(event)));
  }

  // -- state in ------------------------------------------------------------

  /** Set which agents and topics are on the map. */
  setAgents(agents, subscriptions, messages, rules) {
    const shown = agents.length > MAX_STOPS
      ? [...agents].sort((a, b) => b.seenAt - a.seenAt).slice(0, MAX_STOPS)
      : [...agents];
    shown.sort((a, b) => a.provider.localeCompare(b.provider)
      || a.created_at.localeCompare(b.created_at) || a.name.localeCompare(b.name));
    const signature = shown.map((agent) => agent.id).join();
    if (signature !== this.signature) {
      this.signature = signature;
      this.#arrange(shown);
      for (const agent of shown) this.stops.get(agent.id).agent = agent;
      if (this.width) this.#shapeLoop();
    }
    for (const agent of shown) this.stops.get(agent.id).agent = agent;
    this.messages = messages;
    this.rules = rules;
    this.#setTopics(subscriptions);
    this.#paintBaseSoon();
  }

  setFocus(selected, tracked) {
    this.selected = selected;
    this.tracked = tracked;
    this.#request();
  }

  /** Send new messages through the map, batched so a burst stays bounded. */
  run(messages) {
    if (!messages.length || document.hidden || !this.width) return;
    const now = performance.now();
    const groups = new Map();
    for (const message of messages) {
      const target = message.topic ? `#${message.topic}` : message.to_session ?? "*";
      const key = `${message.from_session}|${target}|${message.kind}`;
      const group = groups.get(key);
      if (group) group.count += 1;
      else groups.set(key, { message, target, count: 1 });
    }
    let index = 0;
    for (const { message, target, count } of groups.values()) {
      const start = now + (index++ / groups.size) * 100;
      const from = message.from_session;
      this.#flash(from, message.kind, start);
      if (target === "*") this.#wave(from, message.kind, start);
      else if (message.topic) this.#runTopic(message, start, count);
      else this.#vehicle(from, target, message.kind, start, count);
    }
    this.#paintBaseSoon(BASE_REPAINT_MS);
    this.#request();
  }

  clearTraffic() {
    this.vehicles.length = this.flashes.length = this.waves.length = 0;
    this.#request();
  }

  // -- layout --------------------------------------------------------------

  #resize() {
    const { width, height } = this.host.getBoundingClientRect();
    if (!width || !height) return;
    const scale = Math.min(devicePixelRatio || 1, 2);
    this.width = width;
    this.height = height;
    for (const canvas of [this.baseCanvas, this.trafficCanvas]) {
      canvas.width = Math.round(width * scale);
      canvas.height = Math.round(height * scale);
      canvas.getContext("2d").setTransform(scale, 0, 0, scale, 0, 0);
    }
    this.scale = scale;
    this.#makeSprites();
    this.#shapeLoop();
    this.#place(true);
    this.#paintBaseSoon();
  }

  /** Trace the loop clockwise from its top-left straight, with even samples. */
  #shapeLoop() {
    // Leave room for the longest label, upright at the sides, slanted elsewhere.
    this.base.font = `500 14px ${FONT}`;
    let longest = 60;
    for (const { agent } of this.stops.values()) {
      if (agent) longest = Math.max(longest, this.base.measureText(agent.name).width);
    }
    const sideways = clamp(longest + 34, 40, this.width * 0.2);
    const upright = clamp(longest * Math.SQRT1_2 + 34, 40, this.height * 0.17);
    this.labelRoom = [sideways - 28, (upright - 26) * Math.SQRT2];
    const x0 = sideways, x1 = this.width - sideways;
    const y0 = upright, y1 = this.height - upright;
    const r = Math.min(x1 - x0, y1 - y0) * 0.32;
    const across = x1 - x0 - 2 * r, down = y1 - y0 - 2 * r, bend = (Math.PI / 2) * r;
    const parts = [
      [across, (d) => [x0 + r + d, y0, 0, -1]],
      [bend, (d) => corner(x1 - r, y0 + r, r, -Math.PI / 2 + d / r)],
      [down, (d) => [x1, y0 + r + d, 1, 0]],
      [bend, (d) => corner(x1 - r, y1 - r, r, d / r)],
      [across, (d) => [x1 - r - d, y1, 0, 1]],
      [bend, (d) => corner(x0 + r, y1 - r, r, Math.PI / 2 + d / r)],
      [down, (d) => [x0, y1 - r - d, -1, 0]],
      [bend, (d) => corner(x0 + r, y0 + r, r, Math.PI + d / r)],
    ];
    this.loopLength = 2 * across + 2 * down + 4 * bend;
    this.loopAt = (distance) => {
      let rest = ((distance % this.loopLength) + this.loopLength) % this.loopLength;
      for (const [length, at] of parts) {
        if (rest <= length) return at(rest);
        rest -= length;
      }
      return parts[0][1](0);
    };
    this.bounds = { x0, x1, y0, y1 };
  }

  /** Give each agent a target on the loop, grouped into provider zones. */
  #arrange(agents) {
    const zones = [];
    for (const agent of agents) {
      if (zones.at(-1)?.provider !== agent.provider) zones.push({ provider: agent.provider, ids: [] });
      zones.at(-1).ids.push(agent.id);
    }
    // One empty slot between zones, so the grouping reads without colour.
    const gap = zones.length > 1 ? 1 : 0;
    const slots = agents.length + gap * zones.length;
    this.slots = Math.max(slots, 1);
    this.zones = zones;
    this.order = agents.map((agent) => agent.id);
    const keep = new Set(this.order);
    for (const id of this.stops.keys()) if (!keep.has(id)) this.stops.delete(id);
    let slot = 0.5;
    for (const zone of zones) {
      zone.start = slot / this.slots;
      for (const id of zone.ids) {
        const target = slot / this.slots;
        const stop = this.stops.get(id);
        if (stop) stop.target = target;
        else this.stops.set(id, { id, at: target, target, size: 0 });
        slot += 1;
      }
      zone.end = (slot - 1) / this.slots;
      slot += gap;
    }
    this.settling = true;
    this.#request();
  }

  /** Move stops toward their targets; returns whether any is still moving. */
  #place(jump) {
    if (!this.width) return false;
    let moving = false;
    for (const stop of this.stops.values()) {
      const distance = stop.target - stop.at;
      if (jump || Math.abs(distance) < 0.0004) stop.at = stop.target;
      else { stop.at += distance * 0.18; moving = true; }
      if (jump || stop.size > 0.98) stop.size = 1;
      else { stop.size += (1 - stop.size) * 0.18; moving = true; }
      [stop.x, stop.y, stop.nx, stop.ny] = this.loopAt(stop.at * this.loopLength);
    }
    this.pitch = this.loopLength / this.slots;
    this.radius = clamp(this.pitch * 0.36, 2.5, 9);
    this.#placeTopics();
    this.routes.clear();
    return moving;
  }

  #setTopics(subscriptions) {
    // A topic is on the map while an agent on it subscribes; the Topics tab lists the rest.
    // Topics with rules are the bus's fixed structure, so they rank first.
    const score = new Map([...subscriptions].map(([name, members]) =>
      [name, (this.rules.has(name) ? 1e6 : 0) + members.length * 0.01]));
    for (const { topic } of this.messages.slice(-WORN_FROM_LAST)) {
      if (score.has(topic)) score.set(topic, score.get(topic) + 1);
    }
    // Topics already on the map win ties, so interchanges do not hop around.
    const ranked = [...score.keys()].sort((a, b) =>
      score.get(b) * (this.topics.has(b) ? 1.5 : 1) - score.get(a) * (this.topics.has(a) ? 1.5 : 1));
    const chosen = new Set(ranked.slice(0, MAX_TOPICS));
    this.hiddenTopics = ranked.length - chosen.size;
    let changed = false;
    for (const name of this.topics.keys()) {
      if (!chosen.has(name)) { this.topics.delete(name); changed = true; }
    }
    for (const name of chosen) {
      if (!this.topics.has(name)) { this.topics.set(name, { id: name, nx: 0, ny: 0 }); changed = true; }
      this.topics.get(name).members = subscriptions.get(name);
    }
    if (changed && this.width) {
      this.#placeTopics();
      this.routes.clear();
    }
  }

  #placeTopics() {
    const count = this.topics.size;
    if (!count || !this.bounds) return;
    const { x0, x1, y0, y1 } = this.bounds;
    const width = (x1 - x0) * 0.62, height = (y1 - y0) * 0.5;
    // As square as the map allows, unless labels would run into each other.
    const square = Math.ceil(Math.sqrt((count * width) / height / 1.6));
    const fewest = Math.ceil(count / Math.max(1, Math.floor(height / TOPIC_HEIGHT)));
    const columns = clamp(Math.min(square, Math.floor(width / TOPIC_WIDTH)), fewest, count);
    this.topicRoom = width / columns - 10;
    const rows = Math.ceil(count / columns);
    let index = 0;
    for (const topic of this.topics.values()) {
      const row = Math.floor(index / columns);
      const inRow = row === rows - 1 ? count - row * columns : columns;
      const column = index % columns;
      topic.x = (x0 + x1) / 2 + ((column + 0.5) / inRow - 0.5) * width;
      topic.y = (y0 + y1) / 2 + ((row + 0.5) / rows - 0.5) * height;
      index += 1;
    }
  }

  #node(key) {
    return key[0] === "#" ? this.topics.get(key.slice(1)) : this.stops.get(key);
  }

  /** Route between two nodes: straight off the line, then one 45° diagonal. */
  #route(from, to) {
    const reversed = from > to;
    const key = reversed ? `${to}|${from}` : `${from}|${to}`;
    let route = this.routes.get(key);
    if (!route) {
      const a = this.#node(reversed ? to : from), b = this.#node(reversed ? from : to);
      if (!a || !b || a === b) return null;
      if (this.routes.size > 3000) this.routes.clear();
      route = trace(a, b, this.bounds, hash(key));
      this.routes.set(key, route);
    }
    return { route, reversed };
  }

  // -- traffic -------------------------------------------------------------

  #vehicle(from, to, kind, start, count = 1, small = false) {
    const node = this.#node(to);
    if (!node) return 0;
    const path = this.#node(from) && this.#route(from, to);
    const length = path?.route.length ?? 0;
    const duration = this.reduced.matches ? STILL_MS : clamp(length * 1.7, 650, 1500);
    if (path && this.vehicles.length < (small ? MAX_VEHICLES / 2 : MAX_VEHICLES)) {
      this.vehicles.push({ from, to, kind, start, duration, count, small });
    }
    this.#flash(to, kind, start + (this.reduced.matches ? 0 : duration));
    return duration;
  }

  #runTopic(message, start, count) {
    const topic = this.topics.get(message.topic);
    if (!topic) return;
    const travel = this.#vehicle(message.from_session, `#${message.topic}`, message.kind, start, count);
    const arrive = start + (this.reduced.matches ? 0 : travel);
    // Fan-outs from one topic overlap heavily in a burst; one at a time is enough.
    if (arrive < (topic.busyUntil ?? 0)) return;
    topic.busyUntil = arrive + 400;
    let sent = 0;
    for (const id of topic.members) {
      if (id === message.from_session || !this.stops.has(id)) continue;
      if (++sent > MAX_FANOUT) break;
      this.#vehicle(`#${message.topic}`, id, message.kind, arrive, 1, true);
    }
  }

  #flash(id, kind, start) {
    if (this.flashes.length < MAX_FLASHES) this.flashes.push({ id, kind, start });
  }

  #wave(from, kind, start) {
    if (this.waves.length < MAX_WAVES && this.stops.has(from)) this.waves.push({ from, kind, start });
  }

  // -- painting ------------------------------------------------------------

  #paintBaseSoon(delay = 0) {
    if (!delay) {
      this.baseDirty = true;
      this.#request();
    } else if (!this.baseTimer) {
      this.baseTimer = setTimeout(() => {
        this.baseTimer = 0;
        this.baseDirty = true;
        this.#request();
      }, delay);
    }
  }

  #request() {
    if (!this.frame && !document.hidden && this.width) {
      this.frame = requestAnimationFrame((now) => this.#paint(now));
    }
  }

  #paint(now) {
    this.frame = 0;
    if (this.settling) {
      this.settling = this.#place(this.reduced.matches);
      this.baseDirty = true;
    }
    if (this.baseDirty) {
      this.baseDirty = false;
      this.#paintBase();
    }
    const busy = this.#paintTraffic(now);
    if (busy && this.reduced.matches && !this.settling) {
      // Nothing moves; wake up only to switch the lit routes off again.
      clearTimeout(this.stillTimer);
      this.stillTimer = setTimeout(() => this.#request(), 250);
    } else if (busy || this.settling) {
      this.#request();
    }
  }

  #paintBase() {
    const g = this.base, { x0, x1, y0, y1 } = this.bounds, c = this.colors;
    g.clearRect(0, 0, this.width, this.height);
    if (!this.stops.size) return;
    g.lineJoin = g.lineCap = "round";

    // Worn routes: the more two nodes talked recently, the heavier their line.
    const trips = new Map();
    for (const message of this.messages.slice(-WORN_FROM_LAST)) {
      const to = message.topic ? `#${message.topic}` : message.to_session;
      if (!to) continue;
      const from = message.from_session;
      const key = from < to ? `${from}|${to}` : `${to}|${from}`;
      trips.set(key, (trips.get(key) ?? 0) + 1);
    }
    g.strokeStyle = c.rule;
    for (const [key, count] of [...trips].sort((a, b) => b[1] - a[1]).slice(0, MAX_WORN_ROUTES)) {
      const [from, to] = key.split("|");
      const path = this.#route(from, to);
      if (!path) continue;
      g.lineWidth = Math.min(1 + Math.log2(count + 1), 6);
      g.stroke(path.route.path);
    }

    // The loop line.
    g.strokeStyle = c.loop;
    g.lineWidth = clamp(this.radius * 0.9, 3.5, 7);
    g.beginPath();
    for (let d = 0; d <= this.loopLength; d += 6) {
      const [x, y] = this.loopAt(d);
      d ? g.lineTo(x, y) : g.moveTo(x, y);
    }
    g.closePath();
    g.stroke();

    this.#paintZones(g);
    this.#paintTopics(g);
    for (const stop of this.stops.values()) this.#paintStop(g, stop);
    this.#paintLabels(g);
    if (this.hiddenTopics > 0) {
      g.font = `500 13px ${FONT}`;
      g.fillStyle = c.inkSoft;
      g.textAlign = "center";
      g.fillText(`${this.hiddenTopics} quieter topics not shown`, (x0 + x1) / 2, y1 - 26 - (y1 - y0) * 0.06);
    }
  }

  #paintZones(g) {
    g.font = `600 14px ${FONT}`;
    g.textBaseline = "middle";
    for (const zone of this.zones) {
      const middle = ((zone.start + zone.end) / 2) * this.loopLength;
      if ((zone.end - zone.start) * this.loopLength + this.pitch < 34) continue;
      const [x, y, nx, ny] = this.loopAt(middle);
      const inset = 22 + this.radius;
      g.textAlign = nx > 0.5 ? "right" : nx < -0.5 ? "left" : "center";
      this.#halo(g, fit(g, zone.provider, 170), x - nx * inset, y - ny * inset, this.colors.inkSoft);
    }
  }

  #paintTopics(g) {
    g.font = `600 14px ${FONT}`;
    g.textAlign = "center";
    g.textBaseline = "middle";
    for (const topic of this.topics.values()) {
      const { open = 0, taken = 0, progress = "" } = this.rules.get(topic.id) ?? {};
      // Filled while a request waits for someone, hollow once all are in progress.
      const waiting = open > taken;
      g.fillStyle = waiting ? this.colors.request : this.colors.raised;
      g.strokeStyle = open ? this.colors.request : this.colors.ink;
      g.lineWidth = 3.5;
      g.beginPath();
      g.roundRect(topic.x - 15, topic.y - 8, 30, 16, 8);
      g.fill();
      g.stroke();
      if (open) {
        g.fillStyle = waiting ? this.onKind : this.colors.ink;
        g.fillText(open > 99 ? "99" : open, topic.x, topic.y + 1);
      }
      this.#halo(g, fit(g, `#${topic.id}`, this.topicRoom), topic.x, topic.y + 22, this.colors.ink);
      if (!progress) continue;
      g.font = `500 12px ${FONT}`;
      this.#halo(g, fit(g, progress, this.topicRoom), topic.x, topic.y + 38, this.colors.inkSoft);
      g.font = `600 14px ${FONT}`;
    }
  }

  #paintStop(g, stop) {
    const c = this.colors, { agent } = stop;
    const past = agent.past, status = agent.status;
    const r = this.radius * stop.size;
    g.beginPath();
    if (past) {
      g.arc(stop.x, stop.y, Math.max(r * 0.55, 2.5), 0, 7);
      g.fillStyle = c.quiet;
      g.strokeStyle = c.land;
      g.lineWidth = 1.5;
      g.fill();
      g.stroke();
      return;
    }
    const blocked = status === "blocked", idle = status === "idle";
    g.arc(stop.x, stop.y, idle ? r * 0.85 : r, 0, 7);
    g.fillStyle = idle ? c.land : c.raised;
    g.strokeStyle = blocked ? c.blocker : idle ? c.inkSoft : c.ink;
    g.lineWidth = clamp(r * (idle ? 0.28 : 0.45), 1, 4);
    g.fill();
    g.stroke();
    if (blocked) {
      g.beginPath();
      g.moveTo(stop.x - r * 0.8, stop.y);
      g.lineTo(stop.x + r * 0.8, stop.y);
      g.stroke();
    }
    if (agent.holds) {
      const out = r + 6, half = clamp(r * 0.4, 1.5, 3);
      g.fillStyle = c.ink;
      g.fillRect(stop.x + stop.nx * out - half, stop.y + stop.ny * out - half, half * 2, half * 2);
    }
  }

  /** Label every stop when they fit, otherwise only the latest speakers. */
  #paintLabels(g) {
    const room = this.pitch;
    g.font = `500 ${room >= 26 ? 14 : 12}px ${FONT}`;
    g.textBaseline = "middle";
    // Rotated labels need about 17px between baselines, upright ones need 14px.
    const every = Math.ceil(17 / room);
    if (every <= 1) {
      for (const stop of this.stops.values()) this.#label(g, stop, room);
      return;
    }
    const index = new Map(this.order.map((id, i) => [id, i]));
    const taken = new Set();
    const candidates = this.messages.slice(-200).map((m) => m.from_session).reverse();
    for (const id of new Set(candidates)) {
      const at = index.get(id);
      if (at === undefined) continue;
      let free = true;
      for (let k = 1 - every; k < every; k++) if (taken.has(at + k)) free = false;
      if (!free) continue;
      taken.add(at);
      this.#label(g, this.stops.get(id), room);
    }
  }

  #label(g, stop, room, color) {
    const { agent, nx, ny } = stop;
    const slanted = Math.abs(nx) <= 0.6 && !(room > 110 && Math.abs(nx) < 0.2);
    const model = room >= MODEL_ROOM && !agent.past ? agent.model.replace(/^claude-/, "") : "";
    const out = this.radius + (agent.holds ? 15 : slanted ? 12 : 8) + (model && slanted ? 5 : 0);
    const x = stop.x + nx * out, y = stop.y + ny * out;
    // The second line of a slanted label starts closer to the edge of the map.
    const width = slanted ? this.labelRoom[1] - (model ? 22 : 0) : this.labelRoom[0];
    const name = fit(g, agent.name, width);
    const fill = color ?? (agent.past ? this.colors.inkSoft : this.colors.ink);
    if (Math.abs(nx) > 0.6) {
      g.textAlign = nx > 0 ? "left" : "right";
      this.#nameAndModel(g, name, model, width, x, model ? y - 7 : y, fill);
    } else if (!slanted) {
      g.textAlign = "center";
      this.#nameAndModel(g, name, model, width, x, y + ny * 6 - (model && ny < 0 ? 15 : 0), fill);
    } else {
      g.save();
      g.translate(x, y);
      // Lean away from the loop, so labels fan out around the left corners too.
      const left = nx < -0.25;
      g.rotate(ny < 0 !== left ? -Math.PI / 4 : Math.PI / 4);
      g.textAlign = left ? "right" : "left";
      this.#nameAndModel(g, name, model, width, 0, model ? -7 : 0, fill);
      g.restore();
    }
  }

  #nameAndModel(g, name, model, width, x, y, fill) {
    this.#halo(g, name, x, y, fill);
    if (!model) return;
    const { font } = g;
    g.font = `500 12px ${FONT}`;
    this.#halo(g, fit(g, model, width), x, y + 15, this.colors.inkSoft);
    g.font = font;
  }

  #halo(g, text, x, y, fill) {
    g.lineWidth = 4;
    g.lineJoin = "round";
    g.strokeStyle = this.colors.land;
    g.strokeText(text, x, y);
    g.fillStyle = fill;
    g.fillText(text, x, y);
  }

  /** Paint one frame of traffic; returns whether anything is still under way. */
  #paintTraffic(now) {
    const g = this.traffic;
    g.clearRect(0, 0, this.width, this.height);
    g.lineCap = g.lineJoin = "round";
    this.vehicles = this.vehicles.filter((v) => now < v.start + v.duration);
    this.flashes = this.flashes.filter((f) => now < f.start + FLASH_MS);
    this.waves = this.waves.filter((w) => now < w.start + WAVE_MS);
    const still = this.reduced.matches;

    this.#paintFocus(g);
    this.#paintWaves(g, now, still);

    // Tails are batched into one stroke per kind and size.
    const batches = new Map();
    const heads = [];
    for (const vehicle of this.vehicles) {
      if (now < vehicle.start) continue;
      const path = this.#route(vehicle.from, vehicle.to);
      if (!path) continue;
      const key = vehicle.small ? `${vehicle.kind}.` : vehicle.kind;
      if (!batches.has(key)) batches.set(key, new Path2D());
      if (still) {
        batches.get(key).addPath(path.route.path);
        continue;
      }
      const { route, reversed } = path;
      const done = ease((now - vehicle.start) / vehicle.duration) * route.length;
      const tail = Math.max(0, done - (vehicle.small ? TAIL / 2 : TAIL));
      heads.push(vehicle, follow(batches.get(key), route, reversed, tail, done));
    }
    for (const [key, path] of batches) {
      const small = key.endsWith(".");
      g.strokeStyle = this.colors[small ? key.slice(0, -1) : key];
      g.lineWidth = small ? 2 : 4;
      g.stroke(path);
    }
    for (let i = 0; i < heads.length; i += 2) {
      const vehicle = heads[i], [x, y] = heads[i + 1];
      if (vehicle.small) {
        g.fillStyle = this.colors[vehicle.kind];
        g.fillRect(x - 2.5, y - 2.5, 5, 5);
      } else {
        const size = 22 + Math.min(Math.log2(vehicle.count) * 4, 14);
        g.drawImage(this.sprites[vehicle.kind], x - size / 2, y - size / 2, size, size);
      }
    }

    for (const flash of this.flashes) {
      const t = (now - flash.start) / FLASH_MS;
      const node = t >= 0 && this.#node(flash.id);
      if (!node) continue;
      g.globalAlpha = still ? 1 : 1 - t;
      g.strokeStyle = this.colors[flash.kind];
      g.lineWidth = 3;
      g.beginPath();
      g.arc(node.x, node.y, this.radius + 3 + (still ? 3 : t * 12), 0, 7);
      g.stroke();
    }
    g.globalAlpha = 1;
    return this.vehicles.length + this.flashes.length + this.waves.length > 0;
  }

  #paintWaves(g, now, still) {
    for (const wave of this.waves) {
      const origin = this.stops.get(wave.from);
      if (!origin || now < wave.start) continue;
      const t = still ? 1 : (now - wave.start) / WAVE_MS;
      const reach = Math.min(ease(Math.min(t * 1.25, 1)), 1) * (this.loopLength / 2);
      const center = origin.at * this.loopLength;
      g.globalAlpha = still ? 1 : clamp((1 - t) * 4, 0, 1);
      g.strokeStyle = this.colors[wave.kind];
      g.lineWidth = clamp(this.radius * 0.9, 3.5, 7);
      g.beginPath();
      for (let d = -reach; d < reach; d += 8) {
        const [x, y] = this.loopAt(center + d);
        d === -reach ? g.moveTo(x, y) : g.lineTo(x, y);
      }
      g.stroke();
      if (!still && t < 0.8) {
        for (const side of [-reach, reach]) {
          const [x, y] = this.loopAt(center + side);
          g.drawImage(this.sprites[wave.kind], x - 13, y - 13, 26, 26);
        }
      }
      g.globalAlpha = 1;
    }
  }

  /** Light up the routes of whatever is hovered, selected, or being read. */
  #paintFocus(g) {
    const c = this.colors;
    if (this.tracked) {
      const { from_session: from, to_session: to, topic, kind } = this.tracked;
      const path = (topic || to) && this.#route(from, topic ? `#${topic}` : to);
      if (path) {
        g.strokeStyle = c[kind];
        g.lineWidth = 5;
        g.stroke(path.route.path);
      }
      for (const id of [from, to]) if (this.stops.has(id)) this.#ring(g, this.stops.get(id));
    }
    for (const focus of new Set([this.selected, this.hovered])) {
      if (!focus) continue;
      const key = focus.type === "topic" ? `#${focus.id}` : focus.id;
      const node = this.#node(key);
      if (!node) continue;
      const others = new Set();
      if (focus.type === "topic") {
        node.members.forEach((id) => others.add(id));
      } else {
        for (const message of this.messages.slice(-WORN_FROM_LAST)) {
          const to = message.topic ? `#${message.topic}` : message.to_session;
          if (message.from_session === key && to) others.add(to);
          else if (to === key) others.add(message.from_session);
        }
      }
      g.strokeStyle = c.inkSoft;
      g.lineWidth = 2;
      g.beginPath();
      let drawn = 0;
      for (const other of others) {
        const path = this.#route(key, other);
        if (path && ++drawn <= MAX_WORN_ROUTES) g.stroke(path.route.path);
      }
      this.#ring(g, node, focus.type === "topic");
    }
  }

  #ring(g, node, isTopic = false) {
    g.strokeStyle = this.colors.ink;
    g.lineWidth = 3;
    g.beginPath();
    if (isTopic) g.roundRect(node.x - 21, node.y - 14, 42, 28, 14);
    else g.arc(node.x, node.y, this.radius + 7, 0, 7);
    g.stroke();
    if (!isTopic && this.pitch < 17) {
      g.font = `600 13px ${FONT}`;
      g.textBaseline = "middle";
      this.#label(g, node, this.pitch, this.colors.ink);
    }
  }

  // -- theme, sprites, pointer ---------------------------------------------

  #readTheme() {
    const css = getComputedStyle(document.documentElement);
    const read = (name) => css.getPropertyValue(`--${name}`).trim();
    this.colors = { inkSoft: read("ink-soft") };
    for (const name of ["land", "raised", "ink", "rule", "quiet", "loop", ...Object.keys(KINDS)]) {
      this.colors[name] = read(name);
    }
    this.onKind = read("on-kind");
    this.onDecision = read("on-decision");
    if (this.width) {
      this.#makeSprites();
      this.#paintBaseSoon();
    }
  }

  #makeSprites() {
    this.sprites = {};
    const size = 36 * this.scale;
    for (const [kind, letter] of Object.entries(KINDS)) {
      const sprite = document.createElement("canvas");
      sprite.width = sprite.height = size;
      const g = sprite.getContext("2d");
      g.fillStyle = this.colors.land;
      g.arc(size / 2, size / 2, size / 2, 0, 7);
      g.fill();
      g.beginPath();
      g.fillStyle = this.colors[kind];
      g.arc(size / 2, size / 2, size * 0.43, 0, 7);
      g.fill();
      g.fillStyle = kind === "decision" ? this.onDecision : this.onKind;
      g.font = `700 ${size * 0.52}px ${FONT}`;
      g.textAlign = "center";
      g.textBaseline = "alphabetic";
      const box = g.measureText(letter);
      g.fillText(letter, size / 2, size / 2 + (box.actualBoundingBoxAscent - box.actualBoundingBoxDescent) / 2);
      this.sprites[kind] = sprite;
    }
  }

  #hit(event) {
    const box = this.host.getBoundingClientRect();
    const x = event.clientX - box.left, y = event.clientY - box.top;
    for (const topic of this.topics.values()) {
      if (this.stops.size && Math.abs(topic.x - x) < 30 && Math.abs(topic.y + 6 - y) < 24) {
        return { type: "topic", id: topic.id };
      }
    }
    let best = null, nearest = Math.max(14, this.radius + 6);
    for (const stop of this.stops.values()) {
      const distance = Math.hypot(stop.x - x, stop.y - y);
      if (distance < nearest) { nearest = distance; best = { type: "agent", id: stop.id }; }
    }
    return best;
  }

  #point(event) {
    this.#hover(event.target === this.trafficCanvas ? this.#hit(event) : null);
  }

  #hover(target) {
    if (target?.id === this.hovered?.id && target?.type === this.hovered?.type) return;
    this.hovered = target;
    this.trafficCanvas.style.cursor = target ? "pointer" : "";
    const node = target && (target.type === "topic" ? this.topics : this.stops).get(target.id);
    this.onHover(target, node);
    this.#request();
  }
}

function corner(cx, cy, r, angle) {
  const nx = Math.cos(angle), ny = Math.sin(angle);
  return [cx + nx * r, cy + ny * r, nx, ny];
}

/** Shorten text to a pixel width, keeping the end that tells siblings apart. */
function fit(g, text, width) {
  if (g.measureText(text).width <= width) return text;
  const cut = (length) => `${text.slice(0, Math.ceil(length / 2))}…${text.slice(-Math.floor(length / 2))}`;
  let length = text.length - 1;
  while (length > 4 && g.measureText(cut(length)).width > width) length--;
  return cut(length);
}

function hash(text) {
  let h = 0;
  for (let i = 0; i < text.length; i++) h = (h * 31 + text.charCodeAt(i)) | 0;
  return h >>> 0;
}

/** Build an octilinear route with rounded bends, sampled for cheap lookups. */
function trace(a, b, bounds, seed) {
  const reach = Math.min(bounds.x1 - bounds.x0, bounds.y1 - bounds.y0);
  // Spread parallel routes over a few tracks instead of stacking them.
  const inset = reach * (0.08 + (seed % 7) * 0.026);
  const leave = (from, to) => {
    if (!from.nx && !from.ny) return [from.x, from.y];
    const turn = (Math.round(Math.atan2(-from.ny, -from.nx) / (Math.PI / 4)) * Math.PI) / 4;
    const ux = Math.cos(turn), uy = Math.sin(turn);
    // Never run past the destination, or the route would double back.
    const depth = (to.x - from.x) * ux + (to.y - from.y) * uy;
    const run = depth > reach * 0.16 ? Math.min(inset, depth * 0.45) : reach * 0.08;
    return [from.x + ux * run, from.y + uy * run];
  };
  const p = leave(a, b), q = leave(b, a);
  const dx = q[0] - p[0], dy = q[1] - p[1];
  const diagonal = Math.min(Math.abs(dx), Math.abs(dy));
  const sx = Math.sign(dx), sy = Math.sign(dy);
  const lead = Math.abs(Math.abs(dx) - Math.abs(dy)) * (0.25 + ((seed >>> 3) % 5) * 0.125);
  const flat = Math.abs(dx) > Math.abs(dy);
  const m = flat ? [p[0] + sx * lead, p[1]] : [p[0], p[1] + sy * lead];
  const n = [m[0] + sx * diagonal, m[1] + sy * diagonal];
  const corners = [[a.x, a.y], p, m, n, q, [b.x, b.y]];

  const xs = [a.x], ys = [a.y];
  for (let i = 1; i < corners.length - 1; i++) {
    const [x, y] = corners[i], before = corners[i - 1], after = corners[i + 1];
    const din = Math.hypot(x - before[0], y - before[1]);
    const dout = Math.hypot(after[0] - x, after[1] - y);
    if (din < 0.5 || dout < 0.5) continue;
    const r = Math.min(16, din / 2, dout / 2);
    const ix = x + ((before[0] - x) / din) * r, iy = y + ((before[1] - y) / din) * r;
    const ox = x + ((after[0] - x) / dout) * r, oy = y + ((after[1] - y) / dout) * r;
    for (let k = 0; k <= 4; k++) {
      const t = k / 4, u = 1 - t;
      xs.push(u * u * ix + 2 * u * t * x + t * t * ox);
      ys.push(u * u * iy + 2 * u * t * y + t * t * oy);
    }
  }
  xs.push(b.x);
  ys.push(b.y);
  const path = new Path2D(), along = [0];
  path.moveTo(xs[0], ys[0]);
  for (let i = 1; i < xs.length; i++) {
    path.lineTo(xs[i], ys[i]);
    along.push(along[i - 1] + Math.hypot(xs[i] - xs[i - 1], ys[i] - ys[i - 1]));
  }
  return { xs, ys, along, path, length: along.at(-1) };
}

/** Append the stretch [tail, head] of a route to `out`; returns the head. */
function follow(out, route, reversed, tail, head) {
  const { xs, ys, along, length } = route;
  const low = reversed ? length - head : tail, high = reversed ? length - tail : head;
  let i = 1;
  while (i < along.length - 1 && along[i] < low) i++;
  const at = (distance, k) => {
    const span = along[k] - along[k - 1] || 1;
    const t = (distance - along[k - 1]) / span;
    return [xs[k - 1] + (xs[k] - xs[k - 1]) * t, ys[k - 1] + (ys[k] - ys[k - 1]) * t];
  };
  const first = at(low, i);
  out.moveTo(...first);
  while (i < along.length - 1 && along[i] < high) {
    out.lineTo(xs[i], ys[i]);
    i++;
  }
  const last = at(high, i);
  out.lineTo(...last);
  return reversed ? first : last;
}
