'use strict';
// The assistant's desk: what the page (assistant.html) and the app ask of it. One thing at a time goes to the model: his questions first,
// then the steps of a project, then its own practice. Everything is kept in the app's own folder on this computer (memory.js).
const path = require('path'), fs = require('fs');
const { Memory } = require('./memory'), { Model } = require('./model'), { Web } = require('./web'), { Assistant, id } = require('./assistant'), { Learner } = require('./learn');
// Chosen on the test in exam.js (desktop/README.md). A larger or other file needs his word and a new app.
// The best one needs about 7 GB of memory while it answers; a computer with less gets the small one.
const CHOSEN = require('./chosen.json'), MODEL = require('node:os').totalmem() / 1073741824 < CHOSEN.best.ramGb ? CHOSEN.small : CHOSEN.best;
const cut = (t, n) => String(t || '').replace(/\s+/g, ' ').trim().slice(0, n);
class Desk {
  constructor({ dir, runtime, fetch, fetchDoc, fetchJson, proxy, catalog, symbols, notes, power = {}, log = () => {}, onChange = () => {}, now = Date.now, model = MODEL, lookup, give = () => {} }) {
    Object.assign(this, { log, onChange, now, power, give }); this.memory = new Memory({ dir, now, log });
    this.model = new Model({ dir: path.join(dir, 'model'), runtime, fetch, what: model, log, onChange: () => this.tell() }); this.web = new Web({ fetch, log, now, ...(lookup ? { lookup } : {}) });
    this.a = new Assistant({ fetchDoc, fetchJson, proxy, model: this.model, memory: this.memory, web: this.web, catalog, symbols, notes: (q) => (notes ? notes.find(q) : []), log, now });
    this.learner = new Learner({ assistant: this.a, memory: this.memory, web: this.web, free: () => this.free(), log, now, onChange: () => this.tell() }); this.alive = true; this.lastAsk = 0; this.wait = [];
    for (const p of this.memory.projects) if (p.state === 'working') p.state = 'waiting';                       // the app closed in the middle: it goes on from its last finished step
  }
  start() { this.tick = setInterval(() => { this.work(); this.learner.round(); }, 60000); if (this.tick.unref) this.tick.unref(); setTimeout(() => this.work(), 20000).unref?.(); return this; }
  dispose() { this.alive = false; clearInterval(this.tick); if (this.job) this.job.abort(); this.model.dispose(); this.memory.save(); }
  tell(x) { try { this.onChange(x || { type: 'state', state: this.state() }); } catch (e) { /* no page open */ } }
  // practice only when nobody needs the computer
  free() { const P = this.power, b = P.battery ? P.battery() : {}; return this.alive && this.model.here() && !this.job && !this.wait.length && !this.projectOn && this.memory.d.practice !== false && (P.idleSeconds ? P.idleSeconds() : 0) > 480 && !(b.on) && !(P.asleep && P.asleep()); }
  // gigabytes free, when his other programs leave the model little room and it isn't loaded yet
  low() { const os = this.model.os; if (!os || this.model.server) return 0; const f = os.freemem() / 1073741824; return f < this.model.what.size / 1073741824 * .8 ? Math.max(.1, +f.toFixed(1)) : 0; }
  state() {
    const m = this.memory, T = m.d.tests, no = this.model.cannot();
    return { model: { name: this.model.what.title || this.model.what.name, gb: +(this.model.what.size / 1e9).toFixed(1), here: this.model.here(), cannot: no, low: this.low(), ...this.model.at }, busy: !!this.job, practice: m.d.practice !== false, learning: this.learner.at, wishes: m.d.wishes,
      chats: m.chats.slice(0, 60).map((c) => ({ id: c.id, title: c.title, at: c.at, n: c.turns.length })), projects: m.projects.map((p) => ({ id: p.id, title: p.title, goal: p.goal, state: p.state, at: p.at, step: p.steps.filter((s) => s.a).length, of: p.steps.length, why: p.why || '', now: p.now || '' })),
      test: T.length ? { last: T[T.length - 1], first: T[0], all: T.map((t) => [t.at, t.ok, t.of]) } : null, days: Object.fromEntries(Object.entries(m.d.days).slice(-30)), lessons: m.d.lessons.slice(0, 40), fixes: m.d.fixes.length, outlets: Object.entries(m.d.outlets).map(([k, v]) => ({ n: k, ...v })).sort((a, b) => b.ok + b.no - a.ok - a.no).slice(0, 30) };
  }
  async bring() { const f = await this.model.bring(); this.tell(); return !!f; }
  // ---- a question
  async ask({ q, mode = '', chat = '' }) {
    q = cut(q, 1500); if (!q) return { error: 'empty' }; const quiet = ['trade', 'send', 'wish', 'hello', 'about', 'open'].includes(this.a.route(q)) && (!mode || mode === 'ask'); if (!quiet && !this.model.here()) return { error: 'model' };
    let c = this.memory.chats.find((x) => x.id === chat); if (!c) c = { id: id(), title: cut(q, 70), at: this.now(), turns: [] }; const n = c.turns.length; if (mode === 'project' || !mode && this.a.route(q) === 'project') { const p = this.project(q); const a = { kind: 'project', q, parts: [{ t: "I'll work through this as a project and put the report under Projects.", f: [] }], sources: [], project: p.id, ms: 0 }; c.turns.push({ q, a, at: this.now() }); c.at = this.now(); this.memory.put(c); this.tell(); return { chat: c.id, n, a }; }
    this.lastAsk = this.now(); await this.turn(); const job = this.job = new AbortController(); this.give(true); this.tell();
    const say = (x) => this.tell({ type: 'step', chat: c.id, n, ...x }); let last = 0;
    try {
      const turns = c.turns.slice(-3).map((t) => ({ q: t.q, a: t.a.parts.map((p) => p.t).join(' ') }));
      const a = await this.a.ask(q, { mode, chat: turns, signal: job.signal, onStep: say, onText: (t) => { if (this.now() - last > 120) { last = this.now(); this.tell({ type: 'text', chat: c.id, n, text: t.replace(/\s*\[[\d,\s]*\]?/g, '') }); } } });
      const keep = { ...a, raw: undefined, docs: a.docs || [] }; c.turns.push({ q, a: keep, at: this.now() }); c.at = this.now(); this.memory.put(c); this.memory.count('asked'); this.memory.save(); return { chat: c.id, n, a: keep };
    } catch (e) { if (job.signal.aborted) return { chat: c.id, n, error: 'stopped' }; this.log(`assistant: ${e && e.stack}`); this.model.unload(); return { chat: c.id, n, error: 'fault', why: cut(e && e.message, 200) }; } finally { this.job = null; this.give(false); this.next(); this.tell(); }
  }
  stop() { if (this.job) this.job.abort(); }
  // his question waits for the step in hand at most: a project's step or practice is cut short and done again later
  turn() { if (this.stepJob) this.stepJob.abort(); return new Promise((r) => { if (!this.job) return r(); this.wait.push(r); }); }
  next() { const f = this.wait.shift(); if (f) f(); else setTimeout(() => this.work(), 500); }
  chat(i) { return this.memory.chats.find((c) => c.id === i) || null; }
  dropChat(i) { this.memory.drop(i); this.tell(); }
  thumb({ chat, n, good, note = '' }) { const c = this.chat(chat), t = c && c.turns[n]; if (!t) return false; t.thumb = good ? 1 : -1; if (note) t.note = cut(note, 500); this.memory.put(c); this.memory.thumb({ q: t.q, good, note: cut(note, 500), docs: t.a.docs || [], text: t.a.parts.map((p) => p.t).join(' ') }); this.memory.count(good ? 'good' : 'bad'); this.memory.save(); this.tell(); return true; }
  unwish(t) { this.memory.unwish(String(t)); this.tell(); }
  setPractice(on) { this.memory.d.practice = !!on; this.memory.save(); this.tell(); }
  // ---- projects
  project(goal) { const p = { id: id(), goal: cut(goal, 1500), title: cut(goal, 70), at: this.now(), state: 'waiting', steps: [], tries: 0 }; this.memory.putProject(p); this.tell(); setTimeout(() => this.work(), 300); return p; }
  getProject(i) { return this.memory.projects.find((p) => p.id === i) || null; }
  stopProject(i) { const p = this.getProject(i); if (!p) return; p.state = 'stopped'; p.now = ''; this.memory.putProject(p); if (this.projectOn === i && this.stepJob) this.stepJob.abort(); this.tell(); }
  goProject(i) { const p = this.getProject(i); if (p && p.state !== 'done') { p.state = 'waiting'; p.why = ''; p.tries = 0; this.memory.putProject(p); this.tell(); this.work(); } }
  dropProject(i) { this.stopProject(i); this.memory.dropProject(i); this.tell(); }
  async work() {
    if (!this.alive || this.projectOn || this.job || !this.model.here()) return; const p = [...this.memory.projects].reverse().find((x) => x.state === 'waiting'); if (!p) return;
    this.projectOn = p.id; const job = this.stepJob = new AbortController(), put = (x) => { Object.assign(p, x); this.memory.putProject(p); this.tell(); }; this.give(true);
    try {
      put({ state: 'working' });
      if (!p.steps.length) { put({ now: 'Making a plan' }); const P = await this.a.plan(p.goal, job.signal); put({ title: P.title, steps: P.steps }); }
      for (const s of p.steps) { if (s.a) continue; put({ now: s.q }); const a = await this.a.ask(s.q, { mode: s.web ? 'research' : 'ask', signal: job.signal }); if (job.signal.aborted) throw new Error('stopped'); s.a = { ...a, raw: undefined }; put({}); if (this.job || this.wait.length) throw new Error('stopped'); }
      put({ now: 'Writing the summary' }); const S = await this.a.sum(p.goal, p.steps, job.signal), t = { confirmed: 0, contradicted: 0, unchecked: 0 }; for (const s of p.steps) for (const k in t) t[k] += (s.a.tally || {})[k] || 0;
      put({ state: 'done', now: '', sum: S, tally: t, done: this.now() }); this.memory.count('projects'); this.memory.save(); this.tell({ type: 'project', id: p.id, title: p.title });
    } catch (e) { if (job.signal.aborted || e.message === 'stopped') { if (p.state === 'working') put({ state: 'waiting', now: '' }); } else { p.tries = (p.tries || 0) + 1; this.log(`assistant project: ${e && e.message}`); this.model.unload(); put(p.tries >= 3 ? { state: 'stuck', now: '', why: cut(e && e.message, 200) } : { state: 'waiting', now: '' }); } } finally { this.projectOn = null; this.stepJob = null; this.give(false); if (this.alive && this.memory.projects.some((x) => x.state === 'waiting')) setTimeout(() => this.work(), 4000); this.tell(); }
  }
  async test() { if (this.job || !this.model.here()) return null; this.lastAsk = this.now(); if (this.learner.on) return null; this.learner.on = true; this.give(true); try { return await this.learner.exam({ stop: () => !!this.job || this.wait.length > 0 || !this.alive }); } finally { this.learner.on = false; this.give(false); this.learner.say(null); } }
}
function loadCatalog(p, log = () => {}) { try { return JSON.parse(fs.readFileSync(p, 'utf8')); } catch (e) { log(`assistant catalogue: ${e.message}`); return null; } }
module.exports = { Desk, loadCatalog, MODEL };
