'use strict';
// What the assistant keeps on this computer, in plain files: the conversations, his thumbs and corrections, his standing wishes, which
// tool answers which words, how often each news source was right, and its lessons and test scores. None of it leaves the computer.
const fs = require('fs'), path = require('path');
const { words } = require('./facts');
const clip = (t, n) => String(t || '').slice(0, n);
class Memory {
  constructor({ dir, now = Date.now, log = () => {} }) {
    Object.assign(this, { dir, now, log }); fs.mkdirSync(dir, { recursive: true });
    this.d = this.load('memory.json', {}); for (const [k, v] of Object.entries({ wishes: [], fixes: [], good: [], route: {}, outlets: {}, tests: [], lessons: [], days: {} })) if (!this.d[k] || typeof this.d[k] !== 'object') this.d[k] = v;
    this.chats = this.load('chats.json', []); if (!Array.isArray(this.chats)) this.chats = [];
    this.projects = this.load('projects.json', []); if (!Array.isArray(this.projects)) this.projects = [];
  }
  load(f, or) { for (const n of [f, f + '.old']) try { return JSON.parse(fs.readFileSync(path.join(this.dir, n), 'utf8')); } catch (e) { /* the copy before it, or a first start */ } return or; }
  write(f, x) { const p = path.join(this.dir, f), t = JSON.stringify(x); try { fs.writeFileSync(p + '.new', t); if (fs.existsSync(p)) fs.copyFileSync(p, p + '.old'); fs.renameSync(p + '.new', p); } catch (e) { this.log(`assistant memory: ${e.message}`); } }
  save() { this.write('memory.json', this.d); }
  // ---- conversations
  put(chat) { const i = this.chats.findIndex((c) => c.id === chat.id); if (i >= 0) this.chats.splice(i, 1); this.chats.unshift(chat); this.chats = this.chats.slice(0, 200); this.write('chats.json', this.chats); }
  drop(id) { this.chats = this.chats.filter((c) => c.id !== id); this.write('chats.json', this.chats); }
  putProject(p) { const i = this.projects.findIndex((c) => c.id === p.id); if (i >= 0) this.projects[i] = p; else this.projects.unshift(p); this.projects = this.projects.slice(0, 60); this.write('projects.json', this.projects); }
  dropProject(id) { this.projects = this.projects.filter((c) => c.id !== id); this.write('projects.json', this.projects); }
  // ---- what he says about how to work
  wish(t) { t = clip(t, 300).trim(); if (!t) return; this.d.wishes = [t, ...this.d.wishes.filter((x) => x !== t)].slice(0, 20); this.lesson(`You told me: ${t}`); this.save(); }
  unwish(t) { this.d.wishes = this.d.wishes.filter((x) => x !== t); this.save(); }
  // good: true or false. note: his own words on what was wrong
  thumb({ q, good, note = '', docs = [], text = '' }) {
    const W = [...new Set(words(q))].slice(0, 12); for (const k of docs.slice(0, 3)) this.steer(W, k, good ? .5 : -.35);
    if (good) this.d.good = [{ q: clip(q, 300), a: clip(text, 700), at: this.now() }, ...this.d.good].slice(0, 80);
    else if (note) { this.d.fixes = [{ q: clip(q, 300), was: clip(text, 500), note: clip(note, 500), at: this.now() }, ...this.d.fixes].slice(0, 200); this.lesson(`You corrected me on "${clip(q, 80)}": ${clip(note, 160)}`); }
    this.save();
  }
  steer(W, k, by) { for (const w of W) { const r = this.d.route[w] || (this.d.route[w] = {}); r[k] = Math.max(-3, Math.min(6, (r[k] || 0) + by)); if (Math.abs(r[k]) < .05) delete r[k]; } }
  boost(k, W) { let s = 0; for (const w of W) { const r = this.d.route[w]; if (r && r[k]) s += r[k]; } return Math.max(-6, Math.min(12, s)); }
  // his corrections on questions like this one
  about(q, n = 2) { const W = new Set(words(q)); return this.d.fixes.map((f) => { const F = words(f.q + ' ' + f.note), hit = [...new Set(F)].filter((w) => W.has(w)).length; return [hit / Math.sqrt(Math.max(3, new Set(words(f.q)).size)), f]; }).filter((x) => x[0] >= .9).sort((a, b) => b[0] - a[0]).slice(0, n).map((x) => x[1]); }
  // ---- how often a source's figures agreed with JustHodl
  outlet(by, v) { if (!by || v === 'unchecked') return; const o = this.d.outlets[by] || (this.d.outlets[by] = { ok: 0, no: 0 }); if (v === 'confirmed') o.ok++; else o.no++; }
  trust(by) { const o = this.d.outlets[by]; return o ? { ok: o.ok, no: o.no, share: (o.ok + 1) / (o.ok + o.no + 2) } : null; }
  // ---- the diary
  lesson(t) { this.d.lessons = [{ at: this.now(), t: clip(t, 300) }, ...this.d.lessons].slice(0, 300); }
  count(k, n = 1) { const d = new Date(this.now()), day = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`, x = this.d.days[day] || (this.d.days[day] = {}); x[k] = (x[k] || 0) + n; const K = Object.keys(this.d.days).sort(); while (K.length > 400) delete this.d.days[K.shift()]; }
}
module.exports = { Memory };
