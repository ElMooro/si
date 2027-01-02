'use strict';
// Khalid, 2026-12-27: "we should keep training my model and it should keep searching the web and keep evolve and keep improve by itself
// every day running 24 hours a day non stop", "Yes, use my computer", "No just have it run hard i have a few laptops".
// The coding AI practises here while the app is open: his own model (a file kept on this computer) writes answers to the problems the
// record sends. NOTHING IT WRITES IS EVER RUN HERE: answers are only text, sent back to be run and checked on a separate, walled-off
// machine (scripts/code_ai/desk.py). It runs hard, also while he works; only what protects the machine holds it back: heat, a low
// battery, no memory left. "Gentle" keeps it out of his way. One switch per computer. Several computers share the work: the record
// lends each its own problems. Everything it needs from outside comes in through the constructor, so the same file can run on a server.
const fs = require('fs'), path = require('path'), crypto = require('crypto'), net = require('net');
const { bring } = require('./bigfile');

// The one model this app may fetch. The record can't name another file: a bigger one needs his word and a new app.
const MODEL = { name: 'coder7b', file: 'qwen2.5-coder-7b-instruct-q4_k_m.gguf', size: 4683073536, sha256: '509287f78cb4d4cf6b3843734733b914b2c158e43e22a7f4bf5e963800894d3c',
  url: 'https://huggingface.co/Qwen/Qwen2.5-Coder-7B-Instruct-GGUF/resolve/main/qwen2.5-coder-7b-instruct-q4_k_m.gguf' };
// What it learned: a small file laid on top of the model (scripts/code_ai/loop.py). The record names the newest one that won its comparison;
// it is only numbers for the same model, small, from his own private store, and it counts only with the fingerprint the record gave.
const isLay = (v) => !!(v && /^round \d{1,4}$/.test(v.name) && /^[0-9a-f]{64}$/.test(v.sha256) && v.size > 1e6 && v.size < 4e8 && /^https:\/\/justhodl-ai[a-z0-9.-]*\.amazonaws\.com\/code-ai\/versions\//.test(v.url));
const layFile = (v) => `version-${v.sha256.slice(0, 16)}.gguf`;
const GB = 1024 ** 3, CTX = 6144, STOPS = ['<|im_end|>', '<|endoftext|>'];
const RULE = { memoryGb: 11, diskGb: 15, freeGb: .15, freeMs: 60000, settleMs: 120000, gentleFreeGb: 1.5, startFreeGb: 4.5, tightFreeGb: .8, gentleStartGb: 2.2, awayFreeGb: .5, roomFreeGb: 5, plentyGb: 7, tightMs: 60 * 60000, fullMs: 5 * 60000, readMbS: 500, lagMs: 1500, lags: 5, slowest: .7, low: .35, enough: .45, awayS: 600, atS: 120, busyAt: .3, busyAway: .65, coolMs: 10 * 60000, breakMs: 5 * 60000, restAt: .8, restAway: .12, unloadMs: 5 * 60000, syncMs: 10 * 60000, sendN: 30, lookMs: 1500 };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const isUnit = (u) => u && /^[a-z0-9-]{1,40}$/.test(u.u) && typeof u.prompt === 'string' && u.prompt.length < 60000 && u.most > 0 && u.most <= 2000;

// The graphics card is used only when it has memory of its own for the whole model; the small one inside a processor would make the screen stutter.
function pickCard(text) {
  for (const l of String(text || '').split(/\r?\n/)) {
    const m = /^\s*(\w+\d+):\s*(.+?)\s*\((\d+) MiB(?:, (\d+) MiB free)?\)/.exec(l);
    if (m && /nvidia|geforce|rtx|quadro|radeon (?:rx|pro)|arc\S* [ab]\d/i.test(m[2]) && +m[3] >= 5900 && (m[4] === undefined || +m[4] >= 5600)) return { id: m[1], name: m[2], mb: +m[3] };
  }
  return null;
}
// gentle, or cooling down: a laptop in use keeps half of its real cores to itself, and more; one left alone lends all but one.
// At full power the program itself picks: every fast core.
function threadsFor(logical, away) { const real = Math.max(2, Math.round(logical / 2)); return away ? Math.max(2, Math.min(real - 1, 12)) : Math.max(2, Math.min(Math.floor(real / 2), 6)); }
// several questions at once get more out of the same reading of the model, where there is memory for it
function slotsFor(card, gb, gentle) { return gentle ? 1 : card ? (card.mb >= 7500 ? 4 : 1) : gb >= 15 ? 3 : 1; }

class Coding {
  constructor({ dir, runtime, fetch, mail, prefs, power, name = '', os = require('os'), spawn = require('child_process').spawn, log = () => {}, onChange = () => {}, model = MODEL, rule = {}, version = '', now = Date.now }) {
    Object.assign(this, { dir, runtime, fetch, mail, prefs, power, name, os, spawn, log, onChange, model, version, now });
    this.R = { ...RULE, ...rule };
    this.at = { stage: 'off' }; this.server = null; this.units = []; this.out = []; this.busy = new Set(); this.sleepers = new Set(); this.best = []; this.slow = 0; this.coolUntil = 0; this.fullUntil = 0; this.fullAt = 0; this.breakUntil = 0; this.alive = true; this.load = 0; this.auto = false; this.peers = []; this.late = []; this.lowAt = 0; this.top = [];
    this.file = path.join(dir, 'practice.json');
    let d = {}; try { d = JSON.parse(fs.readFileSync(this.file, 'utf8')); } catch (e) { /* first time, or a file cut short: it starts again */ }
    this.pc = /^[0-9a-f]{12}$/.test(d.pc) ? d.pc : crypto.randomBytes(6).toString('hex');
    this.out = Array.isArray(d.out) ? d.out : []; this.units = (d.units || []).filter(isUnit); this.auto = !!d.auto; this.today = d.today; this.total = d.total || 0; this.noCard = !!d.noCard; this.lay = isLay(d.lay) ? d.lay : null;
  }

  // ---- what the page and the menu see and do
  on() { const p = this.prefs.get().on; return p === undefined || p === null ? this.auto : !!p; }
  gentle() { return !!this.prefs.get().gentle; }
  // {on} and {gentle}: his two settings, kept on this computer
  set(x) {
    if (typeof x.on === 'boolean') this.prefs.set({ on: x.on });
    if (typeof x.gentle === 'boolean') this.prefs.set({ gentle: x.gentle });
    this.log(`coding practice: ${this.on() ? 'on' : 'off'}${this.gentle() ? ', gentle' : ''}`);
    this.unload(); this.back = !this.on(); this.fullUntil = this.breakUntil = 0; this.fulls = 0; this.lowAt = 0;      // his press means now
    this.say(this.on() ? { stage: 'starting' } : { stage: 'off' }); this.synced = 0; this.poke(); return this.state();
  }
  state() {
    return { ...this.at, on: this.on(), gentle: this.gentle(), pc: this.pc, name: this.name, today: this.count(), total: this.total || 0, left: this.units.length, unsent: this.out.length, speed: +(this.speed || 0).toFixed(1), card: this.card ? this.card.name : null, cooling: this.now() < this.coolUntil,
      modelGb: +(this.model.size / 1e9).toFixed(1), free: +(this.os.freemem() / GB).toFixed(1), ram: Math.round(this.os.totalmem() / GB), needs: this.needs(), top: this.top, again: this.fullUntil > this.now() ? this.fullUntil : 0, here: fs.existsSync(path.join(this.dir, this.model.file + '.ok')), peers: this.peers, version: this.server ? this.server.lay ? this.server.lay.name : '' : this.lay ? this.lay.name : '' };
  }
  day() { return new Date(this.now()).toDateString(); }
  count() { return this.today && this.today.day === this.day() ? this.today.n : 0; }
  say(at) { const s = JSON.stringify(at); this.at = at; if (s !== this.was) { this.was = s; try { this.onChange(this.state()); } catch (e) { /* the window is closing */ } } }
  left() { return this.units.filter((u) => !this.busy.has(u.u)); }
  keep() { fs.mkdirSync(this.dir, { recursive: true }); fs.writeFileSync(this.file + '.new', JSON.stringify({ pc: this.pc, auto: this.auto, units: this.units, out: this.out, today: this.today, total: this.total, noCard: this.noCard, lay: this.lay })); fs.renameSync(this.file + '.new', this.file); }

  start() { this.sweep(); this.beat = setInterval(() => this.tick(), 1000); if (this.beat.unref) this.beat.unref(); this.loop = this.run().catch((e) => this.log(`coding practice ended: ${e && e.stack}`)); return this; }
  poke() { for (const f of [...this.sleepers]) f(); }
  rest(ms) { if (!this.alive) return Promise.resolve(); return new Promise((r) => { const all = this.sleepers, t = setTimeout(done, ms); function done() { clearTimeout(t); all.delete(done); r(); } all.add(done); }); }
  async dispose() { this.alive = false; clearInterval(this.beat); this.unload(); this.poke(); try { this.keep(); } catch (e) { /* disk */ } }

  // ---- may it work now?
  sample() { const c = this.os.cpus(); let idle = 0, all = 0; for (const x of c) { for (const k in x.times) all += x.times[k]; idle += x.times.idle; } return { idle, all }; }
  // the share of the processor that OTHER programs use: measured while the model rests
  async others(ms = 1500) { const a = this.sample(); await sleep(ms); const b = this.sample(), all = b.all - a.all; return all > 0 ? Math.max(0, 1 - (b.idle - a.idle) / all) : 0; }
  away() { return this.power.idleSeconds() >= this.R.awayS; }
  atIt() { return this.power.idleSeconds() < this.R.atS; }
  lowBattery() {
    const b = this.power.battery(); if (!b.on) return (this.low = false);
    if (this.gentle() || b.level === null || b.level === undefined) return (this.low = true);
    return (this.low = b.level <= (this.low ? this.R.enough : this.R.low));
  }
  quick() {                                                                     // looked at while questions are being answered, too
    if (!this.on() || !this.alive) return 'off';
    if (this.lowBattery()) return 'battery';
    if (this.power.asleep && this.power.asleep()) return 'asleep';
    const to = this.power.giving && this.power.giving(); if (to) return typeof to === 'string' ? to : 'assistant';                         // his assistant is answering: it needs this computer now
    if (this.power.opening && this.power.opening()) return 'busy';                  // the page he just opened comes first (Khalid 2027-01-01: "very slow")
    if (this.now() < this.breakUntil) return 'hot';
    if (this.now() < this.fullUntil && !(this.now() - this.fullAt > 120000 && this.os.freemem() > this.R.plentyGb * GB)) return 'memory';      // he closed something big: no need to wait
    if (this.full()) return 'memory';
    return '';
  }
  // Is there really no memory left? Not "little is free": the model itself fills what was free, and Windows then puts programs aside that
  // nobody looks at and keeps about one GB ready (measured, desktop/README.md). Until Dec 28 this counted the model's own memory as "full"
  // and stopped it half a minute after each start. What counts: next to nothing free for a while, or this app itself answering late again
  // and again once the model is loaded, which is what he would feel.
  full() {
    const t = this.now(), f = this.os.freemem(), S = this.server;
    if (this.gentle()) return f < this.R.gentleFreeGb * GB && !(S && f > this.R.freeGb * 2 * GB);
    // while it loads and settles nearly everything is taken for a moment (his laptop: 0.2 GB): that is no sign yet
    if (f >= this.R.freeGb * GB || S && (!S.ready || t - S.ready < this.R.settleMs)) this.lowAt = 0; else if (!this.lowAt) this.lowAt = t;
    if (this.lowAt && t - this.lowAt >= this.R.freeMs) return true;
    return !!(S && S.ready && this.late.filter((x) => x > S.ready + 60000 && t - x < 120000).length >= this.R.lags && !this.away());
  }
  // how late this app's own clock is: a computer that keeps fetching memory back from its disk makes everything late
  tick() { const t = this.now(), d = t - (this.ticked || t) - 1000; this.ticked = t; if (d > this.R.lagMs && d < 60000 && !(this.power.asleep && this.power.asleep())) this.late = [...this.late, t].slice(-40); }
  needs() { return this.gentle() ? this.R.gentleStartGb : this.away() ? this.R.awayFreeGb : this.R.tightFreeGb; }
  // what holds the memory, largest first, for the page on this computer only: names never go to the record
  async biggest() {
    if ((this.os.platform ? this.os.platform() : process.platform) !== 'win32' || this.now() - (this.bigAt || 0) < 90000) return; this.bigAt = this.now();
    const t = await new Promise((r) => { try { let o = ''; const p = this.spawn('powershell.exe', ['-NoProfile', '-NonInteractive', '-Command', 'Get-CimInstance Win32_PerfRawData_PerfProc_Process | ForEach-Object { $_.Name + "|" + $_.WorkingSetPrivate }'], { windowsHide: true }), over = setTimeout(() => { p.kill(); r(''); }, 25000); p.stdout.on('data', (b) => { o += b; }); p.on('error', () => { clearTimeout(over); r(''); }); p.on('close', () => { clearTimeout(over); r(o); }); } catch (e) { r(''); } });
    const l = sizes(t); if (l.length) { this.top = l; try { this.onChange(this.state()); } catch (e) { /* closing */ } }
  }
  // too hot: first with half the cores and pauses in between; when that isn't enough, a real break
  hot(why) {
    const again = this.now() < this.coolUntil; this.slow = 0; this.coolUntil = this.now() + this.R.coolMs;
    if (again) this.breakUntil = this.now() + this.R.breakMs;
    this.log(`coding practice ${again ? 'takes a break' : 'slows down'}: the computer is hot (${why})`); if (!again && this.server && !this.server.card) this.unload();
  }
  careful() { return this.gentle() || this.now() < this.coolUntil; }
  async able() {
    const ram = this.os.totalmem() / GB;
    if (ram < this.R.memoryGb) return { stage: 'cannot', why: 'memory', have: Math.round(ram), need: 16 };
    if (!fs.existsSync(path.join(this.dir, this.model.file + '.ok'))) {
      fs.mkdirSync(this.dir, { recursive: true });
      const d = await fs.promises.statfs(this.dir), free = d.bavail * d.bsize / GB, had = fs.existsSync(path.join(this.dir, this.model.file + '.part')) ? fs.statSync(path.join(this.dir, this.model.file + '.part')).size / GB : 0;
      if (free + had < this.R.diskGb) return { stage: 'cannot', why: 'disk', have: Math.floor(free), need: this.R.diskGb };
    }
    return null;
  }

  // ---- the model, in a process of its own
  sweep() { try { const { pid, exe } = JSON.parse(fs.readFileSync(path.join(this.dir, 'running.json'), 'utf8')); if (process.platform === 'win32') this.spawn('taskkill', ['/F', '/FI', `PID eq ${+pid}`, '/FI', `IMAGENAME eq ${path.basename(exe)}`], { windowsHide: true, stdio: 'ignore' }).on('error', () => {}); } catch (e) { /* none was left behind */ } fs.rmSync(path.join(this.dir, 'running.json'), { force: true }); }
  exe() { return path.join(this.runtime, process.platform === 'win32' ? 'llama-server.exe' : 'llama-server'); }
  async cards() {
    if (this.card !== undefined) return this.card;
    this.card = await new Promise((r) => {
      let t = ''; const p = this.spawn(this.exe(), ['--list-devices'], { windowsHide: true, cwd: this.runtime }), over = setTimeout(() => { p.kill(); r(null); }, 20000);
      for (const s of [p.stdout, p.stderr]) if (s) s.on('data', (b) => { t += b; });
      p.on('error', () => { clearTimeout(over); r(null); }); p.on('close', () => { clearTimeout(over); r(pickCard(t)); });
    });
    this.log(`coding practice: ${this.card ? 'graphics card ' + this.card.name : 'processor only'}, ${this.os.cpus().length} threads, ${Math.round(this.os.totalmem() / GB)} GB`);
    return this.card;
  }
  // little free: the file is first read in at an even pace, so the start doesn't ask for everything at once
  async readIn(file) {
    let h; try { h = await fs.promises.open(file, 'r'); const b = Buffer.allocUnsafe(8 << 20), t0 = this.now(); let n = 0; for (;;) { const { bytesRead } = await h.read(b, 0, b.length, n); if (!bytesRead) return true; n += bytesRead; if (this.quick()) return false; const wait = n / (this.R.readMbS * 1e3) - (this.now() - t0); if (wait > 5) await sleep(wait); } } catch (e) { return true; } finally { if (h) await h.close().catch(() => {}); }
  }
  async port() { return new Promise((r, no) => { const s = net.createServer(); s.on('error', no); s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => r(p)); }); }); }
  async open(file, lay = null) {
    const card = this.noCard ? null : await this.cards(), away = this.away(), careful = this.careful(), tight = !card && this.os.freemem() < this.R.startFreeGb * GB, slots = tight ? 1 : slotsFor(card, this.os.totalmem() / GB, careful), port = await this.port(), key = crypto.randomBytes(24).toString('hex');
    if (tight && !await this.readIn(file)) return null;
    const few = careful && !card ? ['-t', String(threadsFor(this.os.cpus().length, away))] : [];
    const args = ['-m', file, ...(lay ? ['--lora', lay.at] : []), '-c', String(CTX * slots), '-np', String(slots), ...few, '--host', '127.0.0.1', '--port', String(port), ...(card ? ['-dev', card.id, '-ngl', '99'] : ['-dev', 'none', '-ngl', '0']), ...(tight ? ['-fa', 'on', '-ctk', 'q8_0', '-ctv', 'q8_0'] : []), '-fit', 'off', '--no-webui', '--offline'];
    const p = this.spawn(this.exe(), args, { windowsHide: true, cwd: this.runtime, stdio: ['ignore', 'ignore', 'pipe'], env: { ...process.env, LLAMA_API_KEY: key } });
    const S = this.server = { p, port, key, lay, slots, careful, tight, way: (card ? 'c' : tight ? 't' : 'p') + slots + few.join(''), away, card, born: this.now(), dead: false, ready: 0, tail: '', stops: new Set() };
    if (p.stderr) p.stderr.on('data', (b) => { S.tail = (S.tail + b).slice(-600); });
    p.on('error', (e) => { S.dead = true; S.tail += e.message; }); p.on('exit', () => { S.dead = true; if (this.server === S) this.server = null; });
    if (p.pid) { try { this.os.setPriority(p.pid, careful ? 19 : 10); } catch (e) { this.log(`coding practice priority: ${e.message}`); } fs.writeFileSync(path.join(this.dir, 'running.json'), JSON.stringify({ pid: p.pid, exe: this.exe() })); }
    for (let i = 0; i < 600; i++) {
      await sleep(500);
      if (S.dead) throw new Error('the model did not start: ' + S.tail.slice(-300));
      if (this.quick()) { this.unload(); return null; }
      try { const r = await fetch(`http://127.0.0.1:${port}/health`); if (r.ok) { S.ready = this.now(); return S; } } catch (e) { /* still loading */ }
    }
    this.unload(); throw new Error('the model did not answer within five minutes');
  }
  unload() { const S = this.server; this.server = null; if (S) { S.dead = true; for (const a of S.stops) a.abort(); try { S.p.kill(); } catch (e) { /* gone */ } fs.rmSync(path.join(this.dir, 'running.json'), { force: true }); } }

  // -> {text, tokens, ms, speed}, or null when it had to stop in the middle (the question then waits its turn again)
  async answer(S, u) {
    const stop = new AbortController(), t0 = this.now(); let why = ''; S.stops.add(stop);
    const watch = setInterval(() => { why = this.quick(); if (why || this.now() - t0 > 20 * 60000) stop.abort(); }, 2000);
    try {
      const r = await fetch(`http://127.0.0.1:${S.port}/completion`, { method: 'POST', signal: stop.signal, headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + S.key },
        body: JSON.stringify({ prompt: u.prompt, n_predict: u.most, temperature: u.temp || 0, top_p: u.temp ? .95 : 1, seed: u.seed || 1, repeat_penalty: 1, stop: STOPS, cache_prompt: true }) });
      if (r.status === 400 || r.status === 413) return { text: '', tokens: 0, ms: 0, speed: 0 };  // too long for the model: counts as not answered
      if (!r.ok) throw new Error('model HTTP ' + r.status);
      const d = await r.json(), m = d.timings || {};
      return { text: String(d.content || '').slice(0, 20000), tokens: d.tokens_predicted || 0, ms: this.now() - t0, speed: m.predicted_per_second || 0 };
    } catch (e) { if (why || stop.signal.aborted) return why || S.dead ? null : { text: '', tokens: 0, ms: this.now() - t0, speed: 0 }; throw e; } finally { clearInterval(watch); S.stops.delete(stop); }
  }

  // ---- the record: answers out, problems of its own in. The record lends a problem to one computer at a time.
  wants() { const n = Math.min(200, Math.max(30, Math.round(this.count() / 3))); return this.units.length < n / 2 ? n - this.units.length : 0; }
  async sync(force) {
    const t = this.now(), want = this.on() && !this.cannot ? this.wants() : 0;
    if (!force && !(this.out.length >= this.R.sendN && t - (this.synced || 0) > 20000) && t - (this.synced || 0) < (want && !this.units.length ? 60000 : this.R.syncMs)) return;
    if (this.syncing) return; this.syncing = true;
    try { await this.trade(t, want); } finally { this.syncing = false; }
  }
  async trade(t, want) {
    this.synced = t;
    const some = this.out.slice(0, 40), drop = this.back ? this.units.map((u) => u.u).slice(0, 300) : [];
    const r = await this.mail({ pc: this.pc, answers: some, want, drop, computer: { name: this.name, app: `${this.version} f${(this.os.freemem() / GB).toFixed(1)} j${this.power.own ? this.power.own().toFixed(1) : '?'}${this.away() ? ' a' : ''}`, on: this.on(), stage: this.at.stage, why: this.at.why || '', model: this.model.name + (this.server && this.server.lay ? ' ' + this.server.lay.name : ''), sha256: this.model.sha256, cores: this.os.cpus().length, gb: Math.round(this.os.totalmem() / GB), card: this.card ? this.card.name : '', cardGb: this.card ? Math.round(this.card.mb / 1024) : 0, speed: +(this.speed || 0).toFixed(1), today: this.count(), total: this.total } });
    if (!r || !r.ok || !r.doc) { this.synced = t - this.R.syncMs + 60000; return; }
    const sent = new Set(some.map((a) => a.u)); this.out = this.out.filter((a) => !sent.has(a.u));
    if (drop.length) { this.units = []; this.back = false; }
    if (typeof r.doc.auto === 'boolean' && r.doc.auto !== this.auto) { this.auto = r.doc.auto; this.synced = 0; }
    if (r.doc.version === null) this.lay = null; else if (isLay(r.doc.version)) this.lay = r.doc.version;
    if (Array.isArray(r.doc.computers)) this.peers = r.doc.computers.filter((c) => c && c.pc !== this.pc).slice(0, 12);
    const have = new Set([...this.units, ...this.out].map((u) => u.u));
    for (const u of Array.isArray(r.doc.units) ? r.doc.units : []) if (isUnit(u) && !have.has(u.u)) this.units.push(u);
    this.keep(); this.onChange(this.state());
  }

  async run() {
    let since = 0, faults = 0;
    while (this.alive) {
      try {
        await this.sync();
        const no = this.on() ? await this.able() : null; this.cannot = !!no;
        if (!this.on() || no) { this.unload(); this.say(no || { stage: 'off' }); await this.rest(no ? 10 * 60000 : 5 * 60000); continue; }
        const file = await this.model_();
        if (!file) { await this.rest(15000); continue; }
        const lay = await this.lay_();
        if (!this.units.length) { await this.sync(this.out.length > 0); if (!this.units.length) { this.unload(); this.say({ stage: 'waiting' }); await this.rest(60000); } continue; }
        // while he is away Windows can put his idle programs aside, so far less has to be free; the moment he is back it makes room again
        const why = this.quick() || (this.gentle() ? await this.inHisWay() : '') || (!this.server && this.os.freemem() < this.needs() * GB ? 'memory' : '');
        if (why) {
          since = since || this.now(); this.say({ stage: 'paused', why });
          if (why === 'memory' && this.server) this.waitFull();
          if (why === 'memory') this.biggest().catch(() => {});
          if (why !== 'busy' || this.now() - since > this.R.unloadMs) this.unload();
          await this.rest(20000); continue;
        }
        since = 0;
        const S = this.server;
        if (S && !S.card && (S.careful !== this.careful() || S.careful && S.away !== this.away() && (S.away || this.now() - S.born > 10 * 60000))) { this.unload(); continue; }
        if (S && S.tight && this.now() - S.born > this.R.tightMs) { if (this.os.freemem() > this.R.roomFreeGb * GB) { this.unload(); continue; } }   // room again: back to several questions at a time
        if (S && (S.lay ? S.lay.sha256 : '') !== (lay ? lay.sha256 : '')) { this.unload(); continue; }                 // a newer version of itself: from here on that one answers
        if (!S) { this.say({ stage: 'starting' }); if (!await this.open(file, lay)) continue; }
        this.nice(this.server); await this.stretch(this.server); faults = 0;
      } catch (e) {
        this.log(`coding practice: ${e && e.message}`); this.unload();
        if (++faults === 2 && this.card) { this.noCard = true; this.card = null; faults = 0; this.keep(); }      // a graphics card that fails is left alone from then on
        this.say({ stage: 'paused', why: 'fault' }); await this.rest((Math.min(faults, 10) || .1) * (this.R.faultMs || 60000));
      }
    }
  }
  // it had to go for lack of memory: five minutes, then ten, then twenty; work done in between counts as a fresh start
  waitFull(why = 'the memory is full') { this.fulls = this.sinceFull >= 5 ? 1 : Math.min(3, (this.fulls || 0) + 1); this.sinceFull = 0; this.late = []; this.lowAt = 0; this.fullAt = this.now(); this.fullUntil = this.now() + this.R.fullMs * 2 ** (this.fulls - 1); this.log(`coding practice: ${why}, it waits (${(this.os.freemem() / GB).toFixed(1)} GB free)`); }
  // gentle only: other programs need the processor
  async inHisWay() { this.load = await this.others(this.R.lookMs); return this.load > (this.atIt() ? this.R.busyAt : this.R.busyAway) ? 'busy' : ''; }
  // while he is using JustHodl (or gentle) the practice runs at the lowest priority: his pages get the processor first, the model stays loaded
  nice(S) {
    const lo = this.careful() || !!(this.power.front && this.power.front());
    if (!S || !S.p || !S.p.pid || S.lo === lo) return;
    try { this.os.setPriority(S.p.pid, lo ? 19 : 10); S.lo = lo; } catch (e) { /* gone, or not allowed */ }
  }
  // a few minutes of work, as many questions at a time as the model takes, then the loop looks around again
  async stretch(S) {
    const until = this.now() + (S.careful ? 1 : this.R.stretchMs || 120000), one = async () => {
      do {
        const u = this.left()[0]; if (!u || S.dead) return; this.nice(S);
        this.busy.add(u.u); this.say({ stage: 'working', kind: u.kind || '', what: u.what || 'practice' });
        try {
          const a = await this.answer(S, u); if (!a) return;
          this.units = this.units.filter((x) => x !== u); this.out.push({ u: u.u, text: a.text, tokens: a.tokens, ms: a.ms });
          this.today = { day: this.day(), n: this.count() + 1 }; this.total = (this.total || 0) + 1; this.sinceFull = (this.sinceFull || 0) + 1;
          this.keep(); this.pace(S, a); this.onChange(this.state()); this.sync().catch(() => {});
          if (S.careful) await this.rest(Math.max(200, Math.min(a.ms * (this.away() ? this.R.restAway : this.R.restAt), 120000)));
        } finally { this.busy.delete(u.u); }
      } while (this.now() < until && !S.dead && !this.quick());
    };
    await Promise.all(Array.from({ length: S.slots }, one));
  }
  // a laptop that gets hot slows itself down: several answers in a row at well under its usual speed mean it is
  pace(S, a) {
    if (a.tokens < 40 || !a.speed) return;
    this.crawl = S.tight && a.speed < this.R.slowest ? (this.crawl || 0) + 1 : 0;                       // below one word a second it is being read from the disk again and again
    if (this.crawl >= 2) { this.crawl = 0; this.waitFull('the model keeps being pushed out of memory'); return; }
    this.speed = a.speed * S.slots;
    const usual = this.best.filter((x) => x[0] === S.way).map((x) => x[1]).sort((x, y) => x - y), mid = usual[Math.floor(usual.length / 2)];
    this.slow = usual.length >= 12 && a.speed < mid * .5 ? this.slow + 1 : 0;
    if (this.slow >= 3 * S.slots) this.hot('slow'); else if (!this.slow) this.best = [...this.best, [S.way, a.speed]].slice(-90);
  }
  // -> what is laid on top of the model, or null. When the newest can't be fetched now, the one that is here goes on; it is tried again in an hour.
  async lay_() {
    const v = this.lay, have = (x) => { try { return x && fs.readFileSync(path.join(this.dir, layFile(x) + '.ok'), 'utf8') === x.sha256 ? { ...x, at: path.join(this.dir, layFile(x)) } : null; } catch (e) { return null; } };
    if (!v) return (this.worn = null);
    let got = have(v);
    if (!got && this.now() > (this.layAgain || 0)) {
      try { if (await bring({ fetch: this.fetch, what: { url: v.url, file: layFile(v), sha256: v.sha256, size: v.size }, dir: this.dir, go: () => this.alive && this.on(), log: this.log, wait: this.R.waitMs, tries: 4 })) got = have(v); } catch (e) { this.layAgain = this.now() + 3600000; this.synced = 0; }
      if (got) { this.log(`coding practice: ${v.name} of the model is here`); for (const f of fs.readdirSync(this.dir)) if (/^version-[0-9a-f]{16}\.gguf/.test(f) && !f.startsWith(layFile(v))) { try { fs.rmSync(path.join(this.dir, f), { force: true }); } catch (e) { /* still in use: next time */ } } }
    }
    if (got) this.worn = got;
    return got || (this.worn && have(this.worn)) || null;
  }
  async model_() {
    const why = () => (!this.on() ? 'off' : this.lowBattery() ? 'battery' : '');
    if (why()) { this.unload(); this.say(this.on() ? { stage: 'paused', why: why() } : { stage: 'off' }); return null; }
    let told = 0;
    const f = await bring({ fetch: this.fetch, what: this.model, dir: this.dir, go: () => this.alive && !why(), rate: () => (this.gentle() && !this.away() ? 6e6 : 0), log: this.log, wait: this.R.waitMs,
      onStep: (s) => { if (this.now() - told > 1000 || s.checking) { told = this.now(); this.say({ stage: s.checking ? 'checking' : 'fetching', got: s.got, size: s.size }); } } });
    return f;
  }
}
// "chrome#3|123" lines -> [{name, gb}] by program, largest first
const NAMES = { chrome: 'Chrome', msedge: 'Edge', firefox: 'Firefox', brave: 'Brave', 'justhodl ai': 'JustHodl', msmpeng: 'Windows security', explorer: 'Windows Explorer', code: 'VS Code', winword: 'Word', excel: 'Excel', acrobat: 'Acrobat', acrord32: 'Acrobat', msedgewebview2: 'Windows apps (WebView)', 'memory compression': 'Windows, squeezed memory', 'llama-server': 'the model' };
function sizes(text) {
  const by = {}; for (const l of String(text || '').split(/\r?\n/)) { const m = /^(.+?)(?:#\d+)?\|(\d+)$/.exec(l.trim()); if (m && !/^(_total|idle|system)$/i.test(m[1])) by[m[1]] = (by[m[1]] || 0) + +m[2]; }
  return Object.entries(by).map(([k, v]) => ({ name: NAMES[k.toLowerCase()] || k.slice(0, 40), gb: +(v / GB).toFixed(1) })).filter((x) => x.gb >= .2).sort((a, b) => b.gb - a.gb).slice(0, 5);
}
module.exports = { Coding, sizes, MODEL, pickCard, threadsFor, slotsFor, isUnit, isLay, layFile };
