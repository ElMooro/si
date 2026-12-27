'use strict';
// Khalid, 2026-12-27: "we should keep training my model and it should keep searching the web and keep evolve and keep improve by itself
// every day running 24 hours a day non stop", "Yes, use my computer", "Yes lets start on my laptop im on my laptop a lot anyway".
// The coding AI practises here while the app is open: his own model (a file kept on this computer) writes answers to the problems the
// record sends. NOTHING IT WRITES IS EVER RUN HERE: answers are only text, sent back to be run and checked on a separate, walled-off
// machine (scripts/code_ai/desk.py). It stands aside: low priority, few threads while he is at the laptop, and it stops on battery,
// when other programs need the speed, when the laptop runs hot and when memory is short. One switch turns it off for good.
// Everything it needs from outside comes in through the constructor, so the same file can run on a server later.
const fs = require('fs'), path = require('path'), crypto = require('crypto'), net = require('net');
const { bring } = require('./bigfile');

// The one model this app may fetch. The record can't name another file: a bigger one needs his word and a new app.
const MODEL = { name: 'coder7b', file: 'qwen2.5-coder-7b-instruct-q4_k_m.gguf', size: 4683073536, sha256: '509287f78cb4d4cf6b3843734733b914b2c158e43e22a7f4bf5e963800894d3c',
  url: 'https://huggingface.co/Qwen/Qwen2.5-Coder-7B-Instruct-GGUF/resolve/main/qwen2.5-coder-7b-instruct-q4_k_m.gguf' };
const GB = 1024 ** 3, CTX = 6144, STOPS = ['<|im_end|>', '<|endoftext|>'];
const RULE = { memoryGb: 11, diskGb: 15, freeGb: 1.2, startFreeGb: 5.5, awayS: 600, atS: 120, busyAt: .3, busyAway: .65, hotMs: 10 * 60000, coolMs: 6 * 60000, restAt: .8, restAway: .12, unloadMs: 5 * 60000, sendMs: 10 * 60000, sendN: 20, askMs: 20 * 60000 };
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
// a laptop in use keeps half of its real cores to itself, and more; one left alone lends all but one
function threadsFor(logical, away) { const real = Math.max(2, Math.round(logical / 2)); return away ? Math.max(2, Math.min(real - 1, 12)) : Math.max(2, Math.min(Math.floor(real / 2), 6)); }

class Coding {
  constructor({ dir, runtime, fetch, mail, prefs, power, os = require('os'), spawn = require('child_process').spawn, log = () => {}, onChange = () => {}, model = MODEL, rule = {}, version = '', now = Date.now }) {
    Object.assign(this, { dir, runtime, fetch, mail, prefs, power, os, spawn, log, onChange, model, version, now });
    this.R = { ...RULE, ...rule };
    this.at = { stage: 'off' }; this.server = null; this.units = []; this.done = new Set(); this.out = []; this.best = []; this.slow = 0; this.hotUntil = 0; this.alive = true; this.load = 0; this.auto = false;
    this.file = path.join(dir, 'practice.json');
    try { const d = JSON.parse(fs.readFileSync(this.file, 'utf8')); this.done = new Set(d.done); this.out = d.out || []; this.units = (d.units || []).filter(isUnit); this.packet = d.packet || null; this.auto = !!d.auto; this.today = d.today; this.total = d.total || 0; } catch (e) { /* first time, or a file cut short: it starts again */ }
  }

  // ---- what the page and the menu see and do
  on() { const p = this.prefs.get(); return p === undefined || p === null ? this.auto : !!p; }
  set(on) { this.prefs.set(!!on); this.log(`coding practice switched ${on ? 'on' : 'off'}`); if (!on) this.halt(); this.say(on ? { stage: 'starting' } : { stage: 'off' }); this.poke(); return this.state(); }
  state() {
    const day = this.day();
    return { ...this.at, on: this.on(), today: this.today && this.today.day === day ? this.today.n : 0, total: this.total || 0, left: this.left().length, unsent: this.out.length, speed: this.speed || 0, card: this.card ? this.card.name : null, threads: this.threads || 0, model: this.model.name, modelGb: +(this.model.size / 1e9).toFixed(1), here: fs.existsSync(path.join(this.dir, this.model.file + '.ok')) };
  }
  day() { return new Date(this.now() - 0).toDateString(); }
  say(at) { const s = JSON.stringify(at); this.at = at; if (s !== this.was) { this.was = s; try { this.onChange(this.state()); } catch (e) { /* the window is closing */ } } }
  left() { return this.units.filter((u) => !this.done.has(u.u)); }
  keep() { fs.mkdirSync(this.dir, { recursive: true }); fs.writeFileSync(this.file + '.new', JSON.stringify({ packet: this.packet, auto: this.auto, units: this.units, done: [...this.done], out: this.out, today: this.today, total: this.total })); fs.renameSync(this.file + '.new', this.file); }

  start() { this.sweep(); this.loop = this.run().catch((e) => this.log(`coding practice ended: ${e && e.stack}`)); return this; }
  poke() { if (this.wake) this.wake(); }
  rest(ms) { return new Promise((r) => { const t = setTimeout(done, ms), me = this; function done() { clearTimeout(t); me.wake = null; r(); } this.wake = done; }); }
  halt() { this.unload(); }
  async dispose() { this.alive = false; this.halt(); this.poke(); try { this.keep(); } catch (e) { /* disk */ } }

  // ---- may it work now?
  sample() { const c = this.os.cpus(); let idle = 0, all = 0; for (const x of c) { for (const k in x.times) all += x.times[k]; idle += x.times.idle; } return { idle, all }; }
  // the share of the processor that OTHER programs use: measured while the model rests
  async others(ms = 1500) { const a = this.sample(); await sleep(ms); const b = this.sample(), all = b.all - a.all; return all > 0 ? Math.max(0, 1 - (b.idle - a.idle) / all) : 0; }
  away() { return this.power.idleSeconds() >= this.R.awayS; }
  atIt() { return this.power.idleSeconds() < this.R.atS; }
  quick() {                                                                     // looked at while a question is being answered, too
    if (!this.on()) return 'off';
    if (this.power.onBattery()) return 'battery';
    if (this.power.suspended && this.power.suspended()) return 'asleep';
    if (this.now() < this.hotUntil) return 'hot';
    if (this.os.freemem() < this.R.freeGb * GB) return 'memory';
    return '';
  }
  hot(why) { this.hotUntil = this.now() + (why === 'limit' ? this.R.hotMs : this.R.coolMs); this.log(`coding practice cools down (${why})`); }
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
  async port() { return new Promise((r, no) => { const s = net.createServer(); s.on('error', no); s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => r(p)); }); }); }
  async open(file) {
    const card = this.noCard ? null : await this.cards(), away = this.away(), threads = threadsFor(this.os.cpus().length, away), port = await this.port(), key = crypto.randomBytes(24).toString('hex');
    const args = ['-m', file, '-c', String(CTX), '-np', '1', '-t', String(threads), '-tb', String(threads), '--host', '127.0.0.1', '--port', String(port), '-ngl', card ? '99' : '0', ...(card ? ['-dev', card.id] : ['-dev', 'none']), '--no-webui'];
    const p = this.spawn(this.exe(), args, { windowsHide: true, cwd: this.runtime, stdio: ['ignore', 'ignore', 'pipe'], env: { ...process.env, LLAMA_API_KEY: key } });
    const S = this.server = { p, port, key, threads, away, card, born: this.now(), dead: false, tail: '' };
    if (p.stderr) p.stderr.on('data', (b) => { S.tail = (S.tail + b).slice(-600); });
    p.on('error', (e) => { S.dead = true; S.tail += e.message; }); p.on('exit', () => { S.dead = true; if (this.server === S) this.server = null; });
    if (p.pid) { try { this.os.setPriority(p.pid, 19); } catch (e) { this.log(`coding practice priority: ${e.message}`); } fs.writeFileSync(path.join(this.dir, 'running.json'), JSON.stringify({ pid: p.pid, exe: this.exe() })); }
    for (let i = 0; i < 600; i++) {
      await sleep(500);
      if (S.dead) throw new Error('the model did not start: ' + S.tail.slice(-300));
      if (this.quick()) { this.unload(); return null; }
      try { const r = await fetch(`http://127.0.0.1:${port}/health`); if (r.ok) { this.threads = threads; return S; } } catch (e) { /* still loading */ }
    }
    this.unload(); throw new Error('the model did not answer within five minutes');
  }
  unload() { const S = this.server; this.server = null; if (S) { S.dead = true; if (S.stop) S.stop.abort(); try { S.p.kill(); } catch (e) { /* gone */ } fs.rmSync(path.join(this.dir, 'running.json'), { force: true }); } }

  // -> {text, tokens, ms, speed}, or null when it had to stop in the middle (the question then waits its turn again)
  async answer(S, u) {
    const stop = S.stop = new AbortController(), t0 = this.now(); let why = '';
    const watch = setInterval(() => { why = this.quick(); if (why || this.now() - t0 > 20 * 60000) stop.abort(); }, 2000);
    try {
      const r = await fetch(`http://127.0.0.1:${S.port}/completion`, { method: 'POST', signal: stop.signal, headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + S.key },
        body: JSON.stringify({ prompt: u.prompt, n_predict: u.most, temperature: u.temp || 0, top_p: u.temp ? .95 : 1, seed: u.seed || 1, repeat_penalty: 1, stop: STOPS, cache_prompt: true }) });
      if (r.status === 400 || r.status === 413) return { text: '', tokens: 0, ms: 0, speed: 0 };  // too long for the model: counts as not answered
      if (!r.ok) throw new Error('model HTTP ' + r.status);
      const d = await r.json(), m = d.timings || {};
      return { text: String(d.content || '').slice(0, 20000), tokens: d.tokens_predicted || 0, ms: this.now() - t0, speed: m.predicted_per_second || 0 };
    } catch (e) { if (why || stop.signal.aborted) return why || !this.on() || S.dead ? null : { text: '', tokens: 0, ms: this.now() - t0, speed: 0 }; throw e; } finally { clearInterval(watch); S.stop = null; }
  }

  // ---- the record: problems in, answers out
  async exchange(force) {
    const t = this.now();
    if (this.out.length && (force || this.out.length >= this.R.sendN || t - (this.sent || 0) > this.R.sendMs)) {
      const some = this.out.slice(0, 40), r = await this.mail('PUT', { packet: this.packet, answers: some, computer: { app: this.version, model: this.model.name, sha256: this.model.sha256, cores: this.os.cpus().length, gb: Math.round(this.os.totalmem() / GB), card: this.card ? this.card.name : '', speed: +(this.speed || 0).toFixed(1), today: this.state().today } });
      if (r && r.ok) { const gone = new Set(some.map((a) => a.u)); this.out = this.out.filter((a) => !gone.has(a.u)); this.sent = t; this.keep(); } else this.sent = t - this.R.sendMs + 60000;
    }
    if (force || t - (this.asked || 0) > (this.left().length ? this.R.askMs : this.R.askMs / 4)) {
      this.asked = t;
      const r = await this.mail('GET', null, this.packet && this.left().length ? '?has=' + encodeURIComponent(this.packet) : '');
      if (r && r.ok && r.doc && r.doc.packet && Array.isArray(r.doc.packet.units) && r.doc.packet.id !== this.packet) {
        const p = r.doc.packet;
        this.units = p.units.filter(isUnit); this.packet = String(p.id); this.auto = p.auto === true;
        const here = new Set(this.units.map((u) => u.u)); for (const u of this.done) if (!here.has(u)) this.done.delete(u);
        this.keep(); this.log(`coding practice: ${this.left().length} questions to answer`);
      } else if (r && r.ok && r.doc && typeof r.doc.auto === 'boolean' && r.doc.auto !== this.auto) { this.auto = r.doc.auto; this.keep(); }
      return !!(r && r.ok);
    }
    return true;
  }

  async run() {
    let since = 0, faults = 0;
    while (this.alive) {
      try {
        await this.exchange();
        const no = this.on() ? await this.able() : null;
        if (!this.on() || no) { this.unload(); this.say(no || { stage: 'off' }); await this.rest(no ? 10 * 60000 : 5 * 60000); continue; }
        if (!this.left().length && !this.packet) { this.say({ stage: 'waiting' }); await this.rest(60000); continue; }
        const file = await this.model_();
        if (!file) { await this.rest(15000); continue; }
        if (!this.left().length) { this.unload(); await this.exchange(this.out.length > 0); this.say({ stage: 'waiting' }); await this.rest(60000); continue; }

        let why = this.quick();
        if (!why) { const at = this.atIt(); this.load = await this.others(this.R.lookMs || 1500); if (this.load > (at ? this.R.busyAt : this.R.busyAway)) why = 'busy'; }
        if (!why && !this.server && this.os.freemem() < this.R.startFreeGb * GB && !this.card) why = 'memory';
        if (why) {
          since = since || this.now(); this.say({ stage: 'paused', why });
          if (this.now() - since > this.R.unloadMs || why === 'memory' || why === 'battery') this.unload();
          await this.rest(why === 'busy' ? 20000 : 15000); continue;
        }
        since = 0;
        // he left or came back: lend more, or fewer, of its cores
        if (this.server && !this.server.card && this.server.away !== this.away() && (this.server.away || this.now() - this.server.born > 10 * 60000)) this.unload();
        if (!this.server) { this.say({ stage: 'starting' }); if (!await this.open(file)) continue; }
        const u = this.left()[0];
        this.say({ stage: 'working', kind: u.kind || '', what: u.what || 'practice' });
        const a = await this.answer(this.server, u);
        if (!a) continue;
        faults = 0;
        this.done.add(u.u); this.out.push({ u: u.u, text: a.text, tokens: a.tokens, ms: a.ms });
        this.today = this.today && this.today.day === this.day() ? { day: this.day(), n: this.today.n + 1 } : { day: this.day(), n: 1 }; this.total = (this.total || 0) + 1;
        this.keep(); this.pace(a);
        this.onChange(this.state());
        await this.rest(Math.max(200, Math.min(a.ms * (this.away() ? this.R.restAway : this.R.restAt), 120000)));
      } catch (e) {
        this.log(`coding practice: ${e && e.message}`); this.unload();
        if (++faults === 2 && this.card) { this.noCard = true; this.card = null; faults = 0; }      // a graphics card that fails is left alone from then on
        this.say({ stage: 'paused', why: 'fault' }); await this.rest(Math.min(faults, 10) * 60000 || 5000);
      }
    }
  }
  // a laptop that gets hot slows itself down: three answers in a row at well under its usual speed, with nothing else running, mean a break
  pace(a) {
    if (a.tokens < 40 || !a.speed) return;
    this.speed = a.speed;
    const key = this.server ? this.server.threads + (this.server.card ? 'c' : '') : '', usual = this.best.filter((x) => x[0] === key).map((x) => x[1]).sort((x, y) => x - y), mid = usual[Math.floor(usual.length / 2)];
    this.slow = usual.length >= 8 && a.speed < mid * .55 && this.load < .2 ? this.slow + 1 : 0;
    if (this.slow >= 3) { this.slow = 0; this.hot('slow'); } else if (!this.slow) this.best = [...this.best, [key, a.speed]].slice(-60);
  }
  async model_() {
    const why = () => (!this.on() ? 'off' : this.power.onBattery() ? 'battery' : '');
    if (why()) { this.unload(); this.say(this.on() ? { stage: 'paused', why: why() } : { stage: 'off' }); return null; }
    let told = 0;
    const f = await bring({ fetch: this.fetch, what: this.model, dir: this.dir, go: () => this.alive && !why(), rate: () => (this.away() ? 0 : 6e6), log: this.log, wait: this.R.waitMs,
      onStep: (s) => { if (this.now() - told > 1000 || s.checking) { told = this.now(); this.say({ stage: s.checking ? 'checking' : 'fetching', got: s.got, size: s.size }); } } });
    return f;
  }
}
module.exports = { Coding, MODEL, pickCard, threadsFor, isUnit };
