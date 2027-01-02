'use strict';
// The assistant's own language model: a file kept on this computer, answered by the llama.cpp program the app already ships for the
// coding practice. It listens on this computer only, with a key made fresh each time, and goes away after a while without questions.
// Which model: MODELS below, chosen on a test of JustHodl questions (desktop/README.md, "The assistant"). Nothing else can be fetched.
const fs = require('fs'), path = require('path'), crypto = require('crypto'), net = require('net');
const { bring } = require('./../bigfile');
const { pickCard } = require('./../coding');
const GB = 1024 ** 3, sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const CTX = 6144;
class Model {
  constructor({ dir, runtime, fetch: web, what, spawn = require('child_process').spawn, os = require('os'), log = () => {}, onChange = () => {}, now = Date.now, idleMs = 6 * 60000, extra = [] }) {
    Object.assign(this, { dir, runtime, web, what, spawn, os, log, onChange, now, idleMs, extra }); this.at = { stage: 'idle' }; this.busy = 0; this.last = 0;
    this.beat = setInterval(() => { if (this.server && !this.busy && this.now() - this.last > this.idleMs) this.unload(); }, 30000); if (this.beat.unref) this.beat.unref(); this.sweep();
  }
  file() { return path.join(this.dir, this.what.file); }
  here() { return fs.existsSync(this.file() + '.ok') && fs.existsSync(this.file()); }
  say(at) { this.at = at; try { this.onChange(at); } catch (e) { /* no window */ } }
  room() { try { const d = fs.statfsSync(fs.existsSync(this.dir) ? this.dir : path.dirname(this.dir)), part = fs.existsSync(this.file() + '.part') ? fs.statSync(this.file() + '.part').size : 0; return d.bavail * d.bsize + part; } catch (e) { return Infinity; } }
  cannot() { const ram = this.os.totalmem() / GB; if (ram < this.what.ramGb) return { why: 'memory', have: Math.round(ram), need: this.what.ramGb }; if (!this.here() && this.room() < this.what.size + 5 * GB) return { why: 'disk', have: Math.floor(this.room() / GB), need: Math.ceil(this.what.size / GB) + 5 }; return null; }
  // only ever on his own press in the app
  async bring() {
    if (this.here()) return this.file(); if (this.bringing) return this.bringing; fs.mkdirSync(this.dir, { recursive: true }); this.go = true; let told = 0;
    this.bringing = bring({ fetch: this.web, what: this.what, dir: this.dir, go: () => this.go, rate: () => 0, log: this.log, onStep: (s) => { if (this.now() - told > 700 || s.checking) { told = this.now(); this.say({ stage: s.checking ? 'checking' : 'fetching', got: s.got, size: s.size }); } } })
      .then((f) => { this.say({ stage: f ? 'ready' : 'idle' }); return f; }, (e) => { this.log(`assistant model: ${e && e.message}`); this.say({ stage: 'fault', why: 'download' }); return null; }).finally(() => { this.bringing = null; });
    return this.bringing;
  }
  stopBringing() { this.go = false; }
  exe() { return path.join(this.runtime, process.platform === 'win32' ? 'llama-server.exe' : 'llama-server'); }
  sweep() { const f = path.join(this.dir, 'running.json'); try { const { pid, exe } = JSON.parse(fs.readFileSync(f, 'utf8')); if (process.platform === 'win32') this.spawn('taskkill', ['/F', '/FI', `PID eq ${+pid}`, '/FI', `IMAGENAME eq ${path.basename(exe)}`], { windowsHide: true, stdio: 'ignore' }).on('error', () => {}); fs.rmSync(f, { force: true }); } catch (e) { /* nothing left over */ } }
  async cards() { if (this.card !== undefined) return this.card; this.card = await new Promise((r) => { let t = ''; const p = this.spawn(this.exe(), ['--list-devices'], { windowsHide: true, cwd: this.runtime }), over = setTimeout(() => { p.kill(); r(null); }, 20000); for (const s of [p.stdout, p.stderr]) if (s) s.on('data', (b) => { t += b; }); p.on('error', () => { clearTimeout(over); r(null); }); p.on('close', () => { clearTimeout(over); r(pickCard(t)); }); }); return this.card; }
  async open() {
    if (this.server && !this.server.dead) return this.server; if (this.opening) return this.opening;
    this.opening = this.start().finally(() => { this.opening = null; }); return this.opening;
  }
  async start() {
    this.say({ stage: 'starting' });
    const card = this.noCard ? null : await this.cards(), key = crypto.randomBytes(24).toString('hex'), port = await new Promise((r, no) => { const s = net.createServer(); s.on('error', no); s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => r(p)); }); });
    const args = ['-m', this.file(), '-c', String(CTX), '-np', '1', '--host', '127.0.0.1', '--port', String(port), ...(card ? ['-dev', card.id, '-ngl', '99'] : ['-dev', 'none', '-ngl', '0']), '-fit', 'off', '--no-webui', '--offline', '--jinja', '--reasoning-budget', '0', ...this.extra];
    const p = this.spawn(this.exe(), args, { windowsHide: true, cwd: this.runtime, stdio: ['ignore', 'ignore', 'pipe'], env: { ...process.env, LLAMA_API_KEY: key } }), S = this.server = { p, port, key, card, dead: false, tail: '', stops: new Set() };
    if (p.stderr) p.stderr.on('data', (b) => { S.tail = (S.tail + b).slice(-900); });
    p.on('error', (e) => { S.dead = true; S.tail += e.message; }); p.on('exit', () => { S.dead = true; if (this.server === S) { this.server = null; this.say({ stage: 'idle' }); } });
    if (p.pid) fs.writeFileSync(path.join(this.dir, 'running.json'), JSON.stringify({ pid: p.pid, exe: this.exe() }));
    for (let i = 0; i < 900; i++) { await sleep(200); if (S.dead) { if (card) { this.noCard = true; return this.start(); } throw new Error('the model did not start: ' + S.tail.slice(-300)); } try { const r = await fetch(`http://127.0.0.1:${port}/health`); if (r.ok) { this.last = this.now(); this.say({ stage: 'ready' }); return S; } } catch (e) { /* loading */ } }
    this.unload(); throw new Error('the model did not answer within three minutes');
  }
  unload() { const S = this.server; this.server = null; if (S) { S.dead = true; for (const a of S.stops) a.abort(); try { S.p.kill(); } catch (e) { /* gone */ } fs.rmSync(path.join(this.dir, 'running.json'), { force: true }); this.say({ stage: 'idle' }); } }
  // messages: [{role, content}] -> {text, tokens, read, ms}. schema: the answer must be JSON of that shape. onText(so far). signal: he pressed stop.
  async ask(messages, { most = 320, schema = null, onText = null, signal = null, temp = 0 } = {}) {
    const S = await this.open(), stop = new AbortController(), t0 = this.now(), off = () => stop.abort(); S.stops.add(stop); this.busy++; if (signal) { if (signal.aborted) stop.abort(); else signal.addEventListener('abort', off); } const over = setTimeout(off, 6 * 60000);
    try {
      const r = await fetch(`http://127.0.0.1:${S.port}/v1/chat/completions`, { method: 'POST', signal: stop.signal, headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + S.key },
        body: JSON.stringify({ messages, max_tokens: most, temperature: temp, top_p: temp ? .95 : 1, seed: 7, cache_prompt: true, stream: true, stream_options: { include_usage: true }, chat_template_kwargs: { enable_thinking: false, ...(this.what.kwargs || {}) }, ...(schema ? { response_format: { type: 'json_schema', json_schema: { name: 'answer', strict: true, schema } } } : {}) }) });
      if (!r.ok) throw new Error(`model HTTP ${r.status} ${(await r.text().catch(() => '')).slice(0, 200)}`);
      let text = '', use = {}, buf = ''; const dec = new TextDecoder();
      for await (const b of r.body) { buf += dec.decode(b, { stream: true }); for (let i; (i = buf.indexOf('\n')) >= 0;) { const l = buf.slice(0, i).trim(); buf = buf.slice(i + 1); if (!l.startsWith('data:')) continue; const j = l.slice(5).trim(); if (j === '[DONE]') continue; let d; try { d = JSON.parse(j); } catch (e) { continue; } if (d.usage) use = d.usage; if (d.timings) use.timings = d.timings; const c = d.choices && d.choices[0] && d.choices[0].delta; if (c && c.content) { text += c.content; if (onText) onText(text); } } }
      text = text.replace(/<think>[\s\S]*?<\/think>/g, '').replace(/^[\s\S]*<\/think>/, '').trim();
      return { text, tokens: use.completion_tokens || 0, read: use.prompt_tokens || 0, ms: this.now() - t0, speed: use.timings ? use.timings.predicted_per_second : 0, readSpeed: use.timings ? use.timings.prompt_per_second : 0 };
    } finally { clearTimeout(over); if (signal) signal.removeEventListener('abort', off); S.stops.delete(stop); this.busy--; this.last = this.now(); }
  }
  dispose() { clearInterval(this.beat); this.stopBringing(); this.unload(); }
}
module.exports = { Model, CTX };
