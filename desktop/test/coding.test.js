'use strict';
// The coding AI's practice on his laptop (Khalid, 2026-12-27: "Yes lets start on my laptop im on my laptop a lot anyway"): it stands
// aside, never runs what it wrote, keeps its place, and one switch turns it off.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), os = require('node:os'), path = require('node:path'), http = require('node:http'), crypto = require('node:crypto'), { EventEmitter } = require('node:events');
const { Coding, MODEL, pickCard, threadsFor, isUnit } = require('../src/main/coding'), { bring } = require('../src/main/bigfile');
const tmp = () => fs.mkdtempSync(path.join(os.tmpdir(), 'jh-coding-')), sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const sha = (b) => crypto.createHash('sha256').update(b).digest('hex');
const until = async (f, ms = 8000) => { const t = Date.now(); while (Date.now() - t < ms) { if (await f()) return true; await sleep(20); } return false; };

const BODY = crypto.randomBytes(300000), SMALL = { name: 'coder7b', file: 'm.gguf', size: BODY.length, sha256: sha(BODY), url: 'https://files.test/m.gguf' };
function files({ breakAt = 0, body = BODY } = {}) {
  const asked = []; let first = true;
  return { asked, fetch: async (u, o) => {
    asked.push(o.headers.Range || ''); const from = +((/bytes=(\d+)-/.exec(o.headers.Range || '') || [])[1] || 0); let at = from; const cut = first && breakAt ? breakAt : Infinity; first = false;
    return { status: from ? 206 : 200, body: { getReader: () => ({ read: async () => { if (at >= cut) throw new Error('line broke'); if (at >= body.length) return { done: true }; const v = body.subarray(at, at + 50000); at += v.length; return { value: v, done: false }; } }) } };
  } };
}
test('the model file: goes on where the line broke, counts only with the right fingerprint, and pauses keeping its part', async () => {
  const dir = tmp(), f = files({ breakAt: 100000 });
  const at = await bring({ fetch: f.fetch, what: SMALL, dir, wait: 1 });
  assert.equal(sha(fs.readFileSync(at)), SMALL.sha256); assert.deepEqual(f.asked, ['', 'bytes=100000-']);
  await bring({ fetch: async () => { throw new Error('asked again'); }, what: SMALL, dir });
  const bad = tmp(); await assert.rejects(bring({ fetch: files({ body: Buffer.concat([BODY.subarray(1), Buffer.from('x')]) }).fetch, what: SMALL, dir: bad, wait: 1 }), /not the one that was chosen/); assert.deepEqual(fs.readdirSync(bad), []);
  const half = tmp(); let n = 0; assert.equal(await bring({ fetch: files().fetch, what: SMALL, dir: half, go: () => ++n < 5 }), null); assert.ok(fs.statSync(path.join(half, 'm.gguf.part')).size > 0);
});
test('which card and how many cores', () => {
  assert.equal(pickCard('Available devices:\n  Vulkan0: Intel(R) Iris(R) Xe Graphics (16188 MiB, 15000 MiB free)'), null, 'the small one inside the processor would make the screen stutter');
  assert.equal(pickCard('  Vulkan0: AMD Radeon(TM) Graphics (12000 MiB, 11000 MiB free)'), null);
  assert.equal(pickCard('  Vulkan1: NVIDIA GeForce RTX 3050 Laptop GPU (3962 MiB, 3300 MiB free)'), null);
  assert.equal(pickCard('  Vulkan0: Intel(R) UHD Graphics (8000 MiB, 7000 MiB free)\r\n  Vulkan1: NVIDIA GeForce RTX 4060 Laptop GPU (7957 MiB, 7100 MiB free)\r\n').id, 'Vulkan1');
  assert.deepEqual([threadsFor(4, false), threadsFor(8, false), threadsFor(16, false), threadsFor(8, true), threadsFor(16, true)], [2, 2, 4, 3, 7]);
  assert.ok(!isUnit({ u: '../x', prompt: 'p', most: 5 })); assert.ok(isUnit({ u: 'a-1', prompt: 'p', most: 5 }));
  assert.equal(MODEL.sha256.length, 64); assert.match(MODEL.url, /^https:\/\/huggingface\.co\/Qwen\//);
});

// a stand-in for the model's program: a small server started by the fake spawn
function rig({ on = true, units = [{ u: 'a-1', prompt: 'say 1', most: 20 }, { u: 'a-2', prompt: 'say 2', most: 20 }], ram = 32, free = 20, rule = {}, dir = tmp(), slow = 0 } = {}) {
  const w = { idle: 0, battery: false, on, saved: [], got: [], mails: [], priority: null, running: 0, most: 0, states: [], cpu: { idle: 0, user: 0 }, busy: 0, killed: 0, args: null, free };
  const spawn = (exe, args) => {
    const p = new EventEmitter(); p.stdout = new EventEmitter(); p.stderr = new EventEmitter(); p.pid = 4242;
    if (args[0] === '--list-devices') { setImmediate(() => p.emit('close', 0)); p.kill = () => {}; return p; }
    w.args = args; w.running++; w.most = Math.max(w.most, w.running);
    const srv = http.createServer((q, r) => {
      if (q.url === '/health') return r.end('{}');
      let b = ''; q.on('data', (x) => { b += x; }); q.on('end', () => setTimeout(() => { const d = JSON.parse(b); w.got.push(d); w.auth = q.headers.authorization; r.end(JSON.stringify({ content: 'answer to ' + d.prompt, tokens_predicted: 50, timings: { predicted_per_second: 9 } })); }, slow));
    });
    srv.listen(+args[args.indexOf('--port') + 1], '127.0.0.1');
    p.kill = () => { if (!p.gone) { p.gone = true; w.running--; w.killed++; srv.closeAllConnections(); srv.close(); setImmediate(() => p.emit('exit', 0)); } };
    return p;
  };
  const fake = { totalmem: () => ram * 1024 ** 3, freemem: () => w.free * 1024 ** 3, setPriority: (pid, v) => { w.priority = v; }, cpus: () => { w.cpu.idle += 1000 * (1 - w.busy); w.cpu.user += 1000 * w.busy; return Array.from({ length: 8 }, () => ({ times: { idle: w.cpu.idle, user: w.cpu.user, sys: 0, nice: 0, irq: 0 } })); } };
  const mail = async (m, body, q) => { w.mails.push([m, body, q]); if (w.down) return { ok: false, status: 503 }; if (m === 'PUT') { w.saved.push(...body.answers); return { ok: true, status: 200, doc: { ok: true } }; } return { ok: true, status: 200, doc: { packet: { id: 'p1', auto: !!w.auto, units } } }; };
  const c = new Coding({ dir, runtime: dir, fetch: files().fetch, mail, prefs: { get: () => w.on, set: (v) => { w.on = v; } }, power: { idleSeconds: () => w.idle, onBattery: () => w.battery }, os: fake, spawn, model: SMALL, onChange: (s) => w.states.push(s),
    rule: { diskGb: 0, sendN: 1, lookMs: 1, restAt: 0, restAway: 0, ...rule } });
  return { w, c, dir };
}
const stages = (w) => [...new Set(w.states.map((s) => s.stage + (s.why ? ':' + s.why : '')))];

test('off until he, or the record on his word, turns it on: nothing is fetched and nothing starts', async () => {
  const { w, c, dir } = rig({ on: undefined }); c.start(); await sleep(300);
  assert.equal(w.args, null); assert.ok(!fs.existsSync(path.join(dir, 'm.gguf'))); assert.equal(c.state().on, false);
  await c.dispose();
  const b = rig({ on: undefined }); b.w.auto = true; b.c.start(); assert.ok(await until(() => b.w.saved.length === 2)); await b.c.dispose();
});
test('answers go back as text, at low priority, behind a key, on this computer only; then the model leaves the memory', async () => {
  const { w, c, dir } = rig(); c.start();
  assert.ok(await until(() => w.saved.length === 2)); assert.deepEqual(w.saved.map((a) => [a.u, a.text]), [['a-1', 'answer to say 1'], ['a-2', 'answer to say 2']]);
  assert.equal(w.priority, 19); assert.equal(w.args[w.args.indexOf('--host') + 1], '127.0.0.1'); assert.match(w.auth, /^Bearer [0-9a-f]{48}$/); assert.equal(w.args[w.args.indexOf('-t') + 1], '2');
  assert.ok(await until(() => w.running === 0)); assert.equal(c.state().stage, 'waiting'); assert.equal(c.state().today, 2);
  await c.dispose();
  const again = rig({ dir }); again.c.start(); await sleep(400); assert.equal(again.w.got.length, 0, 'the same questions are not answered twice'); assert.equal(again.c.state().total, 2); await again.c.dispose();
});
test('battery, other programs and a full memory stop it; the question it was on waits its turn', async () => {
  const { w, c } = rig({ slow: 2500, rule: {} }); c.start();
  assert.ok(await until(() => c.state().stage === 'working')); w.battery = true;
  assert.ok(await until(() => w.running === 0, 6000)); assert.ok(await until(() => c.state().why === 'battery')); assert.equal(c.state().left, 2); assert.equal(w.saved.length, 0);
  await c.dispose();
  const b = rig(); b.w.busy = .5; b.c.start(); assert.ok(await until(() => b.c.state().why === 'busy')); assert.equal(b.w.got.length, 0);
  b.w.idle = 5000; b.c.poke(); assert.ok(await until(() => b.w.saved.length === 2), 'left alone it may use what others leave'); await b.c.dispose();
  const m = rig({ free: 2 }); m.c.start(); assert.ok(await until(() => m.c.state().why === 'memory')); assert.equal(m.w.args, null); await m.c.dispose();
});
test('a computer that is too small is told so and left alone', async () => {
  const { w, c, dir } = rig({ ram: 8 }); c.start(); assert.ok(await until(() => c.state().stage === 'cannot')); assert.equal(c.state().why, 'memory'); assert.equal(w.args, null); assert.ok(!fs.existsSync(path.join(dir, 'm.gguf.part'))); await c.dispose();
});
test('the switch stops it at once, and stays off', async () => {
  const { w, c } = rig({ slow: 3000 }); c.start(); assert.ok(await until(() => w.running === 1 && c.state().stage === 'working'));
  const s = c.set(false); assert.equal(s.on, false); assert.ok(await until(() => w.running === 0, 1500)); await sleep(100); assert.equal(c.state().stage, 'off'); assert.equal(w.on, false); assert.equal(w.saved.length, 0); await c.dispose();
});
test('a laptop that slows down in the heat gets a break', async () => {
  const { c } = rig(); c.server = { threads: 2, card: null }; for (let i = 0; i < 10; i++) c.pace({ tokens: 100, speed: 9 });
  for (let i = 0; i < 2; i++) c.pace({ tokens: 100, speed: 4 }); assert.equal(c.quick(), ''); c.pace({ tokens: 100, speed: 4 }); assert.equal(c.quick(), 'hot');
});
test('no line: the answers wait on disk and go out later', async () => {
  const { w, c, dir } = rig(); c.start(); assert.ok(await until(() => c.state().stage === 'working' || w.saved.length)); w.down = true; await sleep(50); await c.dispose();
  const kept = JSON.parse(fs.readFileSync(path.join(dir, 'practice.json'), 'utf8')); assert.equal(kept.out.length + w.saved.length, kept.done.length);
});
test('nothing the model writes is run, written as a file or opened here', () => {
  const s = fs.readFileSync(path.join(__dirname, '../src/main/coding.js'), 'utf8');
  assert.doesNotMatch(s, /\beval\b|new Function|execFile|exec\(|\bfork\b|shell\s*:|executeJavaScript/); assert.equal((s.match(/this\.spawn\(/g) || []).length, 3, 'the program itself, its list of cards, and the clean-up of one left behind');
});
