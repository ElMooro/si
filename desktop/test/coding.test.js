'use strict';
// The coding AI's practice on his laptop (Khalid, 2026-12-27: "Yes, use my computer", "No just have it run hard i have a few laptops"): it runs
// hard, never runs what it wrote, shares the work between his computers, and one switch turns it off.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), os = require('node:os'), path = require('node:path'), http = require('node:http'), crypto = require('node:crypto'), { EventEmitter } = require('node:events');
const { Coding, MODEL, pickCard, threadsFor, slotsFor, isUnit, isLay, layFile, sizes } = require('../src/main/coding'), { bring } = require('../src/main/bigfile');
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
test('which card, how many cores, how many questions at a time', () => {
  assert.equal(pickCard('Available devices:\n  Vulkan0: Intel(R) Iris(R) Xe Graphics (16188 MiB, 15000 MiB free)'), null, 'the small one inside the processor would make the screen stutter');
  assert.equal(pickCard('  Vulkan0: AMD Radeon(TM) Graphics (12000 MiB, 11000 MiB free)'), null);
  assert.equal(pickCard('  Vulkan1: NVIDIA GeForce RTX 3050 Laptop GPU (3962 MiB, 3300 MiB free)'), null);
  assert.equal(pickCard('  Vulkan0: Intel(R) UHD Graphics (8000 MiB, 7000 MiB free)\r\n  Vulkan1: NVIDIA GeForce RTX 4060 Laptop GPU (7957 MiB, 7100 MiB free)\r\n').id, 'Vulkan1');
  assert.deepEqual([threadsFor(4, false), threadsFor(8, false), threadsFor(16, false), threadsFor(8, true), threadsFor(16, true)], [2, 2, 4, 3, 7]);
  assert.deepEqual([slotsFor(null, 16, false), slotsFor(null, 12, false), slotsFor({ mb: 7957 }, 16, false), slotsFor({ mb: 6100 }, 16, false), slotsFor(null, 32, true)], [3, 1, 4, 1, 1]);
  assert.ok(!isUnit({ u: '../x', prompt: 'p', most: 5 })); assert.ok(isUnit({ u: 'a-1', prompt: 'p', most: 5 }));
  assert.equal(MODEL.sha256.length, 64); assert.match(MODEL.url, /^https:\/\/huggingface\.co\/Qwen\//);
});

// a stand-in for the record: it lends each problem to one computer
function desk(n = 4) { const units = Array.from({ length: n }, (_, i) => ({ u: 'a-' + (i + 1), prompt: 'say ' + (i + 1), most: 20 })), D = { lent: {}, saved: [], mails: [], down: false, auto: false, first: null, seen: {} };
  D.mail = async (b) => {
    D.mails.push(b); if (D.down) return { ok: false, status: 503 };
    for (const u of b.drop) if (D.lent[u] === b.pc) delete D.lent[u];
    D.saved.push(...b.answers.map((a) => ({ ...a, pc: b.pc }))); D.seen[b.pc] = { pc: b.pc, ...b.computer }; if (D.auto && !D.first) D.first = b.pc;
    const give = units.filter((u) => !D.lent[u.u]).slice(0, b.want); for (const u of give) D.lent[u.u] = b.pc;
    return { ok: true, status: 200, doc: { units: give, auto: D.auto && D.first === b.pc, computers: Object.values(D.seen) } };
  }; return D; }
// a stand-in for the model's program: a small server started by the fake spawn
function rig({ on = true, gentle = false, D = desk(), ram = 32, free = 20, rule = {}, dir = tmp(), slow = 0, name = 'PC' } = {}) {
  const w = { idle: 0, bat: { on: false, level: 1 }, p: { on, gentle }, got: [], priority: null, running: 0, atOnce: 0, top: 0, states: [], cpu: { idle: 0, user: 0 }, busy: 0, args: null, free, D };
  const spawn = (exe, args) => {
    const p = new EventEmitter(); p.stdout = new EventEmitter(); p.stderr = new EventEmitter(); p.pid = 4242;
    if (args[0] === '--list-devices') { setImmediate(() => p.emit('close', 0)); p.kill = () => {}; return p; }
    if (exe === 'powershell.exe') { setImmediate(() => { p.stdout.emit('data', `chrome|${3 * 1024 ** 3}\r\n`); p.emit('close', 0); }); p.kill = () => {}; return p; }
    w.args = args; w.running++;
    const srv = http.createServer((q, r) => {
      if (q.url === '/health') return r.end('{}');
      let b = ''; q.on('data', (x) => { b += x; }); q.on('end', () => { w.atOnce++; w.top = Math.max(w.top, w.atOnce); q.socket.once('close', () => {}); setTimeout(() => { w.atOnce--; const d = JSON.parse(b); w.got.push(d); w.auth = q.headers.authorization; r.end(JSON.stringify({ content: 'answer to ' + d.prompt, tokens_predicted: 50, timings: { predicted_per_second: 9 } })); }, slow || 30); });
    });
    srv.listen(+args[args.indexOf('--port') + 1], '127.0.0.1');
    p.kill = () => { if (!p.gone) { p.gone = true; w.running--; srv.closeAllConnections(); srv.close(); setImmediate(() => p.emit('exit', 0)); } };
    return p;
  };
  const fake = { platform: () => 'win32', totalmem: () => ram * 1024 ** 3, freemem: () => w.free * 1024 ** 3, setPriority: (pid, v) => { w.priority = v; }, cpus: () => { w.cpu.idle += 1000 * (1 - w.busy); w.cpu.user += 1000 * w.busy; return Array.from({ length: 8 }, () => ({ times: { idle: w.cpu.idle, user: w.cpu.user, sys: 0, nice: 0, irq: 0 } })); } };
  const c = new Coding({ dir, runtime: dir, name, fetch: files().fetch, mail: D.mail, prefs: { get: () => w.p, set: (x) => { w.p = { ...w.p, ...x }; } }, power: { idleSeconds: () => w.idle, battery: () => w.bat, giving: () => !!w.giving }, os: fake, spawn, model: SMALL, onChange: (s) => w.states.push(s),
    rule: { diskGb: 0, sendN: 1, lookMs: 1, restAt: 0, restAway: 0, ...rule } });
  return { w, c, dir, D };
}

test('off until he turns it on; the record may start the first computer on his word, never a second one', async () => {
  const { w, c, dir } = rig({ on: null }); c.start(); await sleep(300);
  assert.equal(w.args, null); assert.ok(!fs.existsSync(path.join(dir, 'm.gguf'))); assert.equal(c.state().on, false); assert.equal(c.state().stage, 'off'); await c.dispose();
  const D = desk(); D.auto = true; const a = rig({ on: null, D }), b = rig({ on: null, D });
  a.c.start(); assert.ok(await until(() => D.first)); b.c.start(); a.c.poke(); await sleep(1500);
  assert.equal(a.c.state().on, true); assert.equal(b.c.state().on, false); assert.equal(b.w.args, null); assert.equal(b.c.state().peers.length, 1); await a.c.dispose(); await b.c.dispose();
});
test('hard: it works while he does, several questions at once, and the program picks the cores; answers go back as text behind a key', async () => {
  const D = desk(9), { w, c } = rig({ D, slow: 150 }); w.busy = .9; w.idle = 0; c.start();
  assert.ok(await until(() => c.state().total === 9)); await c.sync(true); assert.deepEqual(D.saved.map((a) => a.text).sort(), Array.from({ length: 9 }, (_, i) => 'answer to say ' + (i + 1)));
  assert.equal(w.top, 3); assert.equal(w.priority, 10); assert.ok(!w.args.includes('-t')); assert.equal(w.args[w.args.indexOf('--host') + 1], '127.0.0.1'); assert.match(w.auth, /^Bearer [0-9a-f]{48}$/);
  assert.ok(await until(() => w.running === 0), 'with nothing to do the model leaves the memory'); await c.dispose();
});
test('several computers share the work: no problem twice, none lost, each with its own name and count', async () => {
  const D = desk(30), A = rig({ D, name: 'Office' }), B = rig({ D, name: 'Kitchen' }); A.c.wants = B.c.wants = function () { return this.units.length < 3 ? 6 : 0; }; A.c.R.syncMs = B.c.R.syncMs = 10;
  A.c.start(); B.c.start(); assert.ok(await until(() => A.c.state().total + B.c.state().total === 30, 15000)); await A.c.sync(true); await B.c.sync(true); await A.c.sync(true);
  assert.equal(new Set(D.saved.map((a) => a.u)).size, 30); assert.equal(D.saved.length, 30); assert.ok(A.c.state().total && B.c.state().total); assert.deepEqual(A.c.state().peers.map((p) => p.name), ['Kitchen']); await A.c.dispose(); await B.c.dispose();
});
test('gentle keeps out of his way: one question, few cores, idle priority, and it waits while other programs need the speed', async () => {
  const b = rig({ gentle: true }); b.w.busy = .5; b.c.start(); assert.ok(await until(() => b.c.state().why === 'busy')); assert.equal(b.w.got.length, 0);
  b.w.idle = 5000; b.c.poke(); assert.ok(await until(() => b.c.state().total === 4), 'left alone it may use what others leave'); assert.equal(b.w.priority, 19); assert.equal(b.w.args[b.w.args.indexOf('-t') + 1], '3'); assert.equal(b.w.top, 1); await b.c.dispose();
});
test('a low battery and a full memory stop it; the questions it was on wait their turn', async () => {
  const { w, c, D } = rig({ slow: 2500 }); c.start(); w.bat = { on: true, level: .8 };
  assert.ok(await until(() => c.state().stage === 'working')); await sleep(200); w.bat = { on: true, level: .3 };
  assert.ok(await until(() => w.running === 0, 6000)); assert.ok(await until(() => c.state().why === 'battery')); assert.equal(c.state().left, 4); assert.equal(D.saved.length, 0);
  w.bat = { on: true, level: .4 }; assert.equal(c.quick(), 'battery', 'it waits for more than it stopped at'); w.bat = { on: false, level: .4 }; assert.equal(c.quick(), ''); await c.dispose();
  const m = rig({ free: .6 }); m.c.start(); assert.ok(await until(() => m.c.state().why === 'memory')); assert.equal(m.w.args, null, 'nothing free at all: it does not even start'); assert.deepEqual([m.c.state().free, m.c.state().needs, m.c.state().ram], [.6, .8, 32]); assert.ok(await until(() => m.c.state().top.length)); assert.deepEqual(m.c.state().top, [{ name: 'Chrome', gb: 3 }]);
  m.w.free = 1.1; m.c.poke(); assert.ok(await until(() => m.c.state().total >= 1), 'with little room it still works, one question at a time'); assert.equal(m.w.args[m.w.args.indexOf('-np') + 1], '1'); assert.ok(m.w.args.includes('q8_0')); assert.equal(m.w.top, 1); await m.c.dispose();
  const f = rig({ slow: 2500, rule: { freeMs: 300, settleMs: 300 } }); f.c.start(); assert.ok(await until(() => f.c.state().stage === 'working')); await sleep(200); f.w.free = .1;
  assert.ok(await until(() => f.w.running === 0, 7000)); assert.ok(await until(() => f.c.state().why === 'memory')); f.w.free = 20; assert.equal(f.c.quick(), 'memory', 'it does not come and go every few seconds'); assert.ok(f.c.state().again > Date.now()); await f.c.dispose();
});
// Khalid, 2026-12-28: "Its stuck between its starting and its waiting for free memory but it never actually starts"
test('what the model itself takes is not "full": loaded with 1.7 GB free it goes on at a tenth, answer after answer', async () => {
  const { w, c } = rig({ free: 1.7, ram: 15, slow: 200 }), was = c.spawn; let starts = 0; c.spawn = (e, a, o) => { if (a[0] === '-m') { starts++; w.free = .1; } return was(e, a, o); };
  c.start(); assert.ok(await until(() => c.state().total === 4)); assert.equal(starts, 1, 'started once'); assert.ok(!w.states.some((s) => s.stage === 'paused')); await c.dispose();
});
test('it does make room when the computer itself becomes slow, or when the model is pushed out of memory again and again', async () => {
  const { w, c } = rig({ free: 1.7, slow: 3000 }); c.start(); assert.ok(await until(() => c.state().stage === 'working')); const t = Date.now(); c.server.ready = t - 200000; c.late = [1, 2, 3, 4, 5].map((i) => t - i * 9000);
  assert.ok(await until(() => c.state().why === 'memory', 6000)); assert.equal(w.running, 0); await c.dispose();
  const k = rig({ free: 1.7 }); k.c.server = null; const S = { slots: 1, tight: true, way: 't1' }; k.c.pace(S, { tokens: 90, speed: .3 }); assert.equal(k.c.fullUntil, 0); k.c.pace(S, { tokens: 90, speed: .3 }); assert.ok(k.c.fullUntil > Date.now()); k.w.free = 9; assert.equal(k.c.quick(), 'memory'); k.c.fullAt -= 130000; assert.equal(k.c.quick(), '', 'he closed something big'); k.w.free = 3; assert.equal(k.c.quick(), 'memory'); k.c.set({ on: true }); assert.equal(k.c.quick(), '', 'his press means now');
});
test('which programs hold the memory: added up by name, largest first', () => {
  const G = 1024 ** 3; assert.deepEqual(sizes(`chrome|${G}\r\nchrome#1|${2 * G}\r\nJustHodl AI|${1.5 * G}\r\n_Total|${99 * G}\r\nIdle|0\r\nnotepad|1000\r\nMemory Compression|${Math.round(.6 * G)}`), [{ name: 'Chrome', gb: 3 }, { name: 'JustHodl', gb: 1.5 }, { name: 'Windows, squeezed memory', gb: .6 }]);
});
test('his assistant goes first: practice stops while it answers and goes on by itself right after', async () => {
  const { w, c } = rig({ slow: 1200 }); c.start(); assert.ok(await until(() => c.state().stage === 'working')); await sleep(100); w.giving = true; c.unload(); c.poke();
  assert.ok(await until(() => c.state().why === 'assistant')); assert.equal(w.running, 0); assert.equal(c.state().left, 4); await sleep(300); assert.equal(w.running, 0);
  w.giving = false; c.poke(); assert.ok(await until(() => c.state().total === 4), 'it goes on where it was'); await c.dispose();
});
test('a computer that is too small is told so and left alone, and borrows no problems', async () => {
  const { w, c, dir, D } = rig({ ram: 8 }); c.start(); assert.ok(await until(() => c.state().stage === 'cannot')); c.back = true; await c.sync(true); assert.equal(c.state().why, 'memory'); assert.equal(w.args, null); assert.ok(!fs.existsSync(path.join(dir, 'm.gguf.part'))); assert.equal(D.saved.length, 0); await c.dispose();
});
test('the switch stops it at once, stays off, and hands its problems back', async () => {
  const { w, c, D } = rig({ slow: 3000 }); c.start(); assert.ok(await until(() => w.running === 1 && c.state().stage === 'working')); assert.equal(Object.keys(D.lent).length, 4);
  const s = c.set({ on: false }); assert.equal(s.on, false); assert.ok(await until(() => w.running === 0, 1500)); assert.ok(await until(() => !Object.keys(D.lent).length)); assert.equal(c.state().stage, 'off'); assert.equal(w.p.on, false); assert.equal(D.saved.length, 0); await c.dispose();
});
test('heat: half the cores first, then a real break', async () => {
  const { c } = rig(), S = { way: 'p1', slots: 1, card: null, stops: new Set(), p: { kill() {} } }; for (let i = 0; i < 14; i++) c.pace(S, { tokens: 100, speed: 9 });
  for (let i = 0; i < 2; i++) c.pace(S, { tokens: 100, speed: 4 }); assert.equal(c.careful(), false); c.pace(S, { tokens: 100, speed: 4 }); assert.equal(c.careful(), true); assert.equal(c.quick(), '');
  c.hot('limit'); assert.equal(c.quick(), 'hot');
});
test('no line: the answers wait on disk and go out later, also after a restart', async () => {
  const { c, dir, D } = rig(); D.mail = D.mail; c.start(); assert.ok(await until(() => c.state().stage === 'working' || c.total)); D.down = true; assert.ok(await until(() => c.total === 4)); await c.dispose();
  const n = D.saved.length; assert.ok(n < 4); D.down = false; const again = rig({ dir, D }); again.c.start(); assert.ok(await until(() => D.saved.length === 4)); assert.equal(again.w.got.length, 0); assert.equal(again.c.pc, c.pc); await again.c.dispose();
});
// Khalid, 2026-12-28: "teach mine how to self evolve and self improve on its own non stop"
test('a newer version of itself: fetched, checked, laid on top, told to the record; a broken line keeps the one it has', async () => {
  const L = crypto.randomBytes(1200000), url = 'https://justhodl-ai.s3.amazonaws.com/code-ai/versions/', v1 = { name: 'round 1', sha256: sha(L), size: L.length, url: url + '1/version.gguf?X=1' };
  assert.ok(isLay(v1)); for (const bad of [{ url: 'https://justhodl-ai.evil.test/code-ai/versions/1' }, { url: 'http://justhodl-ai.s3.amazonaws.com/code-ai/versions/1' }, { size: 5e8 }, { name: '../x' }, { sha256: 'x' }]) assert.ok(!isLay({ ...v1, ...bad }));
  const D = desk(12), ask = D.mail; let now = v1; D.mail = async (b) => { const r = await ask(b); if (r.doc) r.doc.version = now; return r; };
  const { w, c, dir } = rig({ D, slow: 60, rule: { waitMs: 1 } }), plain = c.fetch, laid = files({ body: L }); let down = false; c.wants = function () { return this.units.length < 2 ? 3 : 0; }; c.R.syncMs = 10;
  c.fetch = async (u, o) => { if (!u.includes('/versions/')) return plain(u, o); if (down) throw new Error('no line'); return laid.fetch(u, o); };
  c.start(); assert.ok(await until(() => w.args && w.args.includes('--lora'))); assert.equal(w.args[w.args.indexOf('--lora') + 1], path.join(dir, layFile(v1))); assert.ok(await until(() => c.state().version === 'round 1' && D.mails.some((m) => m.computer.model === 'coder7b round 1')));
  down = true; now = { ...v1, name: 'round 2', sha256: 'ab'.repeat(32) }; assert.ok(await until(() => c.lay && c.lay.name === 'round 2')); assert.equal((await c.lay_()).name, 'round 1', 'the one it has goes on'); await c.dispose();
  const o = rig(); o.c.lay = null; assert.equal(await o.c.lay_(), null); o.c.start(); assert.ok(await until(() => o.w.args)); assert.ok(!o.w.args.includes('--lora')); await o.c.dispose();
});
test('nothing the model writes is run, written as a file or opened here', () => {
  const s = fs.readFileSync(path.join(__dirname, '../src/main/coding.js'), 'utf8');
  assert.doesNotMatch(s, /\beval\b|new Function|execFile|child_process'\)\.exec|\bfork\b|shell\s*:|executeJavaScript/); assert.equal((s.match(/this\.spawn\(/g) || []).length, 4, 'the program itself, its list of cards, the clean-up of one left behind, and the sizes of the programs');
});
