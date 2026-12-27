// The coding practice with the real program and a real model, on the kind of computer it is meant for. JH_CODING_REAL=1 uses the very
// model the app fetches; otherwise a small one of the same family. The record is a stand-in on this machine; nothing the model writes is run.
import { createRequire } from 'node:module';
import { mkdtempSync, readFileSync, existsSync, rmSync } from 'node:fs';
import { tmpdir, cpus, totalmem, freemem } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { execFileSync, spawn } from 'node:child_process';
const require = createRequire(import.meta.url), here = dirname(fileURLToPath(import.meta.url)), { Coding, MODEL } = require('../src/main/coding.js');
const real = process.env.JH_CODING_REAL === '1', dir = process.env.JH_CODING_DIR || mkdtempSync(join(tmpdir(), 'jh-coding-')), sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const model = real ? MODEL : { name: 'small', file: 'small.gguf', size: 491400064, sha256: '1d9614638d18024d0fbb36575a15f1302a3adf044df10345688ec4f6e1c4ff32', url: 'https://huggingface.co/Qwen/Qwen2.5-Coder-0.5B-Instruct-GGUF/resolve/main/qwen2.5-coder-0.5b-instruct-q4_k_m.gguf' };
let bad = 0; const ok = (c, t) => { console.log((c ? 'PASS ' : 'FAIL ') + t); if (!c) bad++; };
const until = async (f, ms) => { const t = Date.now(); while (Date.now() - t < ms) { if (await f()) return true; await sleep(100); } return false; };
const say = (q) => `<|im_start|>system\nYou are a careful programmer. Answer with code in one block and very few words.<|im_end|>\n<|im_start|>user\n${q}<|im_end|>\n<|im_start|>assistant\n`;
const Q = ['Write a Python function add(a, b) that returns their sum.', 'Write a JavaScript function last(list) that returns the last item.', 'Write a Go function Max(a, b int) int.', 'Write a SQL query that counts the rows of a table named visits.', 'Write a Bash line that prints the number of files in a folder.', 'Write a Python function is_even(n).', 'Write a Rust function square(x: i64) -> i64.', 'Write a CSS rule that centers text in a p element.'];
const units = Q.map((q, i) => ({ u: 'q-' + i, kind: 'test', prompt: say(q), most: 160 })), lent = new Set(), saved = [];
// JH_CODING_LIVE: the real record, borrowed from as a test computer that is in no list of his (cloudflare ai-practice.js)
const live = process.env.JH_CODING_LIVE ? JSON.parse(readFileSync(process.env.JH_CODING_LIVE, 'utf8')) : null, LIVE_N = +process.env.JH_CODING_N || 24;
if (live) {
  let given = 0, sent = 0, kinds = {}; const c = new Coding({ dir, runtime: join(here, '..', 'build', 'coding'), fetch: (u, o) => fetch(u, o), model: MODEL, name: 'test', version: 'test', log: (t) => console.log('  log:', t), power: { idleSeconds: () => 9999, battery: () => ({ on: false }) }, prefs: { get: () => ({ on: true }), set() {} }, rule: { syncMs: 20000, sendN: 6, memoryGb: 6, diskGb: 1 },
    mail: async (b) => { const r = await fetch(live.url, { method: 'PUT', headers: { 'Content-Type': 'application/json', ...live.headers }, body: JSON.stringify({ ...b, want: Math.max(0, Math.min(b.want, LIVE_N - given)) }) }), doc = await r.json().catch(() => null); if (!r.ok) console.log('  record says', r.status, doc && doc.error); else { given += doc.units.length; sent += b.answers.length; for (const u of doc.units) kinds[u.what + ' ' + u.kind] = 1; } return { ok: r.ok, status: r.status, doc }; } });
  c.pc = 'ffffffff' + Math.floor(Math.random() * 65536).toString(16).padStart(4, '0'); c.start();
  const until2 = async (f, ms) => { const t = Date.now(); while (Date.now() - t < ms) { if (f()) return true; await sleep(500); } return false; };
  ok(await until2(() => given > 0, 60000), 'the record lends problems'); const all = await until2(() => sent >= given && given >= Math.min(LIVE_N, given) && c.units.length === 0 && c.out.length === 0, 60 * 60000);
  ok(all, `every borrowed problem was answered and sent back: ${sent} of ${given}`); console.log(Object.keys(kinds).join(', ')); await c.dispose(); process.exit(bad ? 1 : 0);
}
const mail = async (b) => { saved.push(...b.answers); for (const u of b.drop) lent.delete(u); const give = units.filter((u) => !lent.has(u.u)).slice(0, b.want); give.forEach((u) => lent.add(u.u)); return { ok: true, status: 200, doc: { units: give, auto: false, computers: [{ pc: b.pc, ...b.computer }] } }; };
let prefs = { on: false };
const c = new Coding({ dir, runtime: join(here, '..', 'build', 'coding'), fetch: (u, o) => fetch(u, o), mail, prefs: { get: () => prefs, set: (x) => { prefs = { ...prefs, ...x }; } }, power: { idleSeconds: () => 0, battery: () => ({ on: false }) }, model, name: 'test machine', log: (t) => console.log('  log:', t), rule: { syncMs: 3000, sendN: 1, startFreeGb: process.env.JH_CODING_TIGHT ? 999 : real ? 4.5 : 1, tightFreeGb: process.env.JH_CODING_FULL ? .9 : 1, memoryGb: 6, diskGb: 1, freeGb: .3 } });
const programs = () => { try { return process.platform === 'win32' ? (execFileSync('tasklist', ['/FI', 'IMAGENAME eq llama-server.exe', '/FO', 'CSV', '/NH']).toString().match(/llama-server/g) || []).length : execFileSync('pgrep', ['-c', 'llama-server']).toString().trim() * 1; } catch (e) { return 0; } };
console.log(`${process.platform}, ${cpus().length} threads (${cpus()[0].model}), ${Math.round(totalmem() / 1e9)} GB, ${model.file}`);

// JH_CODING_FULL: another program holds nearly all the memory and sits idle, as a browser full of tabs does while he is away
let hog = null;
const fill = async () => {
  hog = spawn(process.execPath, ['-e', "const o=require('os'),c=require('crypto'),k=[];(function f(){for(let i=0;i<4&&o.freemem()>1.1*2**30;i++)k.push(c.randomBytes(64<<20));if(o.freemem()>1.1*2**30)setTimeout(f,5);else{console.log('full '+k.length*64+' MB held');setInterval(()=>k.length,1e6)}})()"], { stdio: ['ignore', 'pipe', 'inherit'] });
  await new Promise((r) => hog.stdout.once('data', (b) => { console.log(String(b).trim()); r(); })); console.log(`free now ${(freemem() / 2 ** 30).toFixed(1)} GB`);
};
c.start(); await sleep(1500); ok(c.state().stage === 'off' && !existsSync(join(dir, model.file)) && programs() === 0, 'switched off: nothing is fetched and nothing runs');
c.set({ on: true }); ok(await until(() => c.state().stage === 'fetching' && c.state().got > 3e7, 120000), 'switched on: the model is being fetched');
c.set({ on: false }); await sleep(2500); const part = existsSync(join(dir, model.file + '.part')); ok(part && c.state().stage === 'off', 'switched off in the middle: the part is kept'); c.set({ on: true });
if (process.env.JH_CODING_FULL) { await until(() => c.state().got > 4e9, 30 * 60000); await fill(); }
ok(await until(() => c.state().here, real ? 40 * 60000 : 10 * 60000), 'fetched to the end, fingerprint right'); const t0 = Date.now();
ok(await until(() => c.state().stage === 'working', 240000), `the model started in ${Math.round((Date.now() - t0) / 1000)} s`); ok(programs() === 1, 'one program is running');
if (process.platform === 'win32') { const p = execFileSync('powershell', ['-NoProfile', '-Command', '(Get-Process llama-server).PriorityClass']).toString().trim(); ok(p === 'BelowNormal', 'it runs behind his own programs: ' + p); }
const took = Date.now(); ok(await until(() => c.state().total >= units.length, real ? 25 * 60000 : 10 * 60000), 'every question was answered'); await c.sync(true);
const secs = (Date.now() - took) / 1000, words = saved.reduce((n, a) => n + a.tokens, 0);
ok(new Set(saved.map((a) => a.u)).size === units.length && saved.length === units.length, 'each answer arrived once'); ok(saved.filter((a) => /```|def |function|func |SELECT|fn /i.test(a.text)).length >= units.length - 1, 'the answers are code');
console.log(`speed: ${words} words in ${Math.round(secs)} s = ${(words / secs).toFixed(1)} a second, ${Math.round(units.length / secs * 3600)} answers an hour of this length`); console.log(saved[0] && saved[0].text.slice(0, 300));
ok(await until(() => programs() === 0, 90000), 'with nothing to do it leaves the memory');
units.push(...Q.map((q, i) => ({ u: 'r-' + i, kind: 'test', prompt: say(q + ' Explain every step at length.'), most: 900 }))); c.synced = 0; c.poke();
ok(await until(() => c.state().stage === 'working', 120000), 'new problems wake it'); const off = Date.now(); c.set({ on: false }); ok(await until(() => programs() === 0, 5000), `the switch stops it in ${((Date.now() - off) / 1000).toFixed(1)} s`); await sleep(1500); ok(![...lent].some((u) => u.startsWith('r-') && !saved.some((a) => a.u === u)), 'and its problems went back');
await c.dispose(); ok(programs() === 0, 'none left open'); if (hog) { console.log(`free at the end ${(freemem() / 2 ** 30).toFixed(1)} GB`); hog.kill(); } if (!process.env.JH_CODING_DIR) rmSync(dir, { recursive: true, force: true });
console.log(bad ? `${bad} FAILED` : 'all right'); process.exit(bad ? 1 : 0);
