// The coding practice on a computer whose memory is nearly full, as Khalid's laptop is (Dec 28: "Its stuck between its starting and its
// waiting for free memory but it never actually starts"). Other programs here: some hold memory they keep using, some hold memory nobody
// looks at, as tabs in the background do. A touch of such a cold part is measured the whole time: that is what switching to another
// program feels like. JH_FREE = GB free before it starts, JH_HOT = GB in use all the time, JH_RULE = other rules, JH_MIN = minutes.
import { createRequire } from 'node:module';
import { mkdirSync } from 'node:fs';
import { cpus, totalmem, freemem } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawn, execFileSync } from 'node:child_process';
const require = createRequire(import.meta.url), here = dirname(fileURLToPath(import.meta.url)), { Coding, MODEL } = require('../src/main/coding.js'), { bring } = require('../src/main/bigfile.js');
const GB = 2 ** 30, env = process.env, FREE = +(env.JH_FREE || 2.3), HOT = +(env.JH_HOT || 3), MIN = +(env.JH_MIN || 8), dir = env.JH_CODING_DIR || join(here, '..', 'crowded-dir'), sleep = (ms) => new Promise((r) => setTimeout(r, ms)), free = () => freemem() / GB, t0 = Date.now(), at = () => ((Date.now() - t0) / 1000).toFixed(0).padStart(4);
mkdirSync(dir, { recursive: true });
let bad = 0; const ok = (c, t) => { console.log((c ? 'PASS ' : 'FAIL ') + t); if (!c) bad++; };
await bring({ fetch: (u, o) => fetch(u, o), what: MODEL, dir, log: console.log });
console.log(`${cpus().length} threads, ${(totalmem() / GB).toFixed(1)} GB, ${free().toFixed(1)} GB free before the other programs`);
const PROGRAM = `const c=require('crypto'),k=[],P=4096;let i=0;const touch=(n)=>{const t=process.hrtime.bigint();let s=0;for(let j=0;j<n&&k.length;j++){const b=k[i++%k.length];for(let p=0;p<b.length;p+=P)s+=b[p]}return Number(process.hrtime.bigint()-t)/1e6};
process.on('message',(m)=>{if(m.add){for(let j=0;j<m.add;j++)k.push(c.randomBytes(32<<20));process.send({n:k.length})}if(m.touch)process.send({ms:touch(m.touch)});if(m.hot)setInterval(()=>touch(k.length),2000)});`;
const program = () => { const p = spawn(process.execPath, ['-e', PROGRAM], { stdio: ['ignore', 'inherit', 'inherit', 'ipc'] }); return { p, ask: (m) => new Promise((r) => { p.once('message', r); p.send(m); }) }; };
const hot = [program(), program()], cold = [program(), program(), program(), program()];
for (const h of hot) { await h.ask({ add: Math.round(HOT * 16) }); h.p.send({ hot: true }); }
for (let i = 0; free() > FREE && i < 2000; i++) await cold[i % 4].ask({ add: free() > FREE + 1 ? 4 : 1 });
await sleep(4000);
const look = async () => { const w = cold[Math.floor(Math.random() * 4)], a = await w.ask({ touch: 10 }); return Math.round(a.ms); };      // 320 MB of something not looked at for a while
const before = []; for (let i = 0; i < 6; i++) { before.push(await look()); await sleep(1500); }
console.log(`other programs in place: ${free().toFixed(1)} GB free; looking at 320 MB of an idle one takes ${before.join(', ')} ms`);
const say = (q) => `<|im_start|>system\nYou are a careful programmer. Answer with code in one block and very few words.<|im_end|>\n<|im_start|>user\n${q}<|im_end|>\n<|im_start|>assistant\n`;
const Q = ['merges two sorted lists', 'finds the longest palindrome in a text', 'parses a CSV line with quotes', 'counts words and returns the ten most frequent', 'computes a moving average', 'validates an e-mail address', 'finds all primes below n', 'reverses a linked list', 'groups rows by a key and sums a column', 'does a binary search', 'turns a roman number into an integer', 'flattens a nested list'];
const units = Array.from({ length: 200 }, (_, i) => ({ u: 'q-' + i, kind: 'test', prompt: say(`Write a ${['Python', 'JavaScript', 'Go', 'Java'][i % 4]} function that ${Q[i % 12]}. Then write three tests for it. Mind empty input and very long input.`), most: 260 }));
const lent = new Set(), saved = [];
const mail = async (b) => { for (const a of b.answers) saved.push({ ...a, at: Date.now() }); const give = units.filter((u) => !lent.has(u.u)).slice(0, b.want); give.forEach((u) => lent.add(u.u)); return { ok: true, status: 200, doc: { units: give, auto: true, computers: [] } }; };
let prefs = { on: true }, last = ''; const flips = [];
const c = new Coding({ dir, runtime: join(here, '..', 'build', 'coding'), fetch: (u, o) => fetch(u, o), mail, prefs: { get: () => prefs, set: (x) => { prefs = { ...prefs, ...x }; } }, power: { idleSeconds: () => +(env.JH_IDLE || 0), battery: () => ({ on: false }) }, name: 'test machine', log: (t) => console.log(at(), 'log:', t), rule: { syncMs: 3000, sendN: 1, ...JSON.parse(env.JH_RULE || '{}') },
  onChange: (s) => { const x = s.stage + (s.why ? ' ' + s.why : ''); if (x !== last) { last = x; flips.push([Math.round((Date.now() - t0) / 1000), x]); } } });
const start = Date.now(), during = []; c.start(); let low = 99, n = 0; const frees = [];
while (Date.now() - start < MIN * 60000) {
  await sleep(1000); const f = free(); frees.push(f); low = Math.min(low, f);
  if (++n % 15 === 0) { const ms = await look(); during.push(ms); console.log(at(), `${last}; free ${f.toFixed(2)}; answers ${c.state().total}; speed ${c.state().speed}; look ${ms} ms`); }
}
const secs = (Date.now() - start) / 1000, words = saved.reduce((a, x) => a + x.tokens, 0), mid = (l) => [...l].sort((a, b) => a - b)[Math.floor(l.length / 2)];
await c.sync(true); let sizes = ''; if (process.platform === 'win32') { try { sizes = execFileSync('powershell', ['-NoProfile', '-Command', "Get-Process | Sort-Object WorkingSet64 -Descending | Select-Object -First 9 | ForEach-Object { $_.ProcessName + ' ' + [math]::Round($_.WorkingSet64/1MB) + ' of ' + [math]::Round($_.PrivateMemorySize64/1MB) }"]).toString().replace(/\r?\n/g, '; '); } catch (e) { sizes = e.message; } }
await c.biggest(); console.log('as the page names them:', JSON.stringify(c.top)); console.log('changes:', flips.map((x) => x.join(' ')).join(' | ')); console.log('programs (in memory of own, MB):', sizes);
console.log(`RESULT free ${FREE} hot ${HOT}: ${saved.length} answers, ${words} words in ${Math.round(secs)} s = ${(words / secs).toFixed(1)} a second; free while it ran ${mid(frees).toFixed(2)}, lowest ${low.toFixed(2)}; a look at an idle program before ${mid(before)} ms, meanwhile ${mid(during)} ms, longest ${Math.max(...during)} ms`);
if (env.JH_NEED) ok(saved.length >= +env.JH_NEED, `${saved.length} answers finished with only ${FREE} GB free`);
await c.dispose(); for (const x of [...hot, ...cold]) x.p.kill(); console.log(bad ? `${bad} FAILED` : 'done'); process.exit(bad ? 1 : 0);
