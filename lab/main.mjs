import { createRequire } from 'node:module';
import { execFile, execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import zlib from 'node:zlib';
import os from 'node:os';
const require = createRequire(import.meta.url), D = path.resolve('desktop'), S = path.join(D, 'src/main/assistant');
const { Assistant } = require(path.join(S, 'assistant.js')), { Web } = require(path.join(S, 'web.js')), { Memory } = require(path.join(S, 'memory.js')), { Model } = require(path.join(S, 'model.js')), { check } = require(path.join(S, 'check.js')), { LIST } = require(path.join(S, 'series.js'));
const { QUESTIONS, CLAIMS, grade } = require(path.join(S, 'exam.js')), { SymbolIndex, buildSymbolIndex } = require(path.join(D, 'src/main/symbols.js'));
const [OUT, job, arg] = process.argv.slice(2), PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';
const only = (process.env.ONLY || '').split(',').filter(Boolean);
const pass = JSON.parse(execFileSync('python3', ['-c', `import sys,json;sys.path.insert(0,'aws/shared');import jh_pass;print(json.dumps(jh_pass.headers('${PROXY}/series')))`]).toString());
const s3 = (k) => new Promise((res) => execFile('aws', ['s3', 'cp', `s3://justhodl-dashboard-live/${k}`, '-', '--quiet'], { maxBuffer: 3e8, encoding: 'buffer' }, (e, o) => { if (e || !o.length) return res(null); try { let b = o; if (b[0] === 0x1f) b = zlib.gunzipSync(b); res(JSON.parse(b.toString())); } catch (x) { res(null); } }));
const kept = new Map(), fetchDoc = async (k) => { if (!kept.has(k)) kept.set(k, s3(k)); return kept.get(k); };
const jk = new Map(), fetchJson = async (u) => { if (jk.has(u)) return jk.get(u); let d = null; for (let i = 0; i < 3 && !d; i++) { try { const r = await fetch(u, { headers: pass, signal: AbortSignal.timeout(60000) }); if (r.ok) d = await r.json(); else { console.log('json', r.status, u.slice(0, 160)); if (r.status < 500 && r.status !== 429) break; } } catch (e) { console.log('json', e.message, u.slice(0, 160)); } } jk.set(u, d); return d; };
execFileSync('node', [path.join(D, 'scripts/build-assistant.mjs'), '--index', 'lab/app-index.json'], { stdio: 'inherit' });
const catalog = JSON.parse(fs.readFileSync(path.join(D, 'build/assistant/catalog.json'))), sym = buildSymbolIndex(await fetchDoc('data/smart-money-footprints/stocks.json'), await fetchDoc('data/smart-money-footprints/etfs.json'));
console.log('symbols', sym.length); const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'as-')), memory = new Memory({ dir });
// The terms of the world chip sales figures: only an AI on his own machine. This isn't it, so they stay out of every test here.
const skip = (k) => /wsts/i.test(k), web = new Web({ fetch, log: console.log });
const make = (model) => new Assistant({ fetchDoc, fetchJson, proxy: PROXY, model, memory, web, catalog, symbols: () => sym, log: console.log, skip });
const X = (A) => ({ doc: fetchDoc, points: async (sid) => A.series.points(LIST.find((s) => s.id === sid) || { src: 'y', id: sid, n: sid, unit: '$', re: /$^/ }, true) });
const save = (f, x) => fs.writeFileSync(path.join(OUT, f), JSON.stringify(x, null, 1));
const need = async (Q, A) => { try { return Q.need ? await Q.need(X(A)) : null; } catch (e) { return 'ERR ' + e.message; } };
const extraQ = fs.existsSync('lab/extra.txt') ? fs.readFileSync('lab/extra.txt', 'utf8').split('\n').filter(Boolean) : [];
if (job === 'facts') {
  const A = make(null), out = [];
  for (const Q of [...QUESTIONS, ...extraQ.map((q, i) => ({ id: 'x' + i, q }))]) { const t = Date.now(), n = await need(Q, A), b = Q.before, G = await A.gather(b ? b.q + ' ' + Q.q : Q.q).catch((e) => ({ err: e.stack })); out.push({ id: Q.id, q: Q.q, kind: A.route(Q.q), need: String(JSON.stringify(n, (k, v) => (v instanceof RegExp ? String(v) : v))), docs: G.docs, missing: G.missing, err: G.err, ms: Date.now() - t, facts: (G.facts || []).map((f) => `${f.t} (${f.n}, ${f.d})`) }); }
  save('facts.json', out);
  const C = []; for (const [t, w] of CLAIMS) { const r = await check(t, { seen: Date.now(), get: (s) => A.series.points(s, true) }); C.push({ t, w, v: r.v, why: r.why, own: r.own }); } save('claims.json', C);
  const W = []; for (const q of (process.env.WEBQ || 'why did gold fall this week|what is moving the dollar this week|why is bitcoin falling|S&P 500 stock market today|oil price news|US inflation report|Treasury yields this week|mortgage rates|VIX volatility|silver price|Nasdaq tech stocks December|unemployment rate report|euro dollar exchange rate|Nikkei Japan stocks').split('|')) { const r = await web.search(q, { days: 14, about: true }); const o = []; for (const x of r.filter((y) => y.kind !== 'headline').slice(0, 4)) { const y = await web.open(x, q); const lines = []; for (const t of y.lines) { const c = await check(t, { seen: x.day ? Date.parse(x.day) + 64800000 : Date.now(), get: (s) => A.series.points(s, true) }); lines.push([c.v, t, c.why, c.own]); } o.push({ ...x, text: undefined, lines }); } const h = []; for (const x of r.filter((y) => y.kind === 'headline').slice(0, 12)) { const c = await check(x.title, { seen: x.day ? Date.parse(x.day) + 64800000 : Date.now(), get: (s) => A.series.points(s, true) }); h.push([c.v, x.title, x.by, x.day, c.why, c.own]); } W.push({ q, n: r.length, pages: o, h }); } save('web.json', W); await web.feeds(); save('feeds.json', web.fed.R.map((r) => [r.by, r.u, r.s, r.L.length, r.L[0] && r.L[0].day, r.L[0] && r.L[0].title, r.L[0] && (r.L[0].sum || '').slice(0, 120)]));
}
if (['bench', 'ask', 'think'].includes(job)) {
  const M = JSON.parse(fs.readFileSync('lab/models.json'))[arg], md = path.join(os.homedir(), 'models'); fs.mkdirSync(md, { recursive: true });
  execFileSync('node', [path.join(D, 'scripts/get-llama.mjs')], { stdio: 'inherit' });
  const model = new Model({ dir: md, runtime: path.join(D, 'build/coding'), fetch, what: { ramGb: 4, ...M }, log: console.log, idleMs: 9e9, extra: ['-t', '4'] }); let t = Date.now(); if (!await model.bring()) { console.log('no model'); process.exit(1); } console.log('fetched', Math.round((Date.now() - t) / 1000), 's'); t = Date.now(); await model.open(); console.log('open', Date.now() - t, 'ms');
  const A = make(model), out = [], speeds = []; const ask0 = model.ask.bind(model); model.ask = async (...a) => { const r = await ask0(...a); speeds.push([r.read, r.readSpeed, r.tokens, r.speed]); return r; };
  if (job === 'think') {
    const R = [], short = (a) => ({ q: a.q, s: Math.round(a.ms / 1000), tally: a.tally, dropped: a.dropped, again: a.again, empty: a.empty, parts: a.parts.map((p) => [p.t, p.v, p.f.map((n) => (a.sources[n - 1] || {}).n).join(', ')]), used: (a.sources || []).map((x) => [x.n, x.d, x.t.slice(0, 200), x.v]), claims: (a.claims || []).slice(0, 22).map((c) => [c.v, c.by, c.t.slice(0, 200), c.why, c.own]), raw: a.raw });
    for (const q of ['Research why the dollar is rising this month', 'Research why gold fell in the last three months', 'What do analysts expect for the S&P 500 in 2027?', 'Research why bitcoin has fallen this year', 'Research what is going on with Nvidia stock', 'Look up what the Fed is expected to do in January']) { R.push(short(await A.ask(q, { mode: 'research' }))); save('think.json', R); console.log(q, R[R.length - 1].s + 's'); }
    for (const g of ['Write me a report on gold: where it stands, how it got here and what drives it now', 'Compare Nvidia and AMD for me: business, price and what could go wrong', 'Is a crash like 2008 coming? Look at my tools and at what others say']) { const P = await A.plan(g), S = []; for (const x of P.steps) { const a = await A.ask(x.q, { mode: x.web ? 'research' : 'ask' }); S.push({ ...x, a }); } const sum = await A.sum(g, S); R.push({ g, title: P.title, steps: S.map((x) => ({ web: x.web, ...short(x.a) })), sum: sum.parts.map((p) => p.t) }); save('think.json', R); console.log(P.title); }
    model.dispose(); setTimeout(() => process.exit(0), 500);
  } else {
  for (const Q of [...(job === 'bench' ? QUESTIONS : []), ...extraQ.map((q, i) => ({ id: 'x' + i, q, part: 'extra' }))]) { if (only.length && !only.includes(Q.id)) continue; try { const n = await need(Q, A), a = await A.ask(Q.q, { chat: Q.before ? [Q.before] : [] }), g = Q.part === 'extra' ? {} : grade(Q, a, n); out.push({ id: Q.id, part: Q.part, q: Q.q, ok: g.ok, why: g.why, kind: a.kind, a: a.parts.map((p) => p.t).join(' '), parts: a.parts, tally: a.tally, claims: (a.claims || []).slice(0, 14), again: a.again, plain: a.plain, dropped: a.dropped, raw: a.raw, ms: a.ms, src: (a.sources || []).map((s) => s.n + ' ' + s.d + ': ' + s.t.slice(0, 160)) }); console.log(g.ok ? 'ok  ' : 'MISS', Q.id, Math.round(a.ms / 1000) + 's', g.ok ? '' : g.why); } catch (e) { console.log('ERR', Q.id, e.stack); out.push({ id: Q.id, part: Q.part, ok: false, why: 'ERR ' + e.message }); } save('answers.json', out); }
  const by = {}; for (const o of out) { const b = by[o.part] || (by[o.part] = [0, 0]); b[1]++; if (o.ok) b[0]++; } const md_ = (L) => L.slice().sort((a, b) => a - b)[Math.floor(L.length / 2)];
  save('score.json', { arg, by, ok: out.filter((o) => o.ok).length, of: out.length, again: out.filter((o) => o.again).length, plain: out.filter((o) => o.plain).length, dropped: out.reduce((a, o) => a + (o.dropped || 0), 0), read: md_(speeds.map((s) => s[0])), readSpeed: md_(speeds.map((s) => s[1])), speed: md_(speeds.map((s) => s[3])), ms: md_(out.map((o) => o.ms || 0)) }); console.log(fs.readFileSync(path.join(OUT, 'score.json'), 'utf8')); model.dispose(); setTimeout(() => process.exit(0), 500);
  }
}
