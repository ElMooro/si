// How good are the marks? node doubts.js <set dir> <first.json> <second.json>: of the numbers, names and tickers the first reading got
// wrong, how many are marked; and how many marks stand on words that were right. "truth" as the first reading is a perfect text.
const fs = require('node:fs'), T = require('../src/shared/transcript-check.js'), { truth } = require('./score.js');
const [dir, one, two, three] = process.argv.slice(2), read = (f) => JSON.parse(fs.readFileSync(f, 'utf8')), S2 = read(two), S3 = three && read(three), S1 = one === 'truth' ? null : read(one);
const lines = (segs) => { const out = []; let at = 0, cur = ''; for (const s of segs) { if (cur && cur.length + s[2].length > 300) { out.push([at, cur]); cur = ''; } if (!cur) at = s[0]; cur += (cur ? ' ' : '') + s[2]; } if (cur) out.push([at, cur]); return out; };
const sum = {};
for (const f of Object.keys(S2.files)) {
  const g = (sum[f.slice(0, 4)] ||= { words: 0, marks: 0, good: 0, by: {}, wrong: { number: [0, 0], name: [0, 0], code: [0, 0] } }), t = truth(dir, f), A = T.sounds(t.text);
  let L = S1 ? lines(S1.files[f]) : null;
  if (!S1) { const B = T.sounds(S2.files[f].map((s) => s[2]).join(' ')), o = T.align(A, B).filter((x) => x[4] && x[1] - x[0] > 4); const from = A[o[0][0]].from, to = A[o[o.length - 1][1] - 1].to; L = lines(t.text.slice(from, to).split(/(?<=[.!?]) /).map((x, i) => [i * 5000, 0, x])); }
  let M = T.compare(L, S2.files[f]).doubts; if (S3) M = T.agreed(L, M, S3.files[f]); const B = []; L.forEach((l, n) => T.sounds(l[1]).forEach((w) => { w.line = n; B.push(w); }));
  const ops = T.align(A, B), right = new Uint8Array(B.length), ra = new Int32Array(A.length).fill(-1), near = new Int32Array(A.length); let lo = 0, hi = ops.length;
  while (lo < hi && !(ops[lo][4] && ops[lo][1] - ops[lo][0] >= 4)) lo++; while (hi > lo && !(ops[hi - 1][4] && ops[hi - 1][1] - ops[hi - 1][0] >= 4)) hi--;
  for (const [a0, a1, b0, b1, same] of ops) for (let i = a0; i < a1; i++) near[i] = Math.min(B.length - 1, same ? b0 + i - a0 : Math.min(b1, b0 + i - a0));
  for (const [a0, a1, b0, b1, same] of ops.slice(lo, hi)) if (same) for (let i = 0; i < b1 - b0; i++) { right[b0 + i] = 1; ra[a0 + Math.min(i, a1 - a0 - 1)] = 1; }
  const over = (w) => M.some((d) => d.line === w.line && d.from < w.to + 2 && d.to > w.from - 2);
  g.words += B.length; g.marks += M.length;
  for (const d of M) { const ws = B.map((w, i) => [w, i]).filter(([w]) => w.line === d.line && w.from < d.to && w.to > d.from); const bad = ws.some(([, i]) => !right[i]); if (/^20\d\b/.test(d.said) || /^20(?:1\d|20)\b/.test(d.said) && S1) { g.marks--; continue; } g.good += bad; const b = (g.by[d.kind] ||= [0, 0]); b[0]++; b[1] += bad; if (process.env.SHOW && !bad) console.log(`  not needed ${d.kind}: "${d.said}" / "${d.maybe}"`); }
  const a0 = ops[lo][0], a1 = ops[hi - 1][1], miss = (kind, i0, i1, word) => { let ok = true, hit = false; for (let i = i0; i < i1; i++) { if (ra[i] < 0) { ok = false; for (const k of [near[i] - 1, near[i], near[i] + 1]) if (B[k] && over(B[k])) hit = true; } } if (!ok) { g.wrong[kind][0]++; g.wrong[kind][1] += hit; if (process.env.SHOW && !hit) console.log(`  not marked ${kind}: ${word}`); } };
  const torn = (i) => t.marks.some((m) => m[2] === 'torn' && A[i].from < m[1] && A[i].to > m[0]);
  for (let i = a0; i < a1; i++) if (A[i].num && !torn(i) && !(/^[01]$/.test(A[i].w) && !/\d/.test(t.text.slice(A[i].from, A[i].to)))) miss('number', i, i + 1, t.text.slice(A[i].from - 15, A[i].to + 8));
  for (const [x, y, kind] of t.marks) { if (kind === 'torn') continue; let p = -1, q = -1; for (let i = a0; i < a1; i++) if (A[i].from < y && A[i].to > x) { if (p < 0) p = i; q = i + 1; } if (p >= 0) miss(kind, p, q, t.text.slice(x, y)); }
}
const p = (x) => `${x[1]} of ${x[0]}`;
for (const [g, s] of Object.entries(sum)) console.log(`DOUBTS ${(one.split('/').pop() + ' + ' + two.split('/').pop() + (three ? ' + ' + three.split('/').pop() : '')).replace(/heard-|\.json/g, '')} ${g}: wrong and marked: numbers ${p(s.wrong.number)}, names ${p(s.wrong.name)}, tickers ${p(s.wrong.code)}; marks ${s.marks} in ${s.words} words, on a real mistake ${s.good}; ${Object.entries(s.by).map(([k, v]) => k + ' ' + p(v)).join(', ')}`);
