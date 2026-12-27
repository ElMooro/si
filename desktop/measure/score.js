// How right the words came out: node score.js <set dir> <heard.json>…   Prints counts only; the texts are public (see prepare.sh).
const fs = require('node:fs'), path = require('node:path'), T = require('../src/shared/transcript-check.js');
const NAMES = new Set(['PERSON', 'ORG', 'GPE', 'PRODUCT', 'LOC', 'NORP', 'FAC', 'EVENT']), CODES = new Set(['ABBREVIATION', 'ALPHANUMERIC']);
const UNITS = new Set(['percent', 'dollar', 'million', 'billion', 'trillion', 'thousand', 'basis', 'x']);
// a known text with, for each of its words, what it is
function truth(dir, file) {
  let text = '', marks = [];
  if (file.startsWith('talk-')) {
    text = JSON.parse(fs.readFileSync(path.join(dir, 'market-speech.json'), 'utf8')).texts.join(' ');
    const names = /\b(?:Wyckoff|Jerome Powell|Christopher Waller|Michelle Bowman|Stephen Miran|Jeffrey Schmid|Lehman Brothers|Bear Stearns|JPMorgan|Bank of Japan|Baltic Exchange|Hyman Minsky|Zoltan Pozsar|Perry Mehrling|Treasury General Account|Bitcoin|Ethereum|Solana|Eurodollar)\b/g;
    const codes = /\b(?:SPY|QQQ|NVDA|AMD|TLT|HYG|SOFR|CPI|PCE|RSI|MACD|VIX|CME|TSLA|PLTR|MSFT|SKEW|MOVE|ISM|CCC|TED|FRA|OIS|S&P)\b/g;
    for (const m of text.matchAll(names)) marks.push([m.index, m.index + m[0].length, 'name']);
    for (const m of text.matchAll(codes)) marks.push([m.index, m.index + m[0].length, 'code']);
  } else {
    const id = file.slice(5, -4), tags = JSON.parse(fs.readFileSync(path.join(dir, id + '.wer_tag.json'), 'utf8')), rows = fs.readFileSync(path.join(dir, id + '.nlp'), 'utf8').trim().split('\n').slice(1), open = new Map();
    for (const r of rows) {
      const c = r.split('|'), w = c[0]; if (/^<.*>$/.test(w)) continue;
      const from = text.length; text += w + (c[4] || '') + ' ';
      if (/YEAR/.test(c[6]) && /^\d{3}$/.test(w)) marks.push([from, from + w.length, 'torn']);   // the set itself lost a digit of some years
      for (const k of (c[7] || '').match(/\d+/g) || []) { const e = (tags[k] || {}).entity_type; const kind = NAMES.has(e) && /^[A-Z]/.test(w) ? 'name' : CODES.has(e) && /[A-Z]/.test(w) ? 'code' : ''; if (!kind) continue; const o = open.get(k); if (o && o[2] === kind) o[1] = from + w.length; else { const m = [from, from + w.length, kind]; open.set(k, m); marks.push(m); } }
    }
  }
  return { text, marks };
}
function score(dir, res) {
  const sum = {}, group = (g) => (sum[g] ||= { torn: [0, 0], words: 0, wrong: 0, missed: 0, added: 0, swapped: 0, number: [0, 0], name: [0, 0], code: [0, 0], bad: [] });
  for (const [file, segs] of Object.entries(res.files)) {
    const g = group(file.startsWith('talk-') ? 'talk' : 'calls'), t = truth(dir, file), A = T.sounds(t.text), B = T.sounds(segs.map((s) => s[2]).join(' ')), ops = T.align(A, B);
    // the call's sound starts and ends inside its text: only what stands between the first and the last words both have counts
    let lo = 0, hi = ops.length; if (file.startsWith('call-')) { while (lo < hi && !(ops[lo][4] && ops[lo][1] - ops[lo][0] >= 4)) lo++; while (hi > lo && !(ops[hi - 1][4] && ops[hi - 1][1] - ops[hi - 1][0] >= 4)) hi--; }
    const right = new Uint8Array(A.length); let first = Infinity, last = 0;
    for (const [a0, a1, b0, b1, same] of ops.slice(lo, hi)) {
      const p = a1 - a0, q = b1 - b0; first = Math.min(first, a0); last = Math.max(last, a1); g.words += p;
      if (!same && t.marks.some((m) => m[2] === 'torn' && A[a0] && a1 > a0 && m[0] >= A[a0].from && m[1] <= A[a1 - 1].to)) { right.fill(1, a0, a1); continue; }
      if (same) { right.fill(1, a0, a1); continue; }
      const sw = Math.min(p, q); g.swapped += sw; g.missed += p - sw; g.added += q - sw; g.wrong += Math.max(p, q);
    }
    for (let i = first; i < last; i++) if (A[i].num) {
      let j = i + 1; while (j < last && UNITS.has(A[j].w)) j++;
      if (/^[01]$/.test(A[i].w) && !/\d/.test(t.text.slice(A[i].from, A[i].to))) continue;     // "one of them" is no number
      let ok = 1; for (let k = i; k < j; k++) ok &= right[k]; g.number[0]++; g.number[1] += ok;
      if (!ok) g.bad.push(['number', t.text.slice(A[i].from - 20, A[j - 1].to + 12)]);
    }
    for (const [f, to, kind] of t.marks) {
      let n = 0, ok = 1; for (let i = first; i < last; i++) if (A[i].from < to && A[i].to > f) { n++; ok &= right[i]; }
      if (n) { g[kind][0]++; g[kind][1] += ok; if (!ok) g.bad.push([kind, t.text.slice(f, to)]); }
    }
  }
  return sum;
}
const pc = (a, b) => (b ? (100 * a / b).toFixed(1) : '-').padStart(6);
if (require.main === module) {
  const [dir, ...files] = process.argv.slice(2);
  for (const f of files) { const r = JSON.parse(fs.readFileSync(f, 'utf8')), s = score(dir, r); for (const [g, x] of Object.entries(s)) { console.log(`SCORE ${(r.model.split('/').pop() + ' x' + r.speed).padEnd(40)} ${g.padEnd(6)} words wrong ${pc(x.wrong, x.words)}%  numbers right ${pc(x.number[1], x.number[0])}% of ${x.number[0]}  names ${pc(x.name[1], x.name[0])}% of ${x.name[0]}  tickers and codes ${pc(x.code[1], x.code[0])}% of ${x.code[0]}  | ${(r.bytes / 1e6).toFixed(0)} MB, ${(r.sound / r.took).toFixed(1)}x`); if (process.env.SHOW) for (const b of x.bad.slice(0, +process.env.SHOW)) console.log('   ', b[0], '|', b[1]); } }
}
module.exports = { truth, score };
