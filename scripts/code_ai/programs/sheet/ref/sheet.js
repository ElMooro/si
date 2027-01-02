const fs = require('fs');
class Err { constructor(c) { this.c = c; } }
const bad = c => { throw new Err(c); };
function lex(s) {
  const out = [], re = /\s*(?:(\d+(?:\.\d+)?|\.\d+)|"([^"]*)"|([A-Za-z_][A-Za-z_0-9]*)|(<>|<=|>=|[-+*\/^&=<>(),:]))/y;
  let i = 0; s = s.trimEnd();
  while (i < s.length) { re.lastIndex = i; const m = re.exec(s); if (!m) bad('#ERROR!'); i = re.lastIndex; out.push(m[1] ? ['n', +m[1]] : m[2] !== undefined ? ['s', m[2]] : m[3] ? ['w', m[3].toUpperCase()] : ['o', m[4]]); }
  return out;
}
const CELL = /^([A-Z]+)([1-9]\d*)$/;
const FN = ['SUM', 'AVERAGE', 'MIN', 'MAX', 'IF', 'ROUND', 'COUNT', 'SUMIF'];
function parse(s) {
  const T = lex(s); let i = 0;
  const is = (...v) => T[i] && T[i][0] === 'o' && v.includes(T[i][1]) ? T[i++][1] : null;
  const LV = [['=', '<>', '<', '<=', '>', '>='], ['&'], ['+', '-'], ['*', '/']];
  function ex(l) { if (l === 4) return un(); let a = ex(l + 1), o; while ((o = is(...LV[l]))) a = [o, a, ex(l + 1)]; return a; }
  function un() { if (is('-')) return ['neg', un()]; if (is('+')) return un(); return pow(); }
  function pow() { const a = atom(); return is('^') ? ['^', a, un()] : a; }
  function atom() {
    if (is('(')) { const e = ex(0); if (!is(')')) bad('#ERROR!'); return e; }
    const t = T[i++]; if (!t || t[0] === 'o') bad('#ERROR!');
    if (t[0] === 'n' || t[0] === 's') return ['v', t[1]];
    if (is('(')) { const a = []; if (!is(')')) { do a.push(arg()); while (is(',')); if (!is(')')) bad('#ERROR!'); } if (!FN.includes(t[1])) bad('#NAME?'); return ['f', t[1], a]; }
    if (t[1] === 'TRUE' || t[1] === 'FALSE') return ['v', t[1] === 'TRUE'];
    if (!CELL.test(t[1])) bad('#NAME?'); return ['c', t[1]];
  }
  function arg() { if (T[i] && T[i][0] === 'w' && T[i + 1] && T[i + 1][1] === ':' && T[i + 1][0] === 'o') { const a = T[i][1], b = (T[i + 2] || [])[1]; i += 3; if (!CELL.test(a) || !CELL.test(b)) bad('#ERROR!'); return ['a', a, b]; } return ex(0); }
  const e = ex(0); if (i < T.length) bad('#ERROR!'); return e;
}
const col = s => [...s].reduce((n, c) => n * 26 + c.charCodeAt(0) - 64, 0);
const let_ = n => { let s = ''; while (n) { n--; s = String.fromCharCode(65 + n % 26) + s; n = Math.floor(n / 26); } return s; };
function area(e) { const [, a, b] = e, A = CELL.exec(a), B = CELL.exec(b), out = []; const c = [col(A[1]), col(B[1])].sort((x, y) => x - y), r = [+A[2], +B[2]].sort((x, y) => x - y); for (let y = r[0]; y <= r[1]; y++) for (let x = c[0]; x <= c[1]; x++) out.push(let_(x) + y); return out; }
const r10 = v => typeof v === 'number' ? Number(v.toFixed(10)) + 0 : v;
function work(cells) {
  const C = new Map(), val = new Map(), on = new Set();
  for (const k in cells) C.set(k.toUpperCase(), cells[k]);
  const trees = new Map();
  for (const [k, v] of C) if (typeof v === 'string' && v[0] === '=') { try { trees.set(k, parse(v.slice(1))); } catch (e) { if (!(e instanceof Err)) throw e; val.set(k, e); } } else val.set(k, v);
  class Need { constructor(k) { this.k = k; } }
  function cell(k, raw) { if (!C.has(k)) return raw ? undefined : 0; if (!val.has(k)) throw new Need(k); const v = val.get(k); if (v instanceof Err) throw v; return v; }
  const num = v => { if (typeof v === 'boolean') return +v; if (typeof v !== 'number') bad('#VALUE!'); return v; };
  const text = v => typeof v === 'boolean' ? (v ? 'TRUE' : 'FALSE') : String(r10(v));
  const list = a => a.flatMap(x => x[0] === 'a' ? area(x).map(k => cell(k, true)).filter(v => typeof v === 'number') : x[0] === 'c' ? [cell(x[1], true)].filter(v => typeof v === 'number') : [num(ev(x))]);
  function cmp(o, a, b) { if (typeof a === 'string' && typeof b === 'string') { a = a.toLowerCase(); b = b.toLowerCase(); } if (o === '=') return a === b; if (o === '<>') return a !== b; if (typeof a !== typeof b) bad('#VALUE!'); return o === '<' ? a < b : o === '<=' ? a <= b : o === '>' ? a > b : a >= b; }
  function ev(e) {
    switch (e[0]) {
      case 'v': return e[1]; case 'c': return cell(e[1]); case 'neg': return -num(ev(e[1])); case 'a': return bad('#VALUE!');
      case 'f': {
        const [, f, a] = e;
        if (f === 'IF') { if (a.length < 2) bad('#ERROR!'); return ev(a[0]) ? ev(a[1]) : a[2] ? ev(a[2]) : false; }
        if (f === 'ROUND') { const x = num(ev(a[0])), p = a[1] ? num(ev(a[1])) : 0, m = 10 ** p; return Math.sign(x) * Math.round(Math.abs(x) * m + 1e-9) / m; }
        if (f === 'COUNT') return a.flatMap(x => x[0] === 'a' ? area(x) : x[0] === 'c' ? [x[1]] : [x]).filter(x => typeof (typeof x === 'string' ? cell(x, true) : ev(x)) === 'number').length;
        if (f === 'SUMIF') {
          const ks = x => x[0] === 'a' ? area(x) : x[0] === 'c' ? [x[1]] : bad('#VALUE!'), A = ks(a[0]), B = a[2] ? ks(a[2]) : A; let t = ev(a[1]), o = '=';
          if (typeof t === 'string') { const m = /^(<>|<=|>=|=|<|>)(.*)$/s.exec(t); if (m) { o = m[1]; t = m[2]; } if (t.trim() !== '' && !isNaN(t)) t = +t; }
          let s = 0; A.forEach((k, i) => { const v = cell(k, true); if (v === undefined) return; if (typeof v !== typeof t ? o === '<>' : cmp(o, v, t)) { const w = B[i] && cell(B[i], true); if (typeof w === 'number') s += w; } }); return s;
        }
        const L = list(a);
        if (f === 'SUM') return L.reduce((x, y) => x + y, 0);
        if (f === 'AVERAGE') return L.length ? L.reduce((x, y) => x + y, 0) / L.length : bad('#DIV/0!');
        return L.length ? L.reduce((x, y) => f === 'MIN' ? Math.min(x, y) : Math.max(x, y)) : 0;
      }
    }
    const a = ev(e[1]), b = ev(e[2]);
    if (e[0] === '&') return text(a) + text(b);
    if (['=', '<>', '<', '<=', '>', '>='].includes(e[0])) return cmp(e[0], a, b);
    const x = num(a), y = num(b);
    if (e[0] === '/' && y === 0) bad('#DIV/0!');
    const v = e[0] === '+' ? x + y : e[0] === '-' ? x - y : e[0] === '*' ? x * y : e[0] === '/' ? x / y : x ** y;
    return Number.isFinite(v) ? v : bad('#VALUE!');
  }
  for (const k0 of trees.keys()) {
    const stack = [k0]; on.clear(); on.add(k0);
    while (stack.length) {
      const k = stack[stack.length - 1];
      if (val.has(k)) { on.delete(k); stack.pop(); continue; }
      try { val.set(k, r10(ev(trees.get(k)))); } catch (e) {
        if (e instanceof Err) val.set(k, e);
        else if (e instanceof Need) { if (on.has(e.k)) { for (let i = stack.indexOf(e.k); i < stack.length; i++) val.set(stack[i], new Err('#CYCLE!')); } else { on.add(e.k); stack.push(e.k); } } else throw e;
      }
    }
  }
  const out = {}; for (const k in cells) { const v = val.get(k.toUpperCase()); out[k] = v instanceof Err ? v.c : v; } return out;
}
const args = process.argv.slice(2), cells = JSON.parse(fs.readFileSync(args[0], 'utf8'));
const sets = args.flatMap((a, i) => a === '--set' ? [args[i + 1]] : []);
if (!sets.length) console.log(JSON.stringify(work(cells)));
else {
  const before = work(cells), now = { ...cells };
  for (const s of sets) { const i = s.indexOf('='), k = s.slice(0, i).trim(), v = s.slice(i + 1); const key = Object.keys(now).find(x => x.toUpperCase() === k.toUpperCase()) || k; now[key] = v.trim() !== '' && !isNaN(v) ? +v : v; }
  const after = work(now), out = {}; for (const k in after) if (!(k in before) || before[k] !== after[k]) out[k] = after[k];
  console.log(JSON.stringify(out));
}
