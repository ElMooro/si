// The gauges that funds and banks watch for the S&P 500's next move, as his "S&P 500" box on the chart has them: today's reading, where
// it stands in its own past from the gloomiest (0) to the most hopeful (100), and what it was worth when tested (data/sp500-direction.json
// and its turns, from scripts/spx_direction). Pure, tested in test/signs.test.mjs.
export const SIGNS = 'data/sp500-direction.json', TURNS = 'data/sp500-direction/turns.json';
export const one = (id) => `data/sp500-direction/${id}.json`;
const num = (v) => typeof v === 'number' && isFinite(v), DAY = 86400000;
export function show(f, v, sign) { if (!num(v)) return '–'; const a = Math.abs(v), zero = Number(a.toFixed(f.d)) === 0; return `${zero ? '' : v < 0 ? '−' : sign ? '+' : ''}${f.pre}${a.toLocaleString('en-US', { minimumFractionDigits: f.d, maximumFractionDigits: f.d })}${f.post}${sign && f.u === '%' ? ' points' : sign && /^ of /.test(f.u) ? '' : f.u}`; }
// Every gauge with a reading of its own: { id, name, v, year, h (0 to 100), worth, turn }.
export function signs(d, t, cat) {
  const turns = (t && t.rows) || {}, week = (t && t.week) || 0, best = new Set((d && d.best) || []);
  return Object.entries((d && d.gauges) || {}).filter(([id, g]) => cat[id] && num(g.v) && num(g.h)).map(([id, g]) => { const f = cat[id], r = turns[id], now = r && r.k !== 'none' && week - r.w <= 2 ? { k: r.k, up: r.d > 0, bad: r.d === f.bad, at: new Date((r.w * 7 + 1) * DAY).toISOString().slice(0, 10) } : null; return { id, f, name: f.n, group: f.g, v: g.v, year: num(g.a) ? g.v - g.a : null, h: g.h, at: new Date(g.t * DAY).toISOString().slice(0, 10), from: new Date(g.f * DAY).getUTCFullYear(), best: best.has(id), turn: now }; });
}
export const WORD = (h) => (h <= 20 ? 'Gloomy' : h < 40 ? 'Leans gloomy' : h <= 60 ? 'In the middle' : h < 80 ? 'Leans hopeful' : 'Hopeful');
export const tone = (h) => (h < 40 ? 'dn' : h > 60 ? 'up' : '');
export const turnWord = (t) => `${t.k === 'likely' ? 'Turn' : t.k === 'turning' ? 'Turning' : 'Turned'} ${t.up ? 'up' : 'down'}${t.k === 'likely' ? ' likely' : ''}`;
// What the gauge was worth: the S&P 500 six months after its most hopeful fifth of readings since 2011, against any day.
export function worth(d, id) {
  const s = d && d.score && d.score[id], z = s && s.q && s.q['6m']; if (!z) return '';
  const pc = (x) => `${x < 0 ? '−' : '+'}${Math.abs(x).toFixed(1)}%`, held = (d.best || []).includes(id);
  return `${num(z[4]) && num(z[5]) ? `Since 2011, six months after its most hopeful readings the S&P 500 stood ${pc(z[4])} on average, after any day ${pc(z[5])}. ` : ''}${held ? 'It put days in the right order in both halves of its past, one of few that did.' : 'It did not call the direction better than luck in both halves of its past.'}`;
}
export const count = (l) => ({ up: l.filter((x) => x.h > 60).length, dn: l.filter((x) => x.h < 40).length, of: l.length });
// A gauge's own file: first day, gaps in days, values; as [["1996-01-05", 12.3], ...], at most one a week and nothing before 1996 when that leaves enough.
export function line(x, year) {
  if (!x || !x.v) return []; let t = x.d; const all = [[t, x.v[0]]]; x.g.forEach((g, i) => { t += g; all.push([t, x.v[i + 1]]); });
  const iso = (k) => new Date(k * DAY).toISOString().slice(0, 10), from = Date.UTC(1996, 0, 1) / DAY;
  let l = all.filter((p) => num(p[1]));
  if (year) { let j = 0; const raw = l; l = []; for (const p of raw) { while (j + 1 < raw.length && raw[j + 1][0] <= p[0] - 365) j++; const b = raw[j]; if (b[0] <= p[0] - 365 && p[0] - b[0] < 365 + 46) l.push([p[0], p[1] - b[1]]); } }
  const late = l.filter((p) => p[0] >= from); if (late.length > 30) l = late;
  const out = []; for (const p of l) { if (out.length && Math.floor(out[out.length - 1][0] / 7) === Math.floor(p[0] / 7)) out.pop(); out.push(p); }
  return out.map((p) => [iso(p[0]), p[1]]);
}
