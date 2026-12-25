// His own number before a release, held against the forecasters once the figure is out. Kept on this phone only. Pure, tested in
// test/moves.test.mjs. A guess is { id, name, unit, at, g, e, a } with a filled in when it is published.
const digits = (v) => (String(v).split('.')[1] || '').length;
// One press moves the guess by a step that makes sense for the figure: 0.1 on a percentage, 5 on jobless claims.
export function step(x) { const d = Math.min(2, Math.max(digits(x.e ?? 0), digits(x.p ?? 0))), s = 10 ** -d, big = Math.abs(x.e ?? x.p ?? 1) / s; return big >= 1000 ? s * 10 : big >= 150 ? s * 5 : s; }
export const move = (v, by, s) => +(Math.round((v + by * s) / s) * s).toFixed(4);
export const verdict = (q) => { if (q.a == null || q.e == null) return null; const m = Math.abs(q.a - q.g), f = Math.abs(q.a - q.e); return Math.abs(m - f) < 1e-9 ? 'tie' : m < f ? 'won' : 'lost'; };
export function settle(all, rows) {
  let hit = false; const out = { ...all };
  for (const x of rows) { const q = out[x.id]; if (q && q.a == null && x.a != null) { out[x.id] = { ...q, a: x.a, e: x.e ?? q.e }; hit = true; } }
  return hit ? out : all;
}
export function score(all) { const l = Object.values(all || {}).map(verdict).filter(Boolean), won = l.filter((x) => x === 'won').length, tie = l.filter((x) => x === 'tie').length; return { n: l.length, won, tie, open: Object.values(all || {}).filter((q) => q.a == null).length }; }
export const said = (s) => (!s.n ? '' : `Your guesses: closer than the forecasters ${s.won} of ${s.n} time${s.n === 1 ? '' : 's'}${s.tie ? `, level ${s.tie}` : ''}`);
export const verdictWord = { won: 'You were closer than the forecasters', lost: 'The forecasters were closer', tie: 'Level with the forecasters' };
