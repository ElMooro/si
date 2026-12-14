'use strict';
// Momentum inside Watch (Khalid, 2026-12-14): "Add momentum to watch". The S&P 500 first, then sectors and stocks with
// the most and least momentum, leaders first inside each list (his rule: leaders on top, the S&P 500 first).
// Stocks and sectors come from data/momentum-scanner.json (engine justhodl-momentum-scanner, daily: the S&P 500
// members ranked on a composite of 1, 3, 6 and 12 month returns, 12-1 month momentum, risk-adjusted momentum and nearness
// to the 52-week high). The S&P 500's own returns and the leaders list come from data/stock-order.json (justhodl-leaders).
// Nothing is worked out here beyond picking what to show and the S&P 500's plain-words read of its own returns.

const MOM_DOC = 'data/momentum-scanner.json';
const ORDER_DOC = 'data/stock-order.json';
const ROWS = 8;
const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null);
const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');
const pct = (v) => (v == null ? '' : (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(1) + '%');

// The S&P 500's momentum in plain words, from its 3-month and 12-month returns.
function spxRead(h) {
  if (!h) return null;
  const m = num(h.m), q = num(h.q), half = num(h.h), y = num(h.y);
  if (q == null || y == null) return null;
  let word, tone;
  if (q > 0 && y > 0) { word = 'strong'; tone = 'good'; }
  else if (q < 0 && y < 0) { word = 'weak'; tone = 'bad'; }
  else if (y > 0) { word = 'fading'; tone = 'warn'; }
  else { word = 'turning up'; tone = 'warn'; }
  return { word, tone, m, q, h: half, y, text: `3M ${pct(q)}, 12M ${pct(y)}` };
}

function stockRows(list, leaders, tone) {
  const rows = (Array.isArray(list) ? list : []).filter(r => r && str(r.ticker)).map((r, i) => ({
    t: str(r.ticker), name: str(r.name), sec: str(r.sector), ind: str(r.industry), score: num(r.composite_score),
    m1: num(r.ret_1m), m3: num(r.ret_3m), m6: num(r.ret_6m), y1: num(r.ret_12m), mom: num(r.mom_12_1), accel: num(r.acceleration),
    offHigh: num(r.pct_below_252d_high), leader: leaders.has(str(r.ticker)), rank: i, tone,
  }));
  // Leaders first, each group in the engine's own order.
  rows.sort((a, b) => (b.leader - a.leader) || (a.rank - b.rank));
  return rows;
}

function momFrom(doc, order) {
  if (!doc || !doc.rankings) return null;
  const leaders = new Set(Array.isArray(order && order.leaders) ? order.leaders.map(str).filter(Boolean) : []);
  const bench = order && order.benchmark;
  const spx = spxRead(bench && bench.h);
  const R = doc.rankings;
  const sectors = Object.entries(doc.by_sector || {}).map(([name, s]) => ({
    name, n: num(s && s.n) || 0, score: num(s && s.avg_composite),
    top: (s && Array.isArray(s.top_5) ? s.top_5 : []).slice(0, 3).map(x => str(x && x.ticker)).filter(Boolean),
    bottom: (s && Array.isArray(s.bottom_5) ? s.bottom_5 : []).slice(0, 3).map(x => str(x && x.ticker)).filter(Boolean),
  })).filter(s => s.score != null).sort((a, b) => b.score - a.score);
  const mk = (id, label, title, why, list, tone) => {
    const all = stockRows(list, leaders, tone);
    return { id, label, title, why, total: all.length, leaders: all.filter(r => r.leader).length, rows: all.slice(0, ROWS) };
  };
  const lists = [
    mk('most', 'Most', 'Most momentum', 'S&P 500 stocks with the strongest momentum score; leaders first', R.composite_top_50, 'good'),
    mk('least', 'Least', 'Least momentum', 'S&P 500 stocks with the weakest momentum score; leaders first', R.bottom_50_composite, 'bad'),
    mk('accel', 'Speeding up', 'Momentum speeding up', 'Last month well ahead of their usual pace; leaders first', R.accelerating_top_20, 'good'),
    mk('high', 'Near high', 'Near their 52-week high', 'Momentum stocks within a few percent of their 52-week high; leaders first', R.near_52w_high_top_20, 'good'),
  ].filter(l => l.total);
  if (!sectors.length && !lists.length) return null;
  const sm = doc.summary || {};
  return {
    asOf: str(doc.generated_at).slice(0, 10), generatedAt: str(doc.generated_at), spxAsOf: str(bench && bench.as_of),
    spx, sectors, lists, screened: num(sm.n_with_data), best: str(sm.best_sector), worst: str(sm.worst_sector),
  };
}

module.exports = { momFrom, spxRead, MOM_DOC, ORDER_DOC };
