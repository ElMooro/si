'use strict';
// The Leverage section of the side bar (Khalid, 2026-12-13): "post also margin and also how much money is pouring
// into 3x bullish and bearish etfs and how the 3x bullish and 3x inverse etfs are performing".
// Everything comes from data/leverage-pulse.json (engine justhodl-leverage-pulse, daily): FINRA margin debt back to
// 1997, and money into or out of 3x bull and 3x inverse funds with their returns. Nothing is worked out here beyond
// picking what to show.

const LEVERAGE_DOC = 'data/leverage-pulse.json';
const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null);
const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');
const SPANS = [['d1', '1D'], ['w1', '1W'], ['m1', '1M'], ['m3', '3M']];
const RSPANS = [['d1', '1D'], ['w1', '1W'], ['m1', '1M'], ['m3', '3M'], ['ytd', 'YTD'], ['y1', '1Y']];

// $ millions -> "+$4.1B" / "−$677M".
function moneyText(m) {
  const v = num(m);
  if (v == null) return '–';
  const s = v > 0 ? '+' : v < 0 ? '−' : '';
  const a = Math.abs(v);
  return s + '$' + (a >= 1000 ? (a / 1000).toFixed(a >= 10000 ? 0 : 1) + 'B' : a.toFixed(0) + 'M');
}
function pctText(v, d = 1) {
  const x = num(v);
  return x == null ? '–' : (x > 0 ? '+' : x < 0 ? '−' : '') + Math.abs(x).toFixed(d) + '%';
}

function side(doc, key) {
  const t = doc.three_x || {};
  const f = (t.flows || {})[key] || {};
  const p = (t.perf || {})[key] || {};
  return {
    key, name: key === 'bull' ? '3x bull funds' : '3x inverse funds', n: num(f.n) || 0, aumB: num(f.aum_b),
    flows: SPANS.map(([k, label]) => ({ k, label, m: num(f[k + '_m']), text: moneyText(f[k + '_m']) })),
    perf: RSPANS.map(([k, label]) => ({ k, label, v: num(p[k]), text: pctText(p[k]) })),
    top: ((key === 'bull' ? t.top_bull : t.top_bear) || []).slice(0, 4).map(x => ({
      t: str(x.t), name: str(x.name), aumB: num(x.aum) != null ? x.aum / 1e9 : null, m1: num(x.m1) != null ? x.m1 / 1e6 : null,
      m1Text: moneyText(num(x.m1) != null ? x.m1 / 1e6 : null), ret: x.perf ? num(x.perf.m1) : null, retText: pctText(x.perf ? x.perf.m1 : null),
    })),
  };
}

// The doc -> what the side bar draws.
function leverageFrom(doc) {
  if (!doc || (!doc.margin && !doc.three_x)) return null;
  const m = doc.margin || null;
  const margin = m ? {
    month: str(m.month), debtB: num(m.debt_b), yoyPct: num(m.yoy_pct), yoyB: num(m.yoy_b), momPct: num(m.mom_pct), momB: num(m.mom_b),
    pace: str(m.pace), rank: num(m.yoy_rank), level: Math.max(0, Math.min(4, num(m.level) || 0)), since: str(m.since),
    record: m.record || null, offRecord: num(m.off_record_pct), why: (m.why || []).map(str).filter(Boolean),
    spark: (m.series || []).slice(-120).map(r => num(r[1])).filter(v => v != null), href: '/credit-desk.html?part=leverage',
  } : null;
  const t = doc.three_x || {};
  const bull = side(doc, 'bull'), bear = side(doc, 'bear');
  const net = num(((t.flows || {}).bull_minus_bear || {}).m1_m);
  return {
    headline: str(doc.headline), asOf: str(doc.as_of), generated: str(doc.generated_at), margin, bull, bear,
    lean: str(t.lean), why: (t.why || []).map(str).filter(Boolean), netM1: net, netText: moneyText(net),
    href: '/smart-money-footprints.html#fp-leverage',
  };
}

module.exports = { LEVERAGE_DOC, leverageFrom, moneyText, pctText };
