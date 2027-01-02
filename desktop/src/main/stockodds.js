'use strict';
// "What kind of stock, its record, its run, and what history says now" for the stock on the chart (This stock).
// Khalid, 2026-12-13: "When i pull a stock In watch it should identify what type of stock it is: blue stock, leaders
// etc and also add historical return for that stock. And how much did that stock return already and how much return
// is possible left. Also how did that stock category in the current conditions macro, liquidity risk , etc and whether
// hostory anc current conditions favors the holding of this stock or not and based on historical pattern how.much
// would.be the expected return, 1m onth, 1 quarter, 1 year"
//
// Every figure comes from free data the app already reads:
//   - the stock's monthly closes since it listed (the data proxy, the same Yahoo bars the chart draws);
//   - the stock compare engine (data/stock-compare/t/<T>.json): size, industry rank, P/E, sales growth, losses;
//   - the share flows desk: dividend yield;
//   - the category odds engine (data/category-odds.json and its calendar): which past months looked like today on
//     seven macro, liquidity and risk readings, and what each kind of stock did after them.
// "Expected" returns are what usually happened after similar months, never a promise; the engine's record shows how
// often that call was right since 2000. "Room left" is how far a typical past run of this stock went past where this
// one stands, stated as that. Pure functions above the exports; no network here.

const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null);
const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');
const round = (v, d = 1) => (v == null ? null : Math.round(v * Math.pow(10, d)) / Math.pow(10, d));

const SECTOR_CAT = {
  'Technology': 'sector_xlk', 'Communication Services': 'sector_xlc', 'Healthcare': 'sector_xlv',
  'Consumer Cyclical': 'sector_xly', 'Industrials': 'sector_xli', 'Financial Services': 'sector_xlf',
  'Energy': 'sector_xle', 'Consumer Defensive': 'sector_xlp', 'Utilities': 'sector_xlu',
  'Basic Materials': 'sector_xlb', 'Real Estate': 'sector_xlre',
};
const DEFENSIVE = new Set(['Consumer Defensive', 'Utilities', 'Healthcare']);
const CYCLICAL = new Set(['Consumer Cyclical', 'Industrials', 'Basic Materials', 'Energy', 'Financial Services']);
const RUN_DROP = 0.30;   // a stock's run ends at a 30% fall (stocks swing more than indexes)

function ym(t) { const d = new Date(t); return d.getUTCFullYear() + '-' + String(d.getUTCMonth() + 1).padStart(2, '0'); }
function monthAdd(m, k) {
  let y = +m.slice(0, 4), mo = +m.slice(5, 7) - 1 + k;
  y += Math.floor(mo / 12); mo = ((mo % 12) + 12) % 12;
  return y + '-' + String(mo + 1).padStart(2, '0');
}
function monthsBetween(a, b) { let n = 0, m = a; while (m < b) { m = monthAdd(m, 1); n++; } return n; }

// bars (oldest first, t in ms) -> { 'YYYY-MM': last close }
function monthlyOf(bars) {
  const out = {};
  (bars || []).forEach(b => { if (b && num(b.c) && b.c > 0 && num(b.t)) out[ym(b.t)] = b.c; });
  return out;
}

function quantile(xs, q) {
  if (!xs.length) return null;
  const s = xs.slice().sort((a, b) => a - b), i = (s.length - 1) * q, lo = Math.floor(i), hi = Math.ceil(i);
  return s[lo] + (s[hi] - s[lo]) * (i - lo);
}
function episodes(months, gap = 3) {
  const out = [];
  months.slice().sort().forEach(m => {
    if (out.length && m <= monthAdd(out[out.length - 1][1], gap)) out[out.length - 1][1] = m;
    else out.push([m, m]);
  });
  return out.length;
}
function statsOf(vals, months) {
  const xs = vals.filter(v => num(v) != null);
  if (!xs.length) return { n: 0 };
  return { n: xs.length, median: round(quantile(xs, 0.5)), p25: round(quantile(xs, 0.25)), p75: round(quantile(xs, 0.75)),
    up: round(xs.filter(v => v > 0).length / xs.length, 3), episodes: months ? episodes(months) : undefined };
}
function callOf(st) {
  if (!st || (st.n || 0) < 12 || (st.episodes || 0) < 3) return 'TOO_FEW';
  if (st.up >= 0.65 && st.median > 0) return 'FAVORS';
  if (st.up < 0.5 || st.median < 0) return 'AGAINST';
  return 'MIXED';
}

// What kind of stock: labels with the reason for each, and the category the odds engine reads it through.
function typesFor(cmp, issuance, monthly) {
  const out = [];
  if (!cmp) return { labels: out, category: null, sectorCategory: null };
  const m = cmp.metrics || {}, rk = cmp.rank || {}, size = str(cmp.size).toLowerCase(), sec = str(cmp.sector);
  const months = Object.keys(monthly || {}).length, years = months / 12;
  const loss = m.loss === true || (num(m.eps_ttm) != null && m.eps_ttm < 0);
  const growth = num(m.rev_ttm_yoy), pe = num(m.pe), divY = issuance ? num(issuance.divYield) : null;
  const big = /mega|large/.test(size), small = /small|micro|nano/.test(size);
  const vol = volatility(monthly, 36);
  const y1 = cmp.ret ? num(cmp.ret.y1) : null, up = cmp.trend && cmp.trend.label === 'up';
  const blue = big && !loss && years >= 10 && (divY != null && divY > 0 || years >= 20);
  if (blue) out.push({ id: 'blue_chip', label: 'Blue chip', why: `${cap1(size)}, profitable, ${Math.floor(years)} years of trading${divY ? ', pays a dividend' : ''}` });
  if (rk.leader) out.push({ id: 'leader', label: 'Industry leader', why: `Number ${rk.rank} of ${rk.of} in ${str((cmp.group || {}).name) || 'its industry'} by market value${num(rk.share_pct) != null ? ', ' + rk.share_pct + '% of its value' : ''}` });
  if (growth != null && growth >= 15) out.push({ id: 'growth', label: 'Growth', why: `Sales up ${round(growth)}% over the last four quarters` });
  if (!loss && pe != null && pe > 0 && pe <= 15) out.push({ id: 'value', label: 'Value', why: `P/E ${round(pe)}` });
  if (divY != null && divY >= 2.5) out.push({ id: 'dividend', label: 'Dividend payer', why: `Dividend yield ${round(divY)}%` });
  if (up && y1 != null && y1 >= 30) out.push({ id: 'momentum', label: 'Strong momentum', why: `Up ${round(y1)}% in a year and in an uptrend` });
  const spec = loss || (vol != null && vol >= 60);
  if (spec) out.push({ id: 'speculative', label: 'Speculative', why: loss ? 'Losing money over the last four quarters' : `Swings ${round(vol, 0)}% a year` });
  if (DEFENSIVE.has(sec)) out.push({ id: 'defensive', label: 'Defensive', why: `${sec} holds up better in slowdowns` });
  else if (CYCLICAL.has(sec)) out.push({ id: 'cyclical', label: 'Cyclical', why: `${sec} moves with the economy` });
  if (size) out.push({ id: 'size', label: cap1(size), why: num(cmp.mcap) ? `Worth $${(cmp.mcap / 1e9).toFixed(cmp.mcap >= 1e10 ? 0 : 1)}B` : '' });
  const tech = sec === 'Technology' || sec === 'Communication Services';
  let category;
  if (spec && !big) category = 'speculative';
  else if (spec) category = tech ? 'tech' : 'growth';
  else if (blue) category = 'blue_chip';
  else if (growth != null && growth >= 15) category = tech ? 'tech' : 'growth';
  else if (divY != null && divY >= 2.5) category = 'dividend';
  else if (!loss && pe != null && pe > 0 && pe <= 15) category = 'value';
  else if (small) category = 'small';
  else if (DEFENSIVE.has(sec)) category = 'defensive';
  else if (CYCLICAL.has(sec)) category = 'cyclical';
  else category = 'market';
  return { labels: out, category, sectorCategory: SECTOR_CAT[sec] || null, volatility: vol == null ? null : round(vol, 0) };
}
function cap1(x) { x = String(x || ''); return x.charAt(0).toUpperCase() + x.slice(1); }

// Annualised volatility of monthly returns over the last n months, in percent.
function volatility(monthly, n) {
  const ks = Object.keys(monthly || {}).sort().slice(-(n + 1));
  const rs = [];
  for (let i = 1; i < ks.length; i++) rs.push(monthly[ks[i]] / monthly[ks[i - 1]] - 1);
  if (rs.length < 12) return null;
  const mu = rs.reduce((a, b) => a + b, 0) / rs.length;
  const sd = Math.sqrt(rs.reduce((a, b) => a + (b - mu) * (b - mu), 0) / rs.length);
  return sd * Math.sqrt(12) * 100;
}

// The stock's own record: yearly returns over 1, 3, 5, 10 years and since it listed, best and worst 12 months,
// the deepest fall.
function historyOf(monthly) {
  const ks = Object.keys(monthly || {}).sort();
  if (ks.length < 13) return null;
  const last = monthly[ks[ks.length - 1]];
  const ann = (y) => { const i = ks.length - 1 - 12 * y; return i >= 0 ? (Math.pow(last / monthly[ks[i]], 1 / y) - 1) * 100 : null; };
  const years = (ks.length - 1) / 12;
  const roll = [];
  for (let i = 12; i < ks.length; i++) roll.push({ m: ks[i], v: (monthly[ks[i]] / monthly[ks[i - 12]] - 1) * 100 });
  let peak = monthly[ks[0]], peakM = ks[0], dd = 0, ddFrom = null, ddTo = null;
  ks.forEach(k => {
    const p = monthly[k];
    if (p > peak) { peak = p; peakM = k; }
    const d = (p / peak - 1) * 100;
    if (d < dd) { dd = d; ddFrom = peakM; ddTo = k; }
  });
  const best = roll.reduce((a, b) => (a && a.v >= b.v ? a : b), null), worst = roll.reduce((a, b) => (a && a.v <= b.v ? a : b), null);
  const hi = Math.max(...ks.map(k => monthly[k]));
  return {
    since: ks[0], years: round(years, 1),
    y1: round(ann(1)), y3: round(ann(3)), y5: round(ann(5)), y10: round(ann(10)),
    sinceStart: round((Math.pow(last / monthly[ks[0]], 1 / Math.max(years, 1 / 12)) - 1) * 100), total: round((last / monthly[ks[0]] - 1) * 100, 0),
    best12: best ? { pct: round(best.v), to: best.m } : null, worst12: worst ? { pct: round(worst.v), to: worst.m } : null,
    upYears: roll.length ? round(roll.filter(r => r.v > 0).length / roll.length, 3) : null,
    maxDrawdown: { pct: round(dd), from: ddFrom, to: ddTo }, offHigh: round((last / hi - 1) * 100),
  };
}

// Runs: from a low after a fall of `drop` or more to the peak before the next such fall. How far this one has gone,
// how far its past ones went, and what is left if this one ends the size of a typical (median) or a big (top quarter)
// past run.
function runsOf(monthly, drop = RUN_DROP) {
  const ks = Object.keys(monthly || {}).sort();
  if (ks.length < 24) return null;
  const done = [];
  let trough = ks[0], peak = ks[0], low = ks[0], state = 'up';
  for (let i = 1; i < ks.length; i++) {
    const m = ks[i], p = monthly[m];
    if (state === 'up') {
      if (p > monthly[peak]) peak = m;
      else if (p <= monthly[peak] * (1 - drop)) { done.push({ from: trough, to: peak, gain: (monthly[peak] / monthly[trough] - 1) * 100, months: monthsBetween(trough, peak) }); state = 'down'; low = m; }
    } else if (p < monthly[low]) low = m;
    else if (p >= monthly[low] * (1 + drop)) { state = 'up'; trough = low; peak = m; }
  }
  const full = done.length && done[0].from === ks[0] ? done.slice(1) : done;
  const lastM = ks[ks.length - 1], px = monthly[lastM];
  const now = state === 'up'
    ? { from: trough, gain: round((px / monthly[trough] - 1) * 100), months: monthsBetween(trough, lastM), offPeak: round((px / monthly[peak] - 1) * 100), falling: false }
    : { from: low, gain: round((px / monthly[low] - 1) * 100), months: monthsBetween(low, lastM), offPeak: round((px / monthly[peak] - 1) * 100), falling: true, peak };
  const gains = full.map(r => r.gain), lens = full.map(r => r.months);
  const typical = gains.length ? { n: gains.length, medianGain: round(quantile(gains, 0.5), 0), p75Gain: round(quantile(gains, 0.75), 0), medianMonths: round(quantile(lens, 0.5), 0) } : { n: 0 };
  let room = null;
  if (gains.length >= 3 && !now.falling) {
    room = { toMedian: round((1 + typical.medianGain / 100) / (1 + now.gain / 100) * 100 - 100), toP75: round((1 + typical.p75Gain / 100) / (1 + now.gain / 100) * 100 - 100),
      biggerShare: round(gains.filter(g => g > now.gain).length / gains.length, 2) };
  }
  return { now, typical, room, dropPct: drop * 100, runs: full.length };
}

// The stock's own returns after past months like today (from the engine's calendar) and after every month.
function ownOdds(monthly, calendar) {
  const rows = calendar && Array.isArray(calendar.months) ? calendar.months : [];
  const ks = Object.keys(monthly || {}).sort();
  if (!rows.length || ks.length < 24) return null;
  const lastFull = monthAdd(ks[ks.length - 1], -1);
  const similar = rows.filter(r => r[r.length - 1] === 1).map(r => r[0]);
  const every = rows.map(r => r[0]);
  const fwd = (m, h) => { const e = monthAdd(m, h); return e <= lastFull && monthly[m] && monthly[e] ? (monthly[e] / monthly[m] - 1) * 100 : null; };
  const one = (months) => {
    const out = {};
    [['1m', 1], ['3m', 3], ['12m', 12]].forEach(([k, h]) => {
      const ok = months.filter(m => fwd(m, h) != null);
      out[k] = statsOf(ok.map(m => fwd(m, h)), ok);
    });
    return out;
  };
  const sim = one(similar), all = one(every);
  return { similar: sim, all, verdict: callOf(sim['12m']) };
}

const VERDICT = { FAVORS: 'favors holding', AGAINST: 'is against holding', MIXED: 'is mixed', TOO_FEW: 'has too few cases' };

// Put it together for the renderer.
function profileFrom({ t, cmp, issuance, bars, odds, calendar }) {
  const monthly = monthlyOf(bars);
  if (Object.keys(monthly).length < 13 && !cmp) return null;
  const type = typesFor(cmp, issuance, monthly);
  const cats = new Map(((odds && odds.categories) || []).map(c => [c.id, c]));
  const pick = (id) => {
    const c = cats.get(id);
    if (!c) return null;
    return { id: c.id, label: c.label, readThrough: c.read_through, since: c.since, similar: c.similar, all: c.all, verdict: c.verdict, verdictText: c.verdict_text, record: c.record, run: c.run };
  };
  const category = pick(type.category) || pick('market'), sector = type.sectorCategory ? pick(type.sectorCategory) : null, market = pick('market');
  const own = ownOdds(monthly, calendar);
  const votes = [own && own.verdict, category && category.verdict].filter(v => v && v !== 'TOO_FEW');
  let overall = 'TOO_FEW';
  if (votes.length && votes.every(v => v === 'FAVORS')) overall = 'FAVORS';
  else if (votes.length && votes.every(v => v === 'AGAINST')) overall = 'AGAINST';
  else if (votes.length) overall = 'MIXED';
  const parts = [];
  if (own && own.verdict !== 'TOO_FEW') parts.push(`its own history ${VERDICT[own.verdict]}`);
  if (category && category.verdict !== 'TOO_FEW') parts.push(`${category.label.toLowerCase()} history ${VERDICT[category.verdict]}`);
  const line = overall === 'FAVORS' ? `History favors holding ${t} in conditions like now: ${parts.join(' and ')}.`
    : overall === 'AGAINST' ? `History is against holding ${t} in conditions like now: ${parts.join(' and ')}.`
      : overall === 'MIXED' ? `History is split on ${t} in conditions like now: ${parts.join(', but ')}.`
        : `Too few past months like now to judge ${t}.`;
  return {
    symbol: t, types: type.labels, category: type.category, sectorCategory: type.sectorCategory, volatility: type.volatility,
    history: historyOf(monthly), run: runsOf(monthly), own, categoryOdds: category, sectorOdds: sector, marketOdds: market,
    conditions: odds && odds.conditions ? { month: odds.conditions.month, readings: odds.conditions.readings, similar: odds.conditions.similar } : null,
    overall, line,
    note: 'Returns are price only (no dividends). "Usual" figures are the middle of what happened after past months like this one, not a forecast.',
    asOf: odds ? odds.as_of : null,
  };
}

module.exports = { profileFrom, typesFor, historyOf, runsOf, ownOdds, monthlyOf, volatility, statsOf, callOf, monthAdd, SECTOR_CAT };
