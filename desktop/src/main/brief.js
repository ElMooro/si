'use strict';
// "This stock / fund / market": what the site's engines say about the symbol on the chart in view, in the app's menu.
// It reads the engines' per-ticker documents (smart money footprints, 13F managers, mutual funds) and the
// catalyst calendar's earnings dates. Each row opens the page that shows the full read. A row whose
// engine has no document for the symbol is left out; nothing is filled in.
// The functions above the class are pure (unit tested); SymbolBrief does the fetching.

const DOCS = {
  smart: (t) => `data/smart-money-footprints/t/${t}.json`,
  inst: (t) => `data/institutions/t/${t}.json`,
  funds: (t) => `data/fund-owners/t/${t}.json`,
  insiders: (t) => `data/insider-history/t/${t}.json`,
};
const EIGHTK_DOC = 'data/8k-by-ticker.json';
const ASSETS_DOC = 'data/smart-money-footprints/assets.json';
const NEWS_DOC = 'data/finviz-news.json';
const RR_DOC = 'data/risk-reward.json';
const CACHE_MS = 15 * 60 * 1000;
const SMFP = '/smart-money-footprints.html';

const num = (v) => (typeof v === 'number' && isFinite(v) ? v : (typeof v === 'string' && v.trim() !== '' && isFinite(+v) ? +v : null));
const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');
const sentence = (s) => (s ? s.charAt(0).toUpperCase() + s.slice(1).toLowerCase() : '');

// Only plain stock and fund tickers have per-ticker engine documents.
function briefSymbol(sym) {
  const s = String(sym || '').trim().toUpperCase().replace(/^(NASDAQ|NYSE|AMEX|ARCA|BATS|NYSEARCA):/, '');
  return /^[A-Z]{1,5}([.\-][A-Z]{1,2})?$/.test(s) ? s.replace('.', '-') : '';
}

function money(v) {
  if (v == null) return '';
  const a = Math.abs(v), sg = v < 0 ? '-' : '';
  if (a >= 1e12) return `${sg}$${(a / 1e12).toFixed(1)}T`;
  if (a >= 1e9) return `${sg}$${(a / 1e9).toFixed(1)}B`;
  if (a >= 1e6) return `${sg}$${(a / 1e6).toFixed(0)}M`;
  if (a >= 1e3) return `${sg}$${(a / 1e3).toFixed(0)}K`;
  return `${sg}$${a.toFixed(0)}`;
}
const count = (v) => (v == null ? '' : Math.round(v).toLocaleString('en-US'));
const signed = (v) => (v == null ? '' : (v > 0 ? '+' : v < 0 ? '−' : '±') + Math.abs(Math.round(v)).toLocaleString('en-US'));
function quarterOf(iso) {
  const m = /^(\d{4})-(\d{2})/.exec(String(iso || ''));
  return m ? `Q${Math.ceil(+m[2] / 3)} ${m[1]}` : '';
}
function flowWords(net) {
  if (net == null) return '';
  return net >= 0 ? `net bought ${money(net)}` : `net sold ${money(-net)}`;
}

function smartRow(d, t) {
  if (!d || typeof d !== 'object') return null;
  const verdict = str(d.verdict), score = num(d.score);
  if (!verdict && score == null) return null;
  const legs = d.legs && typeof d.legs === 'object' ? d.legs : {};
  const name = (k) => (legs[k] && str(legs[k].label)) || k;
  const buying = Array.isArray(d.buying) ? d.buying.map(name) : [];
  const selling = Array.isArray(d.selling) ? d.selling.map(name) : [];
  const v = verdict.toUpperCase();
  const tone = /BUY|ACCUM/.test(v) ? 'good' : /SELL|DISTRIB/.test(v) ? 'bad' : 'warn';
  return {
    id: 'smart', title: 'Smart money', tone,
    value: [sentence(verdict), score != null ? `score ${score > 0 ? '+' : ''}${score.toFixed(0)}` : ''].filter(Boolean).join(', '),
    sub: [buying.length ? `buying: ${buying.join(', ')}` : '', selling.length ? `selling: ${selling.join(', ')}` : ''].filter(Boolean).join(' · '),
    tip: Object.values(legs).map(l => l && str(l.why)).filter(Boolean).join('\n'),
    href: `/smart-money-footprints.html?t=${encodeURIComponent(t)}`, asOf: str(d.as_of || d.generated_at),
  };
}
function tapeRow(d, t) {
  const td = d && d.tape_detail;
  if (!td || typeof td !== 'object') return null;
  const label = str(td.label), score = num(td.score);
  if (!label && score == null) return null;
  const tone = score == null ? '' : score >= 20 ? 'good' : score <= -20 ? 'bad' : 'warn';
  const ad = num(td.acc_days) != null && num(td.dist_days) != null ? `${td.acc_days} accumulation days, ${td.dist_days} distribution days` : '';
  return {
    id: 'tape', title: 'Tape', tone,
    value: [sentence(label), str(td.grade) ? `grade ${td.grade}` : ''].filter(Boolean).join(', '),
    sub: ad, tip: ad ? `${ad} (latest ${str(td.date)})` : '',
    href: `/smart-money-footprints.html?t=${encodeURIComponent(t)}`, asOf: str(td.date),
  };
}
function shortRow(d, t) {
  const s = d && d.short, b = d && d.borrow;
  const pf = s && num(s.pct_float), dtc = s && num(s.days_to_cover), fee = b && num(b.fee);
  if (pf == null && fee == null) return null;
  const tone = pf != null && pf >= 15 ? 'bad' : pf != null && pf >= 7 ? 'warn' : '';
  return {
    id: 'short', title: 'Short interest', tone,
    value: [pf != null ? `${pf.toFixed(1)}% of float` : '', dtc != null ? `${dtc.toFixed(1)} days to cover` : ''].filter(Boolean).join(' · '),
    sub: fee != null ? `borrow fee ${fee.toFixed(2)}%` : '',
    tip: 'Short interest and the cost to borrow the shares', href: `/smart-money-footprints.html?t=${encodeURIComponent(t)}`,
  };
}
function congressRow(d, t) {
  const iso = (v) => { const m = /^(\d{1,2})\/(\d{1,2})\/(\d{4})$/.exec(v); return m ? `${m[3]}-${m[1].padStart(2, '0')}-${m[2].padStart(2, '0')}` : v; };
  const list = (d && Array.isArray(d.congress) ? d.congress.filter(x => x && str(x.date)) : [])
    .map(x => ({ ...x, date: iso(str(x.date)) })).sort((a, b) => (a.date < b.date ? -1 : a.date > b.date ? 1 : 0));
  if (!list.length) return null;
  const buys = list.filter(x => /purchase|buy/i.test(str(x.type))).length, sells = list.filter(x => /sale|sell/i.test(str(x.type))).length;
  const who = [...new Set(list.map(x => str(x.who)).filter(Boolean))];
  return {
    id: 'congress', title: 'Congress trades', tone: '',
    value: [buys ? `${buys} purchase${buys === 1 ? '' : 's'}` : '', sells ? `${sells} sale${sells === 1 ? '' : 's'}` : ''].filter(Boolean).join(', ') || `${list.length} trades`,
    sub: `latest ${str(list[list.length - 1].date)}${who.length ? ' · ' + who.slice(0, 2).join(', ') + (who.length > 2 ? ` and ${who.length - 2} more` : '') : ''}`,
    tip: list.map(x => `${str(x.date)} ${str(x.who)} ${str(x.type)} ${str(x.amount)}`).join('\n'),
    href: `/smart-money-footprints.html?t=${encodeURIComponent(t)}`,
  };
}
// "5 entered, 2 exited": new and closed positions this quarter.
function moves(n, c) {
  const a = num(n), b = num(c);
  if (!a && !b) return '';
  return [a ? `${count(a)} entered` : '', b ? `${count(b)} exited` : ''].filter(Boolean).join(', ');
}
function instRow(d, t) {
  const s = d && d.summary;
  if (!s || num(s.holders) == null) return null;
  const chg = num(s.holders_before) != null ? s.holders - s.holders_before : null;
  const net = num(s.net_usd);
  return {
    id: 'inst', title: `13F managers${quarterOf(d.period) ? ', ' + quarterOf(d.period) : ''}`, tone: net == null ? '' : net > 0 ? 'good' : 'bad',
    value: `${count(s.holders)} hold it${chg != null ? ' (' + signed(chg) + ')' : ''}`,
    sub: [flowWords(net), moves(s.new, s.closed), num(s.pct_out) != null ? `${s.pct_out.toFixed(0)}% of shares` : ''].filter(Boolean).join(' · '),
    tip: `New ${count(s.new)}, closed ${count(s.closed)}, added ${count(s.added)}, cut ${count(s.cut)}`,
    href: `/institutional-money.html?t=${encodeURIComponent(t)}`, asOf: str(d.period),
  };
}
function fundsRow(d, t) {
  const s = d && d.summary;
  if (!s || num(s.funds) == null) return null;
  const chg = num(s.funds_b) != null ? s.funds - s.funds_b : null;
  const net = num(s.net);
  const rep = d.period && str(d.period.newest_report);
  return {
    id: 'funds', title: `Mutual funds${rep ? ', ' + quarterOf(rep) : ''}`, tone: net == null ? '' : net > 0 ? 'good' : 'bad',
    value: `${count(s.funds)} funds${chg != null ? ' (' + signed(chg) + ')' : ''}`,
    sub: [flowWords(net), moves(s.new, s.closed), num(s.out) != null ? `${s.out.toFixed(0)}% of shares` : ''].filter(Boolean).join(' · '),
    tip: `New ${count(s.new)}, closed ${count(s.closed)}, added ${count(s.add)}, cut ${count(s.cut)} (funds' N-PORT reports)`,
    href: `/institutional-money.html?t=${encodeURIComponent(t)}`, asOf: rep,
  };
}
// Insider buying and selling over the last 12 months, from every Form 4 since 2006 (justhodl-insider-history).
function insiderRow(d, t) {
  const l = d && d.last_12_months;
  if (!l || (num(l.buy_usd) == null && num(l.sell_usd) == null)) return null;
  const b = num(l.buy_usd) || 0, s = num(l.sell_usd) || 0;
  if (!b && !s) return null;
  const tx = Array.isArray(d.transactions) ? d.transactions : [];
  const lastBuy = tx.find(x => x && x[1] === 'buy');
  const tone = b > 0 && b >= s * 0.25 ? 'good' : s > 0 && !b ? 'warn' : '';
  return {
    id: 'insiders', title: 'Insiders, last 12 months', tone,
    value: [b ? `bought ${money(b)}` : 'no buys', s ? `sold ${money(s)}` : ''].filter(Boolean).join(', '),
    sub: [num(l.buyers) ? `${count(l.buyers)} buyer${l.buyers === 1 ? '' : 's'}` : '', num(l.sellers) ? `${count(l.sellers)} seller${l.sellers === 1 ? '' : 's'}` : '',
      lastBuy ? `latest buy ${str(lastBuy[0])} by ${str(lastBuy[5])}` : ''].filter(Boolean).join(' · '),
    tip: tx.slice(0, 8).map(x => `${str(x[0])} ${str(x[5])} (${str(x[6])}) ${x[1]} ${money(num(x[2]))}${x[7] ? ' under a 10b5-1 plan' : ''}`).join('\n'),
    href: `/insider-desk.html?t=${encodeURIComponent(t)}`, asOf: tx.length ? str(tx[0][0]) : '',
  };
}
// The company's 8-K filings of the last week (justhodl-sec-8k-enrich), with the items they report.
function eightKRow(doc, t) {
  const list = doc && doc.by_ticker && Array.isArray(doc.by_ticker[t]) ? doc.by_ticker[t].filter(x => x && str(x.filed_at)) : [];
  if (!list.length) return null;
  const items = [...new Set(list.flatMap(x => Array.isArray(x.items) ? x.items : []).filter(i => i !== '9.01'))];
  const labels = (doc && doc.item_labels) || {};
  const red = ['1.03', '2.04', '2.06', '3.01', '4.01', '4.02', '5.02'];
  return {
    id: '8k', title: '8-K filings, last week', tone: items.some(i => red.includes(i)) ? 'warn' : '',
    value: `${list.length} filing${list.length === 1 ? '' : 's'}`,
    sub: items.slice(0, 3).map(i => `${i} ${str(labels[i]) || ''}`.trim()).join(' · '),
    tip: list.map(x => `${str(x.filed_at).slice(0, 10)} items ${(x.items || []).join(', ')}: ${str(x.headline).replace(/\s+/g, ' ').slice(0, 160)}`).join('\n'),
    href: '/filing-activity.html?part=8k-items', asOf: str(list[0].filed_at).slice(0, 10),
  };
}
// The next earnings date (or one just reported) from the catalyst calendar.
function earningsRow(cal, t, now) {
  const ev = cal && Array.isArray(cal.events) ? cal.events : [];
  const today = new Date(now).toISOString().slice(0, 10);
  const mine = ev.filter(e => e && str(e.ticker).toUpperCase().replace('.', '-') === t && /^EARNINGS/.test(str(e.type)) && /^\d{4}-\d{2}-\d{2}$/.test(str(e.date)));
  const next = mine.filter(e => e.type === 'EARNINGS' && e.date >= today).sort((a, b) => (a.date < b.date ? -1 : 1))[0];
  const when = (e) => {
    const s = str(e.session || e.time).toUpperCase();
    return s === 'BMO' ? 'before the open' : s === 'AMC' ? 'after the close' : '';
  };
  if (next) {
    const est = num(next.consensus);
    return { id: 'earnings', title: 'Earnings', tone: next.date === today ? 'warn' : '', date: next.date, value: '', session: when(next),
      sub: est != null ? `estimate ${est.toFixed(2)} a share` : '', tip: str(next.subtitle) || str(next.title), href: '/catalyst-calendar.html' };
  }
  const past = mine.filter(e => e.date < today || e.type === 'EARNINGS_ACTUAL').sort((a, b) => (a.date < b.date ? 1 : -1))[0];
  if (past) return { id: 'earnings', title: 'Earnings', tone: '', date: past.date, value: '', reported: true, sub: str(past.subtitle), tip: str(past.title), href: '/catalyst-calendar.html' };
  return null;
}

// Headlines the news engine (Finviz's news and blog lists, read a few times a day) tagged with this ticker.
// Newest first, at most three; a link that isn't https is left out.
function headlinesFor(doc, t, max = 3) {
  if (!doc || !t) return [];
  const all = [].concat(Array.isArray(doc.news) ? doc.news : [], Array.isArray(doc.blogs) ? doc.blogs : []);
  const seen = new Set(), out = [];
  for (const x of all) {
    if (!x || typeof x !== 'object') continue;
    const tags = str(x.ticker).toUpperCase().split(',').map(s => s.trim().replace('.', '-'));
    const title = str(x.title), url = str(x.url);
    if (!tags.includes(t) || !title || !/^https:\/\/[^\s]+$/i.test(url) || seen.has(title.toLowerCase())) continue;
    seen.add(title.toLowerCase());
    out.push({ title, source: str(x.source), date: str(x.date), url });
  }
  return out.sort((a, b) => (a.date < b.date ? 1 : a.date > b.date ? -1 : 0)).slice(0, max);
}

// ---------- funds (ETFs): money in and out, the market they belong to ----------
function signedMoney(v) { return v == null ? '' : (v >= 0 ? '+' : '') + money(v); }
function flowValue(w20) {
  if (w20 == null) return '';
  return w20 >= 0 ? `money in ${money(w20)} over 20 days` : `money out ${money(-w20)} over 20 days`;
}
function fundFlowRow(d, t) {
  const f = d && d.fund;
  if (!f || num(f.w20) == null) return null;
  const fee = num(f.fee);
  return {
    id: 'flows', title: 'Creations and redemptions', tone: f.w20 > 0 ? 'good' : f.w20 < 0 ? 'bad' : '',
    value: flowValue(f.w20),
    sub: [num(f.w5) != null ? `5 days ${signedMoney(f.w5)}` : '', num(f.aum) ? `${money(f.aum)} fund` : '', fee != null ? `fee ${fee.toFixed(2)}%` : ''].filter(Boolean).join(' · '),
    tip: [num(f.w60) != null ? `60 days ${signedMoney(f.w60)}` : '', num(f.p20) != null ? `20 days = ${f.p20 > 0 ? '+' : ''}${f.p20.toFixed(2)}% of the fund` : '', str(f.issuer), str(f.cat), str(f.focus)].filter(Boolean).join('\n'),
    href: `${SMFP}?t=${encodeURIComponent(t)}`, asOf: str(f.as_of),
  };
}
function marketOfEtf(assets, t) {
  const list = assets && Array.isArray(assets.markets) ? assets.markets : [];
  return list.find(m => Array.isArray(m.etfs) && m.etfs.some(e => e && str(e.t).toUpperCase() === t)) || null;
}
function memberRow(m) {
  if (!m || !str(m.verdict)) return null;
  return {
    id: 'market', title: 'Its market', tone: verdictTone(m.verdict),
    value: `${str(m.name)}: ${sentence(m.verdict)}${num(m.score) != null ? `, score ${m.score > 0 ? '+' : ''}${m.score.toFixed(0)}` : ''}`,
    sub: m.flows && num(m.flows.w20) != null && num(m.flows.aum) ? `its ETFs: ${flowValue(m.flows.w20)}` : '',
    tip: legWhy(m), href: `${SMFP}#fp-assets`,
  };
}

// ---------- markets (crypto, metals, energy, farm goods, indices, bonds, currencies, VIX) ----------
// Chart symbols that stand for a whole market rather than one company or fund.
const ALIAS = {
  SPX: 'sp500', '^GSPC': 'sp500', GSPC: 'sp500', US500: 'sp500', SPX500: 'sp500', '^SPX': 'sp500',
  NDX: 'nasdaq', '^NDX': 'nasdaq', NAS100: 'nasdaq', US100: 'nasdaq', '^IXIC': 'nasdaq', IXIC: 'nasdaq', COMP: 'nasdaq',
  RUT: 'russell', '^RUT': 'russell', US2000: 'russell',
  DJI: 'dow', '^DJI': 'dow', US30: 'dow', DJIA: 'dow',
  DXY: 'dollar', 'DX-Y.NYB': 'dollar', '^DXY': 'dollar', USDX: 'dollar',
  VIX: 'vix', '^VIX': 'vix',
  GOLD: 'gold', XAUUSD: 'gold', SILVER: 'silver', XAGUSD: 'silver', XPTUSD: 'platinum', PLATINUM: 'platinum', XPDUSD: 'palladium', PALLADIUM: 'palladium',
  COPPER: 'copper', XCUUSD: 'copper', USOIL: 'crude', WTI: 'crude', XTIUSD: 'crude', UKOIL: 'crude', BRENT: 'crude', XBRUSD: 'crude', NATGAS: 'natgas', NGAS: 'natgas', XNGUSD: 'natgas',
  EURUSD: 'euro', USDJPY: 'yen', JPYUSD: 'yen', GBPUSD: 'pound', USDCHF: 'franc', AUDUSD: 'aussie', USDCAD: 'loonie', USDMXN: 'peso',
  US10Y: 'ust_10y', '^TNX': 'ust_10y', TNX: 'ust_10y', US02Y: 'ust_2y', US2Y: 'ust_2y', US30Y: 'ust_30y', '^TYX': 'ust_30y', TYX: 'ust_30y',
};
const CRYPTO = { BTC: 'bitcoin', XBT: 'bitcoin', ETH: 'ether', SOL: 'solana', XRP: 'xrp' };
// Micro and mini contracts track the same market as the big one.
const ROOT_ALIAS = { MES: 'ES', MNQ: 'NQ', M2K: 'RTY', MYM: 'YM', MGC: 'GC', SIL: 'SI', QM: 'CL', MCL: 'CL', BZ: 'CL', QG: 'NG', MBT: 'BTC', MET: 'ETH', VXM: 'VX', '6EM': '6E' };
// What a chart symbol points to, before the market list is read: { id } or { root }.
function assetKey(sym) {
  const s = String(sym || '').trim().toUpperCase().replace(/^[A-Z_]+:/, '').replace(/\.P$/, '');
  if (!s) return null;
  if (ALIAS[s]) return { id: ALIAS[s] };
  // A coin needs its quote currency (BTC alone is also a fund's ticker): BTCUSDT, BTC-USD, BTC/USD, ETHUSD.P
  const c = /^(BTC|XBT|ETH|SOL|XRP)[-/]?(USDT|USDC|USD|BUSD|FDUSD|EUR|PERP)$/.exec(s);
  if (c) return { id: CRYPTO[c[1]] };
  const f = /^([A-Z0-9]{1,3}?)(=F|[12]!)$/.exec(s);
  if (f) return { root: ROOT_ALIAS[f[1]] || f[1] };
  return null;
}
function findMarket(assets, key) {
  const list = assets && Array.isArray(assets.markets) ? assets.markets : [];
  if (!key) return null;
  if (key.id) return list.find(m => m.id === key.id) || null;
  return list.find(m => m.cot && str(m.cot.t).toUpperCase() === key.root) || null;
}
function verdictTone(v) { const u = String(v || '').toUpperCase(); return /BUY|ACCUM/.test(u) ? 'good' : /SELL|DISTRIB/.test(u) ? 'bad' : 'warn'; }
function legWhy(m) { return Object.values(m && m.legs || {}).map(l => l && str(l.why)).filter(Boolean).join('\n'); }
function marketSmartRow(m, labels) {
  if (!m || !str(m.verdict)) return null;
  const name = (k) => (labels && labels[k]) || k;
  const buying = Array.isArray(m.buying) ? m.buying.map(name) : [], selling = Array.isArray(m.selling) ? m.selling.map(name) : [];
  return {
    id: 'smart', title: 'Smart money', tone: verdictTone(m.verdict),
    value: [sentence(m.verdict), num(m.score) != null ? `score ${m.score > 0 ? '+' : ''}${m.score.toFixed(0)}` : ''].filter(Boolean).join(', '),
    sub: [buying.length ? `buying: ${buying.join(', ')}` : '', selling.length ? `selling: ${selling.join(', ')}` : ''].filter(Boolean).join(' · '),
    tip: legWhy(m), href: `${SMFP}#fp-assets`,
  };
}
function sideText(g) {
  const pct = num(g.pct);
  if (pct == null) return '';
  return `${pct >= 0 ? 'long' : 'short'} ${Math.abs(pct).toFixed(0)}% of open interest`;
}
function positioningRow(m) {
  const c = m && m.cot, g = c && c.groups;
  if (!g) return null;
  // Commodity reports: managed money (hedge funds and CTAs). Financial reports: asset managers, then hedge funds.
  const main = g.mm || g.am, second = g.mm ? null : g.lf;
  if (!main || num(main.pct) == null) return null;
  const p3 = num(main.p3y);
  const regime = c.price && str(c.price.regime_4w);
  return {
    id: 'positioning', title: `Futures positioning, ${str(c.name) || str(c.t)}`, tone: '',
    value: `${str(main.label)} ${sideText(main)}`,
    sub: [second && num(second.pct) != null ? `${str(second.label).toLowerCase()} ${sideText(second)}` : '', p3 != null ? `3-year percentile ${p3.toFixed(0)}` : '', regime ? `4 weeks: ${regime}` : ''].filter(Boolean).join(' · '),
    tip: Object.values(g).map(x => x && `${str(x.label)}: net ${count(x.net)} contracts (${num(x.pct) != null ? x.pct.toFixed(1) + '%' : '?'} of open interest), 4 weeks ${signed(x.d4)}${num(x.p3y) != null ? ', 3-year percentile ' + x.p3y.toFixed(0) : ''}`).filter(Boolean).join('\n') + `\nCFTC report for the week of ${str(c.date)}`,
    href: '/cftc.html', asOf: str(c.date),
  };
}
function marketFlowRow(m) {
  const f = m && m.flows;
  if (!f || !num(f.aum) || num(f.w20) == null) return null;
  return {
    id: 'flows', title: 'ETF inflows and outflows', tone: f.w20 > 0 ? 'good' : f.w20 < 0 ? 'bad' : '',
    value: flowValue(f.w20),
    sub: [num(f.w5) != null ? `5 days ${signedMoney(f.w5)}` : '', `${money(f.aum)} in its ETFs`].filter(Boolean).join(' · '),
    tip: num(f.w60) != null ? `60 days ${signedMoney(f.w60)}` : '', href: `${SMFP}#fp-flows`,
  };
}
function etfListRow(m) {
  const list = m && Array.isArray(m.etfs) ? m.etfs.filter(e => e && str(e.t)) : [];
  if (!list.length) return null;
  return {
    id: 'etfs', title: 'Its biggest ETFs', tone: '',
    value: list.slice(0, 4).map(e => e.t).join(', '),
    sub: `${num(m.etfs_n) || list.length} funds tracked`,
    tip: list.slice(0, 8).map(e => `${e.t}  ${str(e.name)}: ${num(e.w20) != null ? '20 days ' + signedMoney(e.w20) : ''}${num(e.tape) != null ? ', tape ' + e.tape.toFixed(0) : ''}`).join('\n'),
    href: `${SMFP}?t=${encodeURIComponent(list[0].t)}`, chart: list[0].t,
  };
}
const CLASS_NAME = { metals: 'Metals', energy: 'Energy', farm: 'Farm goods', commodities: 'Commodities', crypto: 'Crypto', stocks: 'Stock index', bonds: 'Bonds', currencies: 'Currency', volatility: 'Volatility', real_estate: 'Real estate' };
function buildMarketBrief(sym, m, assets) {
  const labels = assets && assets.leg_labels && assets.leg_labels.market;
  const rows = [marketSmartRow(m, labels), positioningRow(m), marketFlowRow(m), etfListRow(m)].filter(Boolean);
  return { symbol: sym, kind: 'market', name: str(m.name), sector: CLASS_NAME[m.cls] || sentence(str(m.cls)), rows, asOf: str(assets && assets.as_of) };
}

// Risk versus reward: the meter's standard plan for this symbol from the board (one document for every symbol).
function rrBoardRow(doc, t) {
  if (!doc || !Array.isArray(doc.columns) || !Array.isArray(doc.rows)) return null;
  const want = [t, t.replace('-', '.'), t.replace('.', '-')];
  const i = doc.columns.indexOf('s');
  const r = doc.rows.find(x => want.indexOf(x[i]) >= 0);
  if (!r) return null;
  const o = {};
  doc.columns.forEach((c, k) => { o[c] = r[k]; });
  return o;
}
function rrRow(row, t) {
  if (!row) return null;
  const pc = (v, d = 0) => (num(v) == null ? '' : `${(v * 100).toFixed(d)}%`);
  const sp = (v) => (num(v) == null ? '' : `${v > 0 ? '+' : ''}${(v * 100).toFixed(1)}%`);
  const tg = num(row.mtg), st = num(row.mst), ev = num(row.mev);
  if (tg == null && st == null && num(row.sh1) == null) return null;
  const tone = ev == null ? '' : ev >= 0.1 ? 'good' : ev < 0 ? 'bad' : 'warn';
  const value = tg != null && st != null ? `Target first ${pc(tg)}, stop first ${pc(st)}` : (num(row.sh1) != null ? `Sharpe ${row.sh1.toFixed(2)}` : '');
  const sub = [num(row.pdn) != null && num(row.pup) != null ? `stop ${sp(-Math.abs(row.pdn))}, target ${sp(row.pup)} in 3 months` : '',
    ev != null ? `${ev > 0 ? '+' : ''}${ev.toFixed(2)}R expected` : '',
    num(row.sh1) != null ? `Sharpe 1y ${row.sh1.toFixed(2)}` : '',
    num(row.dn5) != null ? `down capture 5y ${pc(row.dn5)}` : ''].filter(Boolean).join(' · ');
  return {
    id: 'riskreward', title: 'Risk vs reward', tone, value, sub,
    tip: 'Plan: stop one 3-month volatility move down, target two up (2 to 1). Odds from a Monte Carlo of its own days since 1996.',
    href: `/risk-reward.html#t=${encodeURIComponent(row.s || t)}`, asOf: str(row.d),
  };
}

function buildBrief(t, docs, cal, now) {
  const isEtf = !!(docs.smart && docs.smart.kind === 'etf');
  const rows = isEtf
    ? [smartRow(docs.smart, t), rrRow(rrBoardRow(docs.rr, t), t), fundFlowRow(docs.smart, t), memberRow(marketOfEtf(docs.assets, t)), tapeRow(docs.smart, t), instRow(docs.inst, t), fundsRow(docs.funds, t), shortRow(docs.smart, t)]
    : [smartRow(docs.smart, t), rrRow(rrBoardRow(docs.rr, t), t), tapeRow(docs.smart, t), insiderRow(docs.insiders, t), instRow(docs.inst, t), fundsRow(docs.funds, t), shortRow(docs.smart, t), congressRow(docs.smart, t), eightKRow(docs.eightk, t), earningsRow(cal, t, now)];
  const src = docs.smart || docs.inst || docs.funds || {};
  const name = str(src.n || src.name) || (docs.funds && docs.funds.summary && str(docs.funds.summary.n)) || '';
  let sector = str(src.ind || src.industry || src.sec || src.sector);
  if (isEtf) {
    const f = docs.smart.fund || {};
    sector = [str(f.cat) || 'Fund', docs.smart.leveraged ? 'leveraged' : '', docs.smart.inverse ? 'inverse' : ''].filter(Boolean).join(', ');
  }
  return { symbol: t, kind: isEtf ? 'fund' : 'stock', name, sector, rows: rows.filter(Boolean), news: headlinesFor(docs.news, t) };
}

class SymbolBrief {
  constructor({ fetchDoc, calendar, onChange, log, now }) {
    this.fetchDoc = fetchDoc;
    this.calendar = calendar || (() => null);
    this.onChange = onChange || (() => {});
    this.log = log || (() => {});
    this.now = now || (() => Date.now());
    this.cache = new Map();   // t -> { at, docs }
    this.assets = null;       // { at, doc } the market list, shared by every symbol
    this.newsDoc = null;      // { at, doc } the news engine's lists, shared by every symbol
    this.eightkDoc = null;    // { at, doc } the week's 8-K filings by ticker, shared by every symbol
    this.rrDoc = null;        // { at, doc } the risk versus reward board, shared by every symbol
    this.current = null;      // the brief shown
    this.want = '';
  }
  state() { return this.current; }
  async marketList(force) {
    if (!force && this.assets && this.now() - this.assets.at < CACHE_MS) return this.assets.doc;
    const doc = await this.fetchDoc(ASSETS_DOC);
    if (doc || !this.assets) this.assets = { at: this.now(), doc };
    return this.assets.doc;
  }
  async newsList(force) {
    if (!force && this.newsDoc && this.now() - this.newsDoc.at < CACHE_MS) return this.newsDoc.doc;
    const doc = await this.fetchDoc(NEWS_DOC);
    if (doc || !this.newsDoc) this.newsDoc = { at: this.now(), doc };
    return this.newsDoc.doc;
  }
  async eightkList(force) {
    if (!force && this.eightkDoc && this.now() - this.eightkDoc.at < CACHE_MS) return this.eightkDoc.doc;
    const doc = await this.fetchDoc(EIGHTK_DOC);
    if (doc || !this.eightkDoc) this.eightkDoc = { at: this.now(), doc };
    return this.eightkDoc.doc;
  }
  async rrList(force) {
    if (!force && this.rrDoc && this.now() - this.rrDoc.at < CACHE_MS) return this.rrDoc.doc;
    const doc = await this.fetchDoc(RR_DOC);
    if (doc || !this.rrDoc) this.rrDoc = { at: this.now(), doc };
    return this.rrDoc.doc;
  }
  set(b) { this.current = b; this.onChange(b); return b; }
  async show(sym) {
    const raw = String(sym || '').trim().toUpperCase();
    const key = assetKey(raw);
    const t = key ? '' : briefSymbol(raw);
    const want = key ? 'm:' + raw : t;
    this.want = want;
    if (!want) { if (this.current) this.set(null); return null; }
    if (key) {
      const assets = await this.marketList();
      if (this.want !== want) return null;
      const m = findMarket(assets, key);
      if (!m) { if (this.current) this.set(null); return null; }
      return this.set(buildMarketBrief(raw.replace(/^[A-Z_]+:/, ''), m, assets));
    }
    let hit = this.cache.get(t);
    if (!hit || this.now() - hit.at > CACHE_MS) {
      const docs = {};
      await Promise.all(Object.keys(DOCS).map(async k => { docs[k] = await this.fetchDoc(DOCS[k](t)); }));
      if (docs.smart && docs.smart.kind === 'etf') docs.assets = await this.marketList();
      docs.news = await this.newsList();
      docs.rr = await this.rrList();
      if (!(docs.smart && docs.smart.kind === 'etf')) docs.eightk = await this.eightkList();
      hit = { at: this.now(), docs };
      this.cache.set(t, hit);
      if (this.cache.size > 60) this.cache.delete(this.cache.keys().next().value);
    }
    if (this.want !== t) return null;   // the user moved on while this was loading
    return this.set(buildBrief(t, hit.docs, this.calendar(), this.now()));
  }
  // The calendar arrives on its own clock: rebuild the brief shown when it changes (no new fetch).
  rebuild() {
    const hit = this.want && this.cache.get(this.want);
    if (!hit || !this.current || this.current.symbol !== this.want) return null;
    const next = buildBrief(this.want, hit.docs, this.calendar(), this.now());
    if (JSON.stringify(next) === JSON.stringify(this.current)) return this.current;
    return this.set(next);
  }
  refresh() {
    if (!this.want) return Promise.resolve(null);
    const sym = this.want.startsWith('m:') ? this.want.slice(2) : this.want;
    this.cache.delete(this.want);
    this.assets = null;
    this.newsDoc = null;
    this.eightkDoc = null;
    this.rrDoc = null;
    return this.show(sym);
  }
}

module.exports = { SymbolBrief, briefSymbol, assetKey, findMarket, buildBrief, buildMarketBrief, smartRow, tapeRow, instRow, fundsRow, shortRow, congressRow, earningsRow, insiderRow, eightKRow, rrRow, rrBoardRow, fundFlowRow, memberRow, marketOfEtf, positioningRow, marketFlowRow, etfListRow, money, quarterOf, headlinesFor, DOCS, ASSETS_DOC, NEWS_DOC, EIGHTK_DOC, RR_DOC };
