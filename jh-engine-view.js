/* jh-reskin-skip
 * jh-engine-view.js - "The picture": the one visual that answers an engine page's question, first on the page.
 *
 * Khalid, 2026-12-23: "audit my entire system and think very deeply of the best visuals you need to implement to help
 * process its immense data per engine and implement those visuals". The audit (project files, engine-visuals/) opened
 * every engine page with its live data: most opened on tables, card walls or tiles of loose figures.
 *
 * Each page's view is chosen from the question its engine answers and the shape of what it writes:
 *     quad     where every name sits on two measures at once, with the good corner named
 *     rank     who leads and who lags; a hollow ring marks the comparison (a year ago, the usual level)
 *     matrix   many names on many measures, one heat scale, number in every cell
 *     hist     where today stands against its own past, with the change from a year earlier under it
 *     dist     how a whole market is spread, and which names are past the line
 *     strips   many gauges, each on its own past range, worst first
 *     states   which regime ruled when, and for how long
 *     events   what happened or happens when, one lane per kind
 *     tree     what makes up the whole, sized, coloured by the second measure
 *     water    the parts that add up to a total
 *     split    one whole in up to six parts
 *     cols     counts or flows through time
 *     funnel   how many names pass each test
 *     kpi      a few headline numbers
 * The views themselves are in jh-ev-<bundle>.js files; PAGES below says which file a page needs, so a page loads only
 * its own. Every figure is the engine's own; arithmetic done here is named where it is shown. Amber is always the
 * S&P 500, and it comes first. A document that is old says so at the top right. The page's own views stay below.
 * Loaded on every page by the hook in jh-engine-pages.js; a page without a view gets nothing. A page can opt out with
 * data-jh-no-view on <body>.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else if (root) { root.JHEngineView = api; api.boot(root); }
})(typeof window !== 'undefined' ? window : this, function () {
  'use strict';
  var VERSION = '1.4.0';
  var S3 = 'https://justhodl-dashboard-live.s3.amazonaws.com/';
  var PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var C = { bg: '#0b0c0e', s1: '#101217', s2: '#171a21', line: '#23262f', grid: '#1d2028', ax: '#7d828f', tx: '#dfe2e8', tx2: '#a9adb7', mute: '#565c6b', acc: '#5b8cff', up: '#26a69a', dn: '#ef5350', warn: '#c98a1c', spx: '#f0a92c', violet: '#9277e6', cyan: '#1f9fb8' };
  var SERIES = [C.acc, C.warn, C.up, C.violet, C.cyan, C.dn];
  /* page -> the file that holds its view (bundles are added batch by batch) */
  var FILES = {
    picks: "/jh-ev-picks.js?v=1",
    macro: "/jh-ev-macro.js?v=1",
    stress: "/jh-ev-stress.js?v=1",
    stocks: "/jh-ev-stocks.js?v=1",
    record: "/jh-ev-record.js?v=1",
    money: "/jh-ev-money.js?v=1",
    desks: "/jh-ev-desks.js?v=1",
    filings: "/jh-ev-filings.js?v=1",
    vol: "/jh-ev-vol.js?v=1",
    economy: "/jh-ev-economy.js?v=1",
    rates: "/jh-ev-rates.js?v=1",
    quality: "/jh-ev-quality.js?v=1",
    tape: "/jh-ev-tape.js?v=1",
    signals: "/jh-ev-signals.js?v=1",
    views: "/jh-ev-views.js?v=1",
    system: "/jh-ev-system.js?v=1",
    again: "/jh-ev-again.js?v=1",
    official: "/jh-ev-official.js?v=1",
    folded: "/jh-ev-folded.js?v=1",
    world: "/jh-ev-world.js?v=1",
    coins: "/jh-ev-coins.js?v=1",
    tools: "/jh-ev-tools.js?v=1",
    decide: "/jh-ev-decide.js?v=1"
  };
  var PAGES = {};
  function pages(file, names) { names.split(' ').forEach(function (n) { PAGES[n + '.html'] = file; }); }
  pages('picks', 'accumulation boom-radar best-ideas ai-rerating capital-return catch-up boom-board baggers comeback attention alpha-council deep-value asset-compass analogs');
  pages('macro', 'bls ppi-acceleration nowcast-desk macro-predict global-recession consumer-pulse construction-housing physical-economy freight-pulse portwatch import-canary ecb ecb-history euro-fragmentation boj-detail snb-detail apac cb-injection term-premium yield-curve treasury-noise');
  pages('stress', 'auction-inputs auction-crisis funding-plumbing primary-dealers ciss sovereign-stress global-sovereign tail-risk blackswan-watch market-extremes liquidity-reversal risk-regime flows capital-flow capital-flow-radar global-flows flow-confluence hot-money factor-returns factor-regime carry');
  pages('stocks', 'ma200-radar ma-crosses consolidation finviz-signals phases equity-chokepoint equity-confluence equity-cyclical-bagger market-leaders master-board estimate-revisions orderbook backlog inventory-drawdown deep-value-overlap fundamental-census inflection boom-stage nobrainers upside-radar deal-scanner');
  pages('record', 'alpha-atlas alpha-compass alpha-scoreboard accuracy engine-leaderboard signal-board edge edge-discovery calls apex conviction earnings-whisper llm-cost narrative brain brain-compiler market-machine panels episode-compass data digest-trends ai strategist tradingview');
  pages('money', 'institutional-footprint smart-money whales political altseason ath floor momentum sectors themes groups pairs correlation divergence-v2 metals-miners grid-queue lce capture-gap');
  pages('desks', 'live-scorecard share-flows-desk crypto-liquidity quant-tools risk-reward brain-check regime-board katlin sell crypto-risk fortress corp-calendar crypto-narratives crypto-opportunities bottom regime-verdict combined-score treasury-buyers buy-screener crypto-confluence crypto-emergence');
  pages('filings', 'insiders insider insider-drawdown insider/index insider-clusters insider-buys insider-research insider-industry-cluster activist-13d 10kq-filings 8k-items filing-cycle-tape filing-redflags sec-filings material-agreements agreement-terminations delisting-notices officer-change debt-wall deferred-revenue financial-obligations holdings-research smart-money-13f smart-money/index etf-research etf-census spinoff-desk buyback-scanner dilution corpbonds patent-velocity');
  pages('vol', 'vol vol-regime vol-radar volatility volatility-observations vix-curve vix-capitulation bond-vol fifx-vol implied-prob options-analytics options-scanner 0dte/index gex/index opex-calendar vol-target-unwind tail-hedge hedge-planner short-interest-research short-pressure short-volume-research short/index squeeze squeeze-fuel microcap-float-squeeze fails fails-to-deliver risk-desk risk-radar risk-monitor risk-gate risk-sizer firm-risk-board firm-stress factor-risk jsi global-stress financial-conditions defcon systemic-stress vrp');
  pages('economy', 'macro-data macro-leads macro-rooms us-data-desk econ-calendar unemployment industry-cycle manufacturing industry-triad materials-orders forward-orders official-orders official-pulse real-economy-tape activity-nowcast hiring-velocity housing-predict-future housing-tv-extras capex-pulse billings-crpo wsts-chip-sales taiwan-revenue pjm-grid eia reserves-production commodities/index futures-research gold-rotation');
  pages('rates', 'dollar dxy-predict fx-research yen-carry switzerland ecb-detail euro/index cross-asset-flow cross-asset-rv global-liquidity global-tide liq-indicators liquidity-capacity fedwatch fomc treasury-auctions treasury-desk bond-desk credit-desk credit/index cds-monitor fixed-income-census sovereign-desk money-flow ici-flows sector-flow');
  pages('quality', 'beneish magic-formula master-rank fundamentals eps-velocity revenue-acceleration earnings-quality earnings-pead pead-signals quality-cycle quality-on-sale quality-sector cash-conversion-cycle cash-profitability valuations valuations-macro gf-value eva starmine smart-beta spx-beaters readthrough supply-inflection scarcity-radar invest stocks/index opportunities screener/index');
  pages('tape', 'highs-lows leader-observations ma/index ma-reversion capitulation market-internals pre-pump-radar ignition trend-engine trends/index rotation-chains rotation-radar rotation/index rotation-dashboard sector-emergence finviz finiviz index-recon rebalance-radar catalyst catalyst/index anomaly/index buzz-velocity dislocations early-signals chart-patterns merger-arb merger-arb-risk pairs-arb');
  pages('signals', 'top-signals signals signal-replay signal-scorecard signal-halflife signal-intelligence signal-genealogy bottom-signals compound-signals confluence convergence-desk conviction/index proven-alpha proven-portfolio alpha/index alpha-families calibration/index weights backtest backtests proof performance scorecard track-public retail-edges event-study predictability ai_predictions horizons');
  pages('views', 'quantum-desk fusion brief today read dossier desk desk-allocator allocator master-allocator sizing theses ka/index research reports intel/index intelligence intelligence/index web/intel/index future-intel market-measurements regime why-now');
  pages('system', 'news gdelt sentiment aaii positioning/index cot/index retail/index trades/index data-census data-quality data-sources engines-data gov-sources dep-graph integrity observability system vintages polygon fmp nasdaq-datalink canaries tv-workbench tv-watchlist-tape fleet-map fleet-edge fleet-health');
  pages('again', 'bottleneck-boom resilience compounders stock-buying tape-reader theme-tiers trend-reversal dividend-growth industry-rotation patterns lobbying rv-iv-scanner news-velocity/index alerts global/index crypto/index stablecoin-flow composite/index');
  pages('official', 'eu-dump-radar fdic-bankfind esma-ratings worldbank-wgi eba-risk-dashboard treasury-rehypo macro-nowcast cycle-clock leverage global-cycle/index global-macro epu world-uncertainty-index fao-food-price-index fhfa-hpi nyfed-cmdi nyfed-hhdc systematic-flows');
  pages('folded', 'blackout bis-crossborder dix/index us-cycle sovereign risk funding/index strategy-portfolio paper-book firm-book pnl-attribution part-pegs'); /* part-…: a part of a page with no address of its own */
  pages('world', 'tariffs jobs inflation gdp world-growth world-inflation world-confidence forwards fx-value credit-cycle cb-tone central-banks econ-forecasts munis crops');
  pages('coins', 'crypto-desk crypto-chains crypto-yields crypto-buzz crypto-stocks crypto-strategies crypto-cycle crypto-fees crypto-screener');
  pages('tools', 'dividend-book debt-due value-bands futures-curves hf-crowding lobbying-spend bankruptcy pick-models investor-styles stock-volatility ark event-desk buybacks proven-tools asset-picker leaders strong eurodollar');
  pages('decide', 'buy-check opportunity-finder capitulation-desk wyckoff-desk smart-money-footprints foreign-flows');

  /* ---------- numbers and words ---------- */
  function num(v) { if (typeof v === 'string' && v !== '' && /^[-+]?[\d.]+(e[-+]?\d+)?$/i.test(v)) v = +v; return typeof v === 'number' && isFinite(v) ? v : null; }
  function fmt(v, dp) { v = num(v); if (v == null) return 'n/a'; var a = Math.abs(v); if (dp == null) dp = a >= 100 ? 0 : a >= 10 ? 1 : 2; var s = a.toFixed(dp).split('.'); s[0] = s[0].replace(/\B(?=(\d{3})+(?!\d))/g, ','); var t = s.join('.'); return (v < 0 && +a.toFixed(dp) !== 0 ? '\u2212' : '') + t; }
  function sgn(v, dp) { v = num(v); return v == null ? 'n/a' : (v > 0 && +v.toFixed(dp == null ? 2 : dp) !== 0 ? '+' : '') + fmt(v, dp); }
  function money(v, signed) { v = num(v); if (v == null) return 'n/a'; var a = Math.abs(v), s = v < 0 ? '\u2212' : signed && v > 0 ? '+' : ''; return s + '$' + (a >= 1e12 ? fmt(a / 1e12, 2) + 'T' : a >= 1e9 ? fmt(a / 1e9, a >= 1e11 ? 0 : 1) + 'B' : a >= 1e6 ? fmt(a / 1e6, a >= 1e8 ? 0 : 1) + 'M' : a >= 1e3 ? fmt(a / 1e3, 0) + 'K' : fmt(a, a >= 10 ? 0 : 2)); }
  function big(v, dp) { v = num(v); if (v == null) return 'n/a'; var a = Math.abs(v), s = v < 0 ? '\u2212' : ''; return s + (a >= 1e12 ? fmt(a / 1e12, 2) + 'T' : a >= 1e9 ? fmt(a / 1e9, 1) + 'B' : a >= 1e6 ? fmt(a / 1e6, 1) + 'M' : a >= 1e4 ? fmt(a / 1e3, 0) + 'K' : fmt(a, dp)); }
  var F = {
    n: function (dp) { return function (v) { return fmt(v, dp); }; }, s: function (dp) { return function (v) { return sgn(v, dp); }; },
    pct: function (dp) { return function (v) { return num(v) == null ? 'n/a' : fmt(v, dp == null ? 1 : dp) + '%'; }; }, spct: function (dp) { return function (v) { return num(v) == null ? 'n/a' : sgn(v, dp == null ? 1 : dp) + '%'; }; },
    x: function (dp) { return function (v) { return num(v) == null ? 'n/a' : fmt(v, dp == null ? 1 : dp) + '\u00D7'; }; }, usd: function () { return function (v) { return money(v); }; }, susd: function () { return function (v) { return money(v, true); }; },
    bp: function () { return function (v) { return num(v) == null ? 'n/a' : fmt(v, 0) + ' bp'; }; }, sbp: function () { return function (v) { return num(v) == null ? 'n/a' : sgn(v, 0) + ' bp'; }; }, big: function (dp) { return function (v) { return big(v, dp); }; }
  };
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  function ms(d) { if (typeof d === 'number') return d > 1e11 ? d : d > 1e8 ? d * 1000 : NaN; var s = String(d || ''), q = /^(\d{4})-?Q([1-4])/.exec(s); if (q) return Date.UTC(+q[1], +q[2] * 3 - 1, 1); var m = /^(\d{4})(?:-(\d{2}))?(?:-(\d{2}))?/.exec(s); if (!m) return NaN; return Date.UTC(+m[1], m[2] ? +m[2] - 1 : 0, m[3] ? +m[3] : 1); }
  function nice(d, noYear) { var t = ms(d); if (!isFinite(t)) return ''; var x = new Date(t), s = String(d); if (/^\d{4}-\d{2}$/.test(s)) return MON[x.getUTCMonth()] + ' ' + x.getUTCFullYear(); return MON[x.getUTCMonth()] + ' ' + x.getUTCDate() + (noYear ? '' : ', ' + x.getUTCFullYear()); }
  function cap(s) { s = String(s || ''); return s.charAt(0).toUpperCase() + s.slice(1); }
  function words(s) { return cap(String(s == null ? '' : s).replace(/[_]+/g, ' ').toLowerCase().trim()); }
  var ENG = { gld: 'gold', spx: 'S&P 500', mi: 'market internals', eps: 'EPS', etf: 'ETF', cot: 'COT', sec: 'SEC', pead: 'earnings drift', dfii10: '10-year real yield', hy: 'junk bond', oas: 'spread', btc: 'bitcoin', eth: 'ether', vix: 'VIX', ma200: '200-day average', dix: 'DIX', gex: 'gamma', cb: 'central bank', us: 'US', ai: 'AI', ipo: 'IPO', fomc: 'Fed meeting', dxy: 'dollar', cta: 'trend fund', lce: 'LCE', mom: 'momentum', rs: 'relative strength', fx: 'currency' };
  function engine(s) { var w = String(s == null ? '' : s).replace(/^justhodl-/, '').replace(/[_-]+/g, ' ').trim().split(' ').map(function (x) { return ENG[x.toLowerCase()] || x; }).join(' '); return w.charAt(0).toUpperCase() + w.slice(1); }
  function list(a, n) { a = a.filter(Boolean); if (n) a = a.slice(0, n); return a.length < 2 ? a.join('') : a.slice(0, -1).join(', ') + ' and ' + a[a.length - 1]; }
  function plural(n, one, many) { return fmt(n, 0) + ' ' + (n === 1 ? one : many || one + 's'); }
  function rowsOf(v) { if (Array.isArray(v)) return v.filter(function (r) { return r && typeof r === 'object'; }); if (v && typeof v === 'object') return Object.keys(v).filter(function (k) { return v[k] && typeof v[k] === 'object'; }).map(function (k) { return Object.assign({ _k: k }, v[k]); }); return []; }
  function get(o, p) { var a = String(p).split('.'), i; for (i = 0; i < a.length && o != null; i++) o = o[a[i]]; return o; }
  function sorted(a) { return a.filter(function (v) { return num(v) != null; }).slice().sort(function (x, y) { return x - y; }); }
  function q(a, p) { var s = sorted(a); if (!s.length) return null; var i = (s.length - 1) * p, lo = Math.floor(i), hi = Math.ceil(i); return s[lo] + (s[hi] - s[lo]) * (i - lo); }
  function median(a) { return q(a, 0.5); }
  function pctile(a, v) { var s = sorted(a), n = 0, i; if (!s.length || num(v) == null) return null; for (i = 0; i < s.length; i++) if (s[i] <= v) n++; return n / s.length * 100; }
  function byDesc(k) { var f = typeof k === 'function' ? k : function (r) { return num(r[k]); }; return function (a, b) { var x = f(a), y = f(b); return (y == null ? -Infinity : y) - (x == null ? -Infinity : x); }; }
  function byAsc(k) { var g = byDesc(k); return function (a, b) { return -g(a, b); }; }
  function count(rows, f) { var m = {}; rows.forEach(function (r) { var k = f(r); if (k != null && k !== '') m[k] = (m[k] || 0) + 1; }); return m; }
  function uniq(rows, k) { var seen = {}; return rows.filter(function (r) { var v = typeof k === 'function' ? k(r) : r[k]; if (v == null || seen[v]) return false; seen[v] = 1; return true; }); }
  function pts(rows, dk, vk) { return rows.map(function (r) { return [Array.isArray(r) ? r[dk] : r[dk], num(typeof vk === 'function' ? vk(r) : r[vk])]; }).filter(function (p) { return p[1] != null && isFinite(ms(p[0])); }).sort(function (a, b) { return ms(a[0]) - ms(b[0]); }); }
  var LEAD = 'NVDA MSFT AAPL AMZN GOOGL META AVGO TSLA BRK-B LLY JPM V WMT MA ORCL XOM COST NFLX HD PG JNJ ABBV BAC AMD CRM KO CSCO CVX PLTR MU GE CAT MRK UNH PEP TMO QCOM TSM ASML'.split(' ');
  function leadRank(t) { var i = LEAD.indexOf(String(t || '').toUpperCase().replace('.', '-')); return i < 0 ? 99 : i; }
  function isSpx(t) { return /^(\^?GSPC|SPY|SPX|S&P ?500( \(SPY\))?|US500)$/i.test(String(t || '').trim()); }
  function spxFirst(rows, k) { var f = typeof k === 'function' ? k : function (r) { return r[k || 'n']; }; var a = rows.filter(function (r) { return isSpx(f(r)); }), b = rows.filter(function (r) { return !isSpx(f(r)); }); return a.concat(b); }

  /* ---------- colour ---------- */
  function rgb(h) { return [1, 3, 5].map(function (i) { return parseInt(h.slice(i, i + 2), 16); }); }
  function mix(a, b, t) { var x = rgb(a), y = rgb(b); return '#' + x.map(function (v, i) { v = Math.round(v + (y[i] - v) * t); return (v < 16 ? '0' : '') + v.toString(16); }).join(''); }
  var DOWN = ['#2a2e39', '#5c1d25', '#8f222e', '#c22a38', '#f23645'], UPR = ['#2a2e39', '#1b4a3f', '#0b6e5b', '#089981', '#3fc2a5'], SEQ = ['#161c30', '#1c3a8f', '#2962ff', '#5b8cff', '#93b4ff'], HOT = ['#1f2129', '#4a2f16', '#85521a', '#c9601f', '#f23645'];
  function ramp(st, t) { t = Math.max(0, Math.min(1, t)); var p = t * (st.length - 1), i = Math.min(st.length - 2, Math.floor(p)); return mix(st[i], st[i + 1], p - i); }
  function heat(v, span) { v = num(v); if (v == null) return C.s2; var t = v / (span || 1); return t < 0 ? ramp(DOWN, -t) : ramp(UPR, t); }
  function lum(h) { var c = rgb(h).map(function (v) { v /= 255; return v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4); }); return 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2]; }
  function ink(h) { return lum(h) > 0.32 ? '#0b0c0e' : '#f2f4f7'; }
  function toneCol(t) { return t === 'up' || t === 'good' ? C.up : t === 'dn' || t === 'bad' ? C.dn : t === 'warn' ? C.warn : t === 'spx' ? C.spx : t === 'mute' || !t ? C.mute : t === 'acc' ? C.acc : t === 'cyan' ? C.cyan : t === 'violet' ? C.violet : t; }

  /* ---------- scales ---------- */
  function ticks(lo, hi, n) { var span = hi - lo || 1, step = Math.pow(10, Math.floor(Math.log(span / n) / Math.LN10)), e = span / n / step; step *= e >= 7.5 ? 10 : e >= 3.5 ? 5 : e >= 1.5 ? 2 : 1; var o = [], v; for (v = Math.ceil(lo / step - 1e-9) * step; v <= hi + step * 1e-6; v += step) o.push(+v.toFixed(10)); return o; }
  function logTicks(lo, hi) { var o = [], e, m = [1, 2, 5], i, v; for (e = Math.floor(Math.log(lo) / Math.LN10); e <= Math.ceil(Math.log(hi) / Math.LN10); e++) for (i = 0; i < 3; i++) { v = m[i] * Math.pow(10, e); if (v >= lo && v <= hi) o.push(v); } if (o.length > 7) o = o.filter(function (v) { return /^1e?0*$|^0?\.?0*1$/.test(String(v)); }); return o.length ? o : [lo, hi]; }
  function lin(lo, hi, a, b, log) { if (log) { lo = Math.log(lo); hi = Math.log(hi); } var k = (b - a) / ((hi - lo) || 1); return function (v) { return a + ((log ? Math.log(v) : v) - lo) * k; }; }
  function tw(s, size) { return String(s).length * (size || 11) * 0.56; }
  function clipT(s, w, size) { s = String(s == null ? '' : s); var n = Math.floor(w / ((size || 11) * 0.56)); return s.length > n ? s.slice(0, Math.max(1, n - 1)).trim() + '\u2026' : s; }
  function T(x, y, s, cls, anchor, extra) { return '<text x="' + (+x).toFixed(1) + '" y="' + (+y).toFixed(1) + '"' + (cls ? ' class="' + cls + '"' : '') + (anchor ? ' text-anchor="' + anchor + '"' : '') + (extra || '') + '>' + esc(s) + '</text>'; }
  function R(x, y, w, h, fill, extra) { return '<rect x="' + (+x).toFixed(1) + '" y="' + (+y).toFixed(1) + '" width="' + Math.max(0, +w).toFixed(1) + '" height="' + Math.max(0, +h).toFixed(1) + '" fill="' + fill + '"' + (extra || '') + '/>'; }
  function Ln(x1, y1, x2, y2, col, extra) { return '<line x1="' + (+x1).toFixed(1) + '" y1="' + (+y1).toFixed(1) + '" x2="' + (+x2).toFixed(1) + '" y2="' + (+y2).toFixed(1) + '" stroke="' + col + '"' + (extra || '') + '/>'; }
  function tip(t) { return ' data-t="' + esc(t) + '"'; }
  function act(r) { return (r.tk ? ' data-k="' + esc(r.tk) + '"' : '') + (r.href ? ' data-h="' + esc(r.href) + '"' : ''); }
  function svgOpen(W, H, sp) { return '<svg viewBox="0 0 ' + W + ' ' + H + '" width="' + W + '" height="' + H + '" role="img" aria-label="' + esc(sp.title || '') + '">'; }

  var D = {};

  /* ---------- quad: a scatter whose corners are named ---------- */
  function roomFor(rows, room) {   // where a name and its small second label do not both fit, the name wins (the label stays in the hover text)
    var sub = Math.max.apply(null, rows.map(function (r) { return r.sub ? String(r.sub).length * 6.1 + 12 : 0; }).concat([0])), nm = Math.max.apply(null, rows.map(function (r) { return tw(r.n, 11.5); }).concat([0]));
    return !sub || nm + sub <= room || room > 230 ? rows : rows.map(function (r) { return r.sub ? Object.assign({}, r, { sub: '', t: r.sub + (r.t ? '\n' + r.t : '') }) : r; });
  }
  function thin(list, pos, wide) { var last = -1e9; return list.filter(function (t) { var x = pos(t), w = wide(t); if (x - w / 2 < last + 5) return false; last = x + w / 2; return true; }); }
  D.quad = function (sp, W) {
    var H = sp._h || sp.h || Math.round(Math.max(300, Math.min(440, W * 0.52))), L = 50, Rr = 14, top = 14, bot = 34, P = sp.pts.filter(function (p) { return num(p.x) != null && num(p.y) != null && (!sp.x.log || p.x > 0) && (!sp.y.log || p.y > 0); });
    function dom(ax, k) {
      var v = P.map(function (p) { return p[k]; }), lo = ax.lo, hi = ax.hi, many = v.length > 40;
      if (lo == null) lo = many ? q(v, 0.01) : Math.min.apply(null, v); if (hi == null) hi = many ? q(v, 0.99) : Math.max.apply(null, v);
      if (ax.lo == null && ax.ref != null) lo = Math.min(lo, ax.ref); if (ax.hi == null && ax.ref != null) hi = Math.max(hi, ax.ref);
      if (ax.log) return [ax.lo == null ? lo / 1.12 : lo, ax.hi == null ? hi * 1.12 : hi]; var pad = (hi - lo || 1) * 0.06; return [ax.lo == null ? lo - pad : lo, ax.hi == null ? hi + pad : hi];
    }
    var dx = dom(sp.x, 'x'), dy = dom(sp.y, 'y'), ip = (sp.corners ? 17 : 5), X = lin(dx[0], dx[1], L + 6, W - Rr - 6, sp.x.log), Y = lin(dy[0], dy[1], H - bot - ip, top + ip, sp.y.log), o = [svgOpen(W, H, sp)], cut = 0;
    var rx = sp.x.ref != null ? X(sp.x.ref) : null, ry = sp.y.ref != null ? Y(sp.y.ref) : null;
    if (sp.good && rx != null && ry != null) { var gx = /l/.test(sp.good) ? [L, rx] : [rx, W - Rr], gy = /t/.test(sp.good) ? [top, ry] : [ry, H - bot]; o.push(R(gx[0], gy[0], gx[1] - gx[0], gy[1] - gy[0], C.up, ' opacity=".07"')); }
    if (sp.bad && rx != null && ry != null) { var bx = /l/.test(sp.bad) ? [L, rx] : [rx, W - Rr], by = /t/.test(sp.bad) ? [top, ry] : [ry, H - bot]; o.push(R(bx[0], by[0], bx[1] - bx[0], by[1] - by[0], C.dn, ' opacity=".07"')); }
    var fx = sp.x.f || fmt, fy = sp.y.f || fmt;
    (sp.y.log ? logTicks(dy[0], dy[1]) : ticks(dy[0], dy[1], 5)).forEach(function (t) { var y = Y(t); if (y < top - 1 || y > H - bot + 1) return; o.push(Ln(L, y, W - Rr, y, C.grid)); o.push(T(L - 6, y + 3.5, fy(t), 'ev-ax', 'end')); });
    thin(sp.x.log ? logTicks(dx[0], dx[1]) : ticks(dx[0], dx[1], Math.max(3, Math.round(W / 130))), X, function (t) { return tw(fx(t), 11.5); }).forEach(function (t) { var x = X(t); if (x < L - 1 || x > W - Rr + 1) return; o.push(Ln(x, top, x, H - bot, C.grid)); o.push(T(x, H - bot + 14, fx(t), 'ev-ax', 'middle')); });
    if (rx != null) o.push(Ln(rx, top, rx, H - bot, C.mute)); if (ry != null) o.push(Ln(L, ry, W - Rr, ry, C.mute));
    o.push(T((L + W - Rr) / 2, H - 4, sp.x.label, 'ev-axn', 'middle')); o.push(T(L + 2, top - 4, '\u2191 ' + sp.y.label, 'ev-axn'));
    var box = [[L + 2, top - 15, tw(sp.y.label, 11) + 16, 14]], K = (sp.corners || []).slice(); [[0, 1], [2, 3]].forEach(function (z) { if (K[z[0]] && K[z[1]] && tw(K[z[0]], 11.5) + tw(K[z[1]], 11.5) + 24 > W - Rr - L) K[z[0] === 0 ? (/r/.test(sp.good || '') ? 0 : 1) : (/l/.test(sp.bad || '') ? 3 : 2)] = ''; });
    [[L + 6, top + 13, 'start'], [W - Rr - 6, top + 13, 'end'], [L + 6, H - bot - 7, 'start'], [W - Rr - 6, H - bot - 7, 'end']].forEach(function (c, i) { if (!K[i]) return; o.push(T(c[0], c[1], K[i], 'ev-cor', c[2])); var w = tw(K[i], 11); box.push([c[2] === 'start' ? c[0] : c[0] - w, c[1] - 11, w, 14]); });
    var smax = Math.max.apply(null, P.map(function (p) { return num(p.s) || 0; }).concat([0])), dots = P.map(function (p) {
      var cx = X(p.x), cy = Y(p.y), off = cx < L || cx > W - Rr || cy < top || cy > H - bot; if (off) cut++; cx = Math.max(L + 3, Math.min(W - Rr - 3, cx)); cy = Math.max(top + 3, Math.min(H - bot - 3, cy));
      return { p: p, x: cx, y: cy, r: smax && num(p.s) != null ? 3 + 13 * Math.sqrt(Math.max(0, p.s) / smax) : p.spx ? 6 : P.length > 400 ? 2.4 : P.length > 120 ? 3.4 : 5, off: off };
    });
    dots.slice().sort(function (a, b) { return (a.p.spx ? 1 : 0) - (b.p.spx ? 1 : 0) || (a.p.l || 0) - (b.p.l || 0) || b.r - a.r; }).forEach(function (d) {
      var p = d.p, col = p.spx ? C.spx : toneCol(p.c), t = p.n + (p.sub ? ' \u00B7 ' + p.sub : '') + '\n' + sp.x.label + ': ' + fx(p.x) + '\n' + sp.y.label + ': ' + fy(p.y) + (sp.s && num(p.s) != null ? '\n' + sp.s.label + ': ' + (sp.s.f || fmt)(p.s) : '') + (p.t ? '\n' + p.t : '');
      if (p.spx) o.push('<path d="M' + d.x.toFixed(1) + ' ' + (d.y - 7).toFixed(1) + 'l7 7l-7 7l-7 -7z" fill="' + C.spx + '" stroke="' + C.s1 + '" stroke-width="1.5"' + tip(t) + act(p) + '/>');
      else o.push('<circle cx="' + d.x.toFixed(1) + '" cy="' + d.y.toFixed(1) + '" r="' + d.r.toFixed(1) + '" fill="' + col + '" fill-opacity="' + (p.l || p.c && p.c !== 'mute' ? (smax ? 0.62 : 0.9) : 0.5) + '"' + (P.length < 400 ? ' stroke="' + C.s1 + '" stroke-width="1"' : '') + tip(t) + act(p) + '/>');
    });
    var lim = sp.labels || Math.round(W / 34), nl = 0;
    dots.filter(function (d) { return d.p.l || d.p.spx; }).sort(function (a, b) { return (b.p.spx ? 1e9 : b.p.l) - (a.p.spx ? 1e9 : a.p.l); }).forEach(function (d) {
      if (nl >= lim) return; var s = d.p.spx && !d.p.us ? 'S&P 500' : clipT(d.p.n, 130, 10.5), w = tw(s, 10.5) + 6, tries = [[d.x + d.r + 3, d.y + 3.5, 'start'], [d.x - d.r - 3, d.y + 3.5, 'end'], [d.x, d.y - d.r - 4, 'middle'], [d.x, d.y + d.r + 11, 'middle']], i, t, b;
      for (i = 0; i < 4; i++) {
        t = tries[i]; b = [t[2] === 'start' ? t[0] : t[2] === 'end' ? t[0] - w : t[0] - w / 2, t[1] - 9, w, 12]; if (b[0] < L || b[0] + b[2] > W - 2 || b[1] < top - 4 || b[1] + b[3] > H - bot + 2) continue;
        if (box.some(function (z) { return b[0] < z[0] + z[2] && b[0] + b[2] > z[0] && b[1] < z[1] + z[3] && b[1] + b[3] > z[1]; })) continue;
        if (dots.length < 260 && dots.some(function (e) { return e !== d && (e.p.l || e.p.spx) && e.x + e.r > b[0] && e.x - e.r < b[0] + b[2] && e.y + e.r > b[1] && e.y - e.r < b[1] + b[3]; }) && i < 3) continue;
        box.push(b); nl++; o.push(T(t[0], t[1], s, d.p.spx ? 'ev-lab ev-spx' : 'ev-lab', t[2])); break;
      }
    });
    o.push('</svg>'); sp._note = cut ? plural(cut, 'name') + ' beyond the edge of the scale ' + (cut === 1 ? 'is' : 'are') + ' drawn on the edge.' : '';
    return o.join('');
  };
  D.quad.rows = function (sp) { return [['Name', sp.x.label, sp.y.label].concat(sp.s ? [sp.s.label] : [])].concat(sp.pts.map(function (p) { return [p.n, (sp.x.f || fmt)(p.x), (sp.y.f || fmt)(p.y)].concat(sp.s ? [(sp.s.f || fmt)(p.s)] : []); })); };

  /* a name that is too long for its column stands on two smaller lines instead of being cut (Khalid: "Their full name is what its supposed to be") */
  function longName(s, w) { return tw(s, 11.5) > w && String(s).indexOf(' ') > 0; }
  function nameCell(s, x, y, rh, w, cls) {
    s = String(s == null ? '' : s); if (!longName(s, w) || rh < 20) return T(x, y + rh / 2 + 4, clipT(s, w, 11.5), cls);
    var ws = s.split(' '), a = ws[0], i = 1, size = rh >= 24 ? 10.3 : 9.4; while (i < ws.length - 1 && tw(a + ' ' + ws[i], size) <= w && (a + ' ' + ws[i]).length <= s.length * 0.58) a += ' ' + ws[i++];
    return [a, ws.slice(i).join(' ')].map(function (l, k) { return '<text x="' + x + '" y="' + (y + rh / 2 + (k ? size - 1 : -1.2)).toFixed(1) + '" class="' + cls + '" style="font-size:' + size + 'px">' + esc(clipT(l, w, size)) + '</text>'; }).join('');
  }
  /* ---------- rank: bars from a baseline, a hollow ring for the comparison ---------- */
  D.rank = function (sp, W) {
    var share = W < 420 ? 0.5 : 0.4;
    var rows = roomFor(sp.rows.filter(function (r) { return num(r.v) != null; }), W * share - 8), rh = sp.rh || (rows.some(function (r) { return !r.sub && longName(r.n, W * share - 8); }) ? 25 : rows.length > 26 ? 17 : 21), f = sp.f || fmt, top = sp.ringLabel || sp.ref != null ? 18 : 6;
    var lw = Math.min(W * share, Math.max(54, Math.max.apply(null, rows.map(function (r) { return tw(r.n, 11.5) + (r.sub ? r.sub.length * 6.1 + 12 : 0); })) + 8)), vals = [];
    rows.forEach(function (r) { vals.push(r.v); if (num(r.p) != null) vals.push(r.p); }); if (sp.ref != null) vals.push(sp.ref);
    var base = sp.base || 0, hi = Math.max.apply(null, vals.concat([base])), lo = Math.min.apply(null, vals.concat([base])), cut = 0;
    if (vals.length > 9 && !sp.noCut) { var a = sorted(vals.map(Math.abs)), m2 = a[a.length - 3]; if (hi > m2 * 3.2 && hi > 0) { hi = m2 * 1.5; } if (lo < -m2 * 3.2) { lo = -m2 * 1.5; } }
    if (sp.max != null) hi = sp.max; if (sp.min != null) lo = sp.min; if (hi === lo) hi = lo + 1;
    var vw = Math.max.apply(null, rows.map(function (r) { return tw(f(r.v), 11); })) + 10, pl = lo < base ? vw : 0, pr = hi > base ? vw : 6, X = lin(lo, hi, lw + pl, W - pr), x0 = X(base), H = top + rows.length * rh + 4, o = [svgOpen(W, H, sp)];
    if (sp.ref != null) { o.push(Ln(X(sp.ref), top - 4, X(sp.ref), H, C.ax, ' stroke-dasharray="3 3"')); o.push(T(X(sp.ref), top - 7, sp.refLabel || '', 'ev-axn', X(sp.ref) > W - 90 ? 'end' : X(sp.ref) < lw + 60 ? 'start' : 'middle')); }
    o.push(Ln(x0, top, x0, H, C.mute));
    rows.forEach(function (r, i) {
      var y = top + i * rh, v = Math.max(lo, Math.min(hi, r.v)), over = v !== r.v; if (over) cut++; var spx = r.spx || isSpx(r.n), col = spx ? C.spx : r.c ? toneCol(r.c) : sp.color ? toneCol(sp.color) : r.v >= base ? C.up : C.dn, x1 = X(Math.min(base, v)), x2 = X(Math.max(base, v)), pos = r.v >= base;
      o.push('<g class="ev-row"' + tip(r.n + (r.sub ? ' \u00B7 ' + r.sub : '') + '\n' + (sp.unitLabel || 'Value') + ': ' + f(r.v) + (num(r.p) != null ? '\n' + (sp.ringLabel || 'Before') + ': ' + f(r.p) : '') + (r.t ? '\n' + r.t : '')) + act(r) + '>');
      o.push(R(0, y, W, rh, 'transparent')); o.push(nameCell(r.n, 0, y, rh, r.sub ? lw - r.sub.length * 6.1 - 14 : lw - 8, 'ev-nm' + (spx ? ' ev-spx' : ''))); if (r.sub) o.push(T(lw - 8, y + rh / 2 + 4, r.sub, 'ev-ax', 'end'));
      o.push(R(x1, y + 3.5, Math.max(1.5, x2 - x1), rh - 7, col, ' rx="2"')); if (over) o.push(R(pos ? x2 - 7 : x1 + 4, y + 2, 2.5, rh - 4, C.s1));
      if (num(r.p) != null) { var xp = X(Math.max(lo, Math.min(hi, r.p))), xe = pos ? x2 : x1, lead = tw(f(r.v), 11) + 9, far = pos ? xp - xe - lead > 8 : xe - xp - lead > 8; if (far) o.push(Ln(pos ? xe + lead : xe - lead, y + rh / 2, xp + (pos ? -5 : 5), y + rh / 2, C.mute)); o.push('<circle cx="' + xp.toFixed(1) + '" cy="' + (y + rh / 2).toFixed(1) + '" r="4" fill="' + C.s1 + '" stroke="' + C.tx + '" stroke-width="1.6"/>'); var lb = tw(f(r.v), 11) + 12; if (pos && xp > x2 - 5 && xp - x2 < lb) x2 = xp + 5; if (!pos && xp < x1 + 5 && x1 - xp < lb) x1 = xp - 5; }
      o.push(T(pos ? x2 + 5 : x1 - 5, y + rh / 2 + 4, f(r.v), 'ev-val', pos ? 'start' : 'end') + '</g>');
    });
    sp._note = cut ? plural(cut, 'bar') + (cut === 1 ? ' runs' : ' run') + ' past the scale (notched); the figure beside it is the full value.' : '';
    return o.join('') + '</svg>';
  };
  D.rank.rows = function (sp) { var f = sp.f || fmt; return [['Name', sp.unitLabel || 'Value'].concat(sp.ringLabel ? [sp.ringLabel] : [])].concat(sp.rows.map(function (r) { return [r.n + (r.sub ? ' (' + r.sub + ')' : ''), f(r.v)].concat(sp.ringLabel ? [f(r.p)] : []); })); };

  /* ---------- matrix: a heat table ---------- */
  D.matrix = function (sp, W) {
    var rows = roomFor(sp.rows, W * 0.34 - 10), cols = sp.cols, rh = sp.rh || (rows.some(function (r) { return !r.sub && longName(r.n, W * 0.34 - 8); }) ? 25 : rows.length > 24 ? 19 : 23), lw = Math.min(W * 0.34, Math.max(60, Math.max.apply(null, rows.map(function (r) { return tw(r.n, 11.5) + (r.sub ? r.sub.length * 6.1 + 12 : 0); })) + 10)), cw = Math.max(sp.minCol || 38, (W - lw) / cols.length), WW;
    var longest = Math.max.apply(null, cols.map(function (c) { return tw(c.n, 10.5); })), slant = longest > cw - 4, over = slant ? Math.max(0, Math.min(135, tw(cols[cols.length - 1].n, 10.5)) * 0.79 - cw / 2 + 4) : 0, top = slant ? Math.min(92, longest * 0.62 + 16) : 20, H = top + rows.length * rh + 2, o; if (over && cw > (sp.minCol || 38)) cw = Math.max(sp.minCol || 38, (W - lw - over) / cols.length); WW = Math.max(W, lw + cw * cols.length + over); o = [svgOpen(WW, H, sp)];
    cols.forEach(function (c, j) { var x = lw + cw * (j + 0.5); o.push(slant ? T(x - 3, top - 6, clipT(c.n, 135, 10.5), 'ev-axn', 'start', ' transform="rotate(-38 ' + (x - 3).toFixed(1) + ' ' + (top - 6) + ')"') : T(x, top - 7, c.n, 'ev-axn', 'middle')); });
    var spans = cols.map(function (c, j) { if (c.span) return c.span; var v = rows.map(function (r) { return Math.abs(num(r.v[j]) || 0); }); return q(v, 0.92) || 1; }), all = sp.shared ? Math.max.apply(null, spans) : null;
    rows.forEach(function (r, i) {
      var y = top + i * rh, spx = r.spx || isSpx(r.n);
      o.push('<g' + act(r) + '>' + nameCell(r.n, 0, y, rh, r.sub ? lw - r.sub.length * 6.1 - 14 : lw - 8, 'ev-nm' + (spx ? ' ev-spx' : '')) + (r.sub ? T(lw - 8, y + rh / 2 + 4, r.sub, 'ev-ax', 'end') : '') + '</g>');
      cols.forEach(function (c, j) {
        var v = num(r.v[j]), f = c.f || sp.f || fmt, sc = c.scale || sp.scale || 'div', span = all || spans[j], say = v == null && r.c && r.c[j] && r.x ? r.x[j] : '', bg = r.c && r.c[j] && (v != null || say) ? toneCol(r.c[j]) : v == null ? C.s2 : r.c && r.c[j] ? toneCol(r.c[j]) : sc === 'seq' ? ramp(SEQ, (v - (c.lo || 0)) / ((c.hi || span) - (c.lo || 0) || 1)) : sc === 'hot' ? ramp(HOT, (v - (c.lo || 0)) / ((c.hi || span) - (c.lo || 0) || 1)) : heat((v - (c.mid || 0)) * (c.bad || sp.bad ? -1 : 1), span);
        o.push('<g' + tip(r.n + '\n' + (c.full || c.n) + ': ' + (v == null ? (r.x && r.x[j]) || 'no reading' : f(v)) + (r.t ? '\n' + r.t : '')) + act(r) + '>' + R(lw + cw * j + 1, y + 1, cw - 2, rh - 2, bg, ' rx="2"') + (cw > 27 ? '<text x="' + (lw + cw * (j + 0.5)).toFixed(1) + '" y="' + (y + rh / 2 + 3.8).toFixed(1) + '" text-anchor="middle" class="ev-cell" style="fill:' + (v == null && !say ? C.mute : ink(bg)) + '">' + esc(v == null ? say && clipT(say, cw - 2, 10.5) || '\u2013' : clipT(f(v), cw - 2, 10.5)) + '</text>' : '') + '</g>');
      });
    });
    return o.join('') + '</svg>';
  };
  D.matrix.rows = function (sp) { return [['Name'].concat(sp.cols.map(function (c) { return c.full || c.n; }))].concat(sp.rows.map(function (r) { return [r.n].concat(sp.cols.map(function (c, j) { return num(r.v[j]) == null ? (r.x && r.x[j]) || '' : (c.f || sp.f || fmt)(r.v[j]); })); })); };

  /* ---------- hist: today against its own past, with the year change ---------- */
  var REC = [['1990-07', '1991-03'], ['2001-03', '2001-11'], ['2007-12', '2009-06'], ['2020-02', '2020-04']];
  function yearAgo(p) {   // change from the point nearest a year earlier (within 20 days, or half the usual step for slower series)
    var t = p.map(function (r) { return ms(r[0]); }), o = [], j = 0, i, step = t.length > 2 ? median(t.slice(1).map(function (v, k) { return v - t[k]; })) : 864e5, tol = Math.max(20 * 864e5, step * 0.6);
    for (i = 0; i < p.length; i++) { var w = t[i] - 365.25 * 864e5; if (w < t[0] - tol) { o.push(null); continue; } while (j < i && t[j + 1] <= w) j++; var k = j + 1 < p.length && Math.abs(t[j + 1] - w) < Math.abs(t[j] - w) ? j + 1 : j; o.push(k < i && Math.abs(t[k] - w) <= tol ? k : null); }
    return o;
  }
  D.hist = function (sp, W) {
    var S = sp.series.filter(function (s) { return s.p && s.p.length > 1; }); if (!S.length) return '';
    var main = S[0], span = sp._span, tEnd = Math.max.apply(null, S.map(function (s) { return ms(s.p[s.p.length - 1][0]); })), tBeg = Math.min.apply(null, S.map(function (s) { return ms(s.p[0][0]); })), t0 = span ? Math.max(tBeg, tEnd - span * 365.25 * 864e5) : tBeg;
    var ya = sp.yoy === false ? null : yearAgo(main.p), yc = ya ? main.p.map(function (r, i) { if (ya[i] == null) return null; var b = main.p[ya[i]][1]; return sp.yoy === 'pct' ? (b > 0 ? (r[1] / b - 1) * 100 : null) : r[1] - b; }) : null; if (yc && yc.filter(function (v) { return v != null; }).length < 4) yc = null;
    var Lft = 52, Rt = S.length > 1 || sp.zones ? 104 : 60, top = 10, mh = sp._h ? sp._h - 20 - 10 - (yc ? 98 : 0) : sp.mh || 190, gap = 24, yh = yc ? 74 : 0, H = top + mh + (yc ? gap + yh : 0) + 20, f = sp.f || fmt, vis = S.map(function (s) { return s.p.filter(function (r) { return ms(r[0]) >= t0; }); }), v = [];
    vis.forEach(function (p) { p.forEach(function (r) { v.push(r[1]); }); }); (sp.lines || []).forEach(function (l) { if (l.keep !== false) v.push(l.v); });
    var lo = Math.min.apply(null, v), hi = Math.max.apply(null, v), log = sp.log && lo > 0 && hi / lo > 3, pad = log ? 0 : (hi - lo || 1) * 0.06; if (!log) { lo = sp.lo != null ? sp.lo : lo >= 0 && lo - pad < 0 ? 0 : lo - pad; hi = sp.hi != null ? sp.hi : hi + pad; }
    var X = lin(t0, tEnd, Lft, W - Rt), Y = lin(lo, hi, top + mh, top, log), o = [svgOpen(W, H, sp)], hb = top + mh + (yc ? gap + yh : 0);
    if (tEnd - t0 > 5 * 365 * 864e5) REC.forEach(function (r) { var a = Math.max(t0, ms(r[0])), b = ms(r[1]) + 30 * 864e5; if (b > t0) o.push(R(X(a), top, Math.max(1.5, X(b) - X(a)), hb - top, '#fff', ' opacity=".05"')); });
    (sp.zones || []).forEach(function (z) { var a = Math.max(lo, z.lo == null ? lo : z.lo), b = Math.min(hi, z.hi == null ? hi : z.hi); if (b <= a) return; o.push(R(Lft, Y(b), W - Rt - Lft, Y(a) - Y(b), toneCol(z.c), ' opacity=".10"')); if (Y(a) - Y(b) > 13) o.push(T(W - Rt + 6, (Y(a) + Y(b)) / 2 + 3.5, clipT(z.n, Rt - 8, 10), 'ev-axn')); });
    if (sp.band) { var all = main.p.map(function (r) { return r[1]; }), b1 = q(all, 0.1), b9 = q(all, 0.9), bm = median(all); if (b9 > lo && b1 < hi) o.push(R(Lft, Y(Math.min(hi, b9)), W - Rt - Lft, Y(Math.max(lo, b1)) - Y(Math.min(hi, b9)), C.acc, ' opacity=".07"')); if (bm > lo && bm < hi) o.push(Ln(Lft, Y(bm), W - Rt, Y(bm), C.mute, ' stroke-dasharray="2 4"')); }
    (log ? logTicks(lo, hi) : ticks(lo, hi, 4)).forEach(function (t) { var y = Y(t); if (y < top - 2 || y > top + mh + 2) return; o.push(Ln(Lft, y, W - Rt, y, t === 0 ? C.mute : C.grid)); o.push(T(Lft - 6, y + 3.5, f(t), 'ev-ax', 'end')); });
    var y0 = new Date(t0).getUTCFullYear(), y1 = new Date(tEnd).getUTCFullYear(), yrs = (tEnd - t0) / (365.25 * 864e5), lab = [];
    if (yrs > 3) { var ev = Math.max(1, Math.ceil((y1 - y0 + 1) / Math.max(3, Math.floor((W - Lft - Rt) / 54)))); for (var yy = y0 + 1; yy <= y1; yy++) if ((yy - y1) % ev === 0) lab.push([Date.UTC(yy, 0, 1), yy]); }
    else { var mo = new Date(t0), stp = Math.max(1, Math.ceil(yrs * 12 / Math.max(3, Math.floor((W - Lft - Rt) / 62)))); mo = new Date(Date.UTC(mo.getUTCFullYear(), mo.getUTCMonth() + 1, 1)); if (yrs < 0.3) for (var dd = 0; dd < 5; dd++) { var tt = t0 + (tEnd - t0) * dd / 4; lab.push([tt, MON[new Date(tt).getUTCMonth()] + ' ' + new Date(tt).getUTCDate()]); } else for (; +mo <= tEnd; mo = new Date(Date.UTC(mo.getUTCFullYear(), mo.getUTCMonth() + stp, 1))) lab.push([+mo, MON[mo.getUTCMonth()] + (mo.getUTCMonth() === 0 || !lab.length ? " '" + String(mo.getUTCFullYear()).slice(2) : '')]); }
    lab.forEach(function (l) { var x = X(l[0]); if (x < Lft - 1 || x > W - Rt + 1) return; o.push(T(x, H - 5, l[1], 'ev-ax', 'middle')); });
    var lateNames = []; /* a line's name stands over the oldest readings, never over the newest (Khalid, 2027-01-01) */ (sp.lines || []).forEach(function (l) { if (l.v < lo || l.v > hi) return; o.push(Ln(Lft, Y(l.v), W - Rt, Y(l.v), toneCol(l.c || 'warn'), ' stroke-dasharray="5 4" opacity=".8"')); lateNames.push(T(Lft + 4, Y(l.v) - 4, l.n, 'ev-axn ev-halo')); });
    var ends = [];
    vis.forEach(function (p, i) {
      var s = S[i], col = s.spx ? C.spx : s.c ? toneCol(s.c) : SERIES[i % 6], d = '', st = Math.max(1, Math.floor(p.length / (W * 1.5))), k, y, hole; if (!p.length) return; hole = Math.max(200 * 864e5, 8 * median(p.slice(1).map(function (r, j) { return ms(r[0]) - ms(p[j][0]); })) || 0);
      for (k = 0; k < p.length; k += st) { if (k + st >= p.length) k = p.length - 1; if (log && p[k][1] <= 0) continue; d += (d && !(k && ms(p[k][0]) - ms(p[Math.max(0, k - st)][0]) > hole * st) ? 'L' : 'M') + X(ms(p[k][0])).toFixed(1) + ' ' + Y(Math.max(lo, Math.min(hi, p[k][1]))).toFixed(1); }
      if (S.length === 1 && !sp.noFill && d.lastIndexOf('M') === 0) { var by = Y(Math.max(lo, Math.min(hi, 0))); if (log || lo > 0) by = top + mh; o.push('<path d="' + d + 'L' + X(ms(p[p.length - 1][0])).toFixed(1) + ' ' + by.toFixed(1) + 'L' + X(ms(p[0][0])).toFixed(1) + ' ' + by.toFixed(1) + 'z" fill="' + col + '" opacity=".10"/>'); }
      o.push('<path d="' + d + '" fill="none" stroke="' + col + '" stroke-width="' + (s.thin ? 1.2 : 1.8) + '" stroke-linejoin="round"/>'); y = Y(Math.max(lo, Math.min(hi, p[p.length - 1][1]))); o.push('<circle cx="' + X(ms(p[p.length - 1][0])).toFixed(1) + '" cy="' + y.toFixed(1) + '" r="3.5" fill="' + col + '" stroke="' + C.s1 + '" stroke-width="1.5"/>'); ends.push([y, s, p[p.length - 1][1], col, X(ms(p[p.length - 1][0]))]);
    });
    o.push(lateNames.join('')); ends.sort(function (a, b) { return a[0] - b[0]; }); if (!sp.zones) ends.forEach(function (e, i) { if (i && e[0] < ends[i - 1][0] + 13) e[0] = ends[i - 1][0] + 13; o.push(T(W - Rt + 8, e[0] + 4, f(e[2]) + (S.length > 1 ? ' ' + clipT(e[1].n, Rt - 14 - tw(f(e[2]), 11), 10) : ''), 'ev-val')); });
    if (yc) {
      var yt = top + mh + gap, vi = [], a, b; main.p.forEach(function (r, i) { if (ms(r[0]) >= t0 && yc[i] != null) vi.push(i); }); var ys = sorted(vi.map(function (i) { return yc[i]; })); a = Math.min(0, ys.length > 60 ? q(ys, 0.01) : ys[0] || 0); b = Math.max(0, ys.length > 60 ? q(ys, 0.99) : ys[ys.length - 1] || 0); if (a === b) b = a + 1;
      var YY = lin(a, b, yt + yh, yt), z = YY(0), cg = {}, fy = sp.yoy === 'pct' ? F.spct(0) : sp.fy || (sp.yf ? sp.yf : function (x) { return sgn(x); }); o.push(T(Lft, yt - 6, 'Change from a year earlier', 'ev-axn')); o.push(Ln(Lft, z, W - Rt, z, C.mute));
      if (b > 0) o.push(T(Lft - 6, yt + 8, fy(b), 'ev-ax', 'end')); if (a < 0) o.push(T(Lft - 6, yt + yh, fy(a), 'ev-ax', 'end'));
      vi.forEach(function (i) { var x = Math.round((X(ms(main.p[i][0])) - Lft) / 2.5); cg[x] = yc[i]; }); var ks = Object.keys(cg).map(Number).sort(function (m, n) { return m - n; }), bw = Math.max(1.6, Math.min(12, (ks.length > 1 ? median(ks.slice(1).map(function (k, i) { return k - ks[i]; })) : 4) * 2.5 - 0.7));
      ks.forEach(function (k) { var c = Math.max(a, Math.min(b, cg[k])), y = YY(c), goodUp = !sp.bad; o.push(R(Lft + k * 2.5 - bw / 2, Math.min(y, z), bw, Math.max(0.6, Math.abs(y - z)), sp.neutral ? C.acc : (cg[k] >= 0) === goodUp ? C.up : C.dn, ' opacity=".85"')); });
      if (vi.length) { var lv = yc[vi[vi.length - 1]]; o.push(T(W - Rt + 8, Math.max(yt + 9, Math.min(yt + yh, YY(Math.max(a, Math.min(b, lv))) + 4)), fy(lv), 'ev-val')); }
    }
    o.push(Ln(0, top, 0, hb, C.ax, ' class="ev-cur" style="display:none"')); o.push('</svg>');
    sp._note = ms(main.p[0][0]) > Date.UTC(1996, 11, 31) ? 'This record starts in ' + nice(String(main.p[0][0]).slice(0, 7)) + '.' : '';
    sp._hover = { L: Lft, R: W - Rt, t0: t0, t1: tEnd, W: W, series: S.map(function (s, i) { return { n: s.n, p: vis[i], f: f }; }), yc: yc, main: main.p, fy: yc ? fy : null };
    return o.join('');
  };
  D.hist.rows = function (sp) { var m = {}, S = sp.series; S.forEach(function (s, i) { s.p.forEach(function (r) { (m[r[0]] = m[r[0]] || [])[i] = r[1]; }); }); return [['Date'].concat(S.map(function (s) { return s.n; }))].concat(Object.keys(m).sort(function (a, b) { return ms(b) - ms(a); }).slice(0, 600).map(function (d) { return [d].concat(S.map(function (s, i) { return m[d][i] == null ? '' : (sp.f || fmt)(m[d][i]); })); })); };

  /* ---------- dist: a whole market on one measure ---------- */
  D.dist = function (sp, W) {
    var v = sorted(sp.values), f = sp.f || fmt, H = sp._h || sp.h || 250, L = 10, Rr = 10, lo = sp.lo != null ? sp.lo : q(v, 0.01), hi = sp.hi != null ? sp.hi : q(v, 0.99); (sp.cuts || []).forEach(function (c) { lo = Math.min(lo, c.v); hi = Math.max(hi, c.v); });
    var marks = (sp.marks || []).filter(function (m) { return num(m.v) != null; }).sort(function (a, b) { return a.v - b.v; }), top = 14 + (marks.length ? 62 : 0), bot = 32, n = Math.max(16, Math.min(60, Math.round(Math.sqrt(v.length) * 1.6))), w = (hi - lo) / n || 1, bins = [], i, X = lin(lo, hi, L, W - Rr), o = [svgOpen(W, H, sp)], below = 0, above = 0;
    for (i = 0; i < n; i++) bins.push(0); v.forEach(function (x) { if (x < lo) { below++; bins[0]++; } else if (x > hi) { above++; bins[n - 1]++; } else bins[Math.min(n - 1, Math.floor((x - lo) / w))]++; });
    var mx = Math.max.apply(null, bins), Y = lin(0, mx, H - bot, top), cuts = (sp.cuts || []).slice().sort(function (a, b) { return a.v - b.v; });
    function zone(x) { var z = sp.zones || [], k; for (k = 0; k < z.length; k++) if ((z[k].lo == null || x >= z[k].lo) && (z[k].hi == null || x < z[k].hi)) return toneCol(z[k].c); return C.acc; }
    bins.forEach(function (c, i) { var a = lo + i * w; o.push('<g' + tip(plural(c, sp.noun || 'name', sp.nouns) + '\n' + f(a) + ' to ' + f(a + w)) + '>' + R(X(a), top, X(a + w) - X(a), H - bot - top, 'transparent') + R(X(a) + 1, Y(c), X(a + w) - X(a) - 2, H - bot - Y(c), zone(a + w / 2), ' rx="1.5" opacity=".85"') + '</g>'); });
    o.push(Ln(L, H - bot, W - Rr, H - bot, C.mute)); ticks(lo, hi, Math.round(W / 110)).forEach(function (t) { o.push(T(X(t), H - bot + 14, f(t), 'ev-ax', 'middle')); }); if (sp.label) o.push(T((L + W - Rr) / 2, H - 4, sp.label, 'ev-axn', 'middle'));
    cuts.forEach(function (c) { var x = X(c.v); o.push(Ln(x, top - 6, x, H - bot, C.tx2, ' stroke-dasharray="4 3"')); o.push(T(x + (c.left ? -5 : 5), top + 8, c.n, 'ev-lab', c.left ? 'end' : 'start')); });
    var rowsX = [-99, -99, -99, -99]; marks.forEach(function (m) { var x = X(Math.max(lo, Math.min(hi, m.v))), s = m.spx && !m.us ? 'S&P 500' : m.n, ww = tw(s, 10.5) + 8, r, k = -1, sx = Math.min(W - ww, Math.max(0, x - ww / 2)); for (r = 0; r < 4; r++) if (sx > rowsX[r]) { k = r; break; } if (k < 0) return; rowsX[k] = sx + ww; var y = 12 + k * 14; o.push('<g' + tip(m.n + '\n' + (sp.label || 'Value') + ': ' + f(m.v) + (m.t ? '\n' + m.t : '')) + act(m) + '>' + Ln(x, y + 3, x, H - bot, m.spx ? C.spx : C.mute, ' opacity=".55"') + T(sx + ww / 2, y, s, 'ev-lab' + (m.spx ? ' ev-spx' : ''), 'middle') + '</g>'); });
    sp._note = below + above > 0 ? 'The end bars also hold ' + plural(below + above, sp.noun || 'name', sp.nouns) + ' beyond the scale.' : '';
    return o.join('') + '</svg>';
  };
  D.dist.rows = function (sp) { var v = sp.values, f = sp.f || fmt; return [['Measure', sp.label || 'Value'], ['Count', fmt(v.length, 0)], ['Lowest tenth', f(q(v, 0.1))], ['Lower quarter', f(q(v, 0.25))], ['Middle', f(median(v))], ['Upper quarter', f(q(v, 0.75))], ['Highest tenth', f(q(v, 0.9))]].concat((sp.marks || []).map(function (m) { return [m.n, f(m.v)]; })); };

  /* ---------- strips: gauges on their own range ---------- */
  D.strips = function (sp, W) {
    var rows = sp.rows.filter(function (r) { return num(r.pos) != null; }), rh = sp.rh || 24, lw = Math.min(W * 0.42, Math.max.apply(null, rows.map(function (r) { return tw(r.n, 11.5); })) + 12), vw = Math.max.apply(null, rows.map(function (r) { return tw(r.text || '', 11); })) + 12, top = 20, H = top + rows.length * rh + 6, X = lin(0, 100, lw, W - vw), o = [svgOpen(W, H, sp)], e = sp.ends || ['Low', 'High'];
    if (tw(e[0], 11.5) + tw(e[1], 11.5) + 12 < W - vw - lw) { o.push(T(lw, 11, e[0], 'ev-axn')); o.push(T(W - vw, 11, e[1], 'ev-axn', 'end')); } else { sp._note = 'Left is ' + e[0].toLowerCase() + ', right is ' + e[1].toLowerCase() + '.'; } if (sp.mid && tw(e[0] + e[1] + sp.mid, 11.5) + 40 < W - vw - lw) o.push(T(X(50), 11, sp.mid, 'ev-axn', 'middle'));
    rows.forEach(function (r, i) {
      var y = top + i * rh + rh / 2, p = Math.max(0, Math.min(100, r.pos)), col = r.spx || isSpx(r.n) ? C.spx : r.c ? toneCol(r.c) : sp.tone === 'none' ? C.acc : (function (z) { var bad = sp.lowBad ? 100 - z : z; return bad >= 80 ? C.dn : bad >= 60 ? C.warn : bad <= 25 ? C.up : C.acc; })(p);
      o.push('<g class="ev-row"' + tip(r.n + '\n' + (r.text ? r.text + '\n' : '') + (sp.unit || 'Place in its own range') + ': ' + fmt(p, 0) + ' of 100' + (num(r.p) != null ? '\n' + (sp.ringLabel || 'Before') + ': ' + fmt(r.p, 0) : '') + (r.t ? '\n' + r.t : '')) + act(r) + '>' + R(0, y - rh / 2, W, rh, 'transparent') + T(0, y + 4, clipT(r.n, lw - 8, 11.5), 'ev-nm' + (r.spx || isSpx(r.n) ? ' ev-spx' : '')) + R(lw, y - 3, W - vw - lw, 6, C.s2, ' rx="3"') + R(X(25), y - 3, X(75) - X(25), 6, C.line) + Ln(X(50), y - 5, X(50), y + 5, C.mute));
      if (num(r.p) != null) { var xp = X(Math.max(0, Math.min(100, r.p))); o.push(Ln(xp, y, X(p), y, col, ' stroke-width="2" opacity=".55"') + '<circle cx="' + xp.toFixed(1) + '" cy="' + y.toFixed(1) + '" r="3.6" fill="' + C.s1 + '" stroke="' + C.tx2 + '" stroke-width="1.5"/>'); }
      o.push('<circle cx="' + X(p).toFixed(1) + '" cy="' + y.toFixed(1) + '" r="6" fill="' + col + '" stroke="' + C.s1 + '" stroke-width="1.5"/>' + T(W, y + 4, r.text || '', 'ev-val', 'end') + '</g>');
    });
    return o.join('') + '</svg>';
  };
  D.strips.rows = function (sp) { return [['Gauge', 'Reading', sp.unit || 'Place in its own range (0 to 100)']].concat(sp.rows.map(function (r) { return [r.n, r.text || '', fmt(r.pos, 0)]; })); };

  /* ---------- states: which regime ruled when ---------- */
  D.states = function (sp, W) {
    var lanes = sp.lanes, lw = lanes.length > 1 || lanes[0].n ? Math.min(170, Math.max.apply(null, lanes.map(function (l) { return tw(l.n || '', 11.5); })) + 10) : 0, rh = sp.rh || (lanes.length > 1 ? 24 : 44), H = lanes.length * (rh + 4) + 22, o = [svgOpen(W, H, sp)], a = Infinity, b = -Infinity;
    lanes.forEach(function (l) { l.s.forEach(function (s) { a = Math.min(a, ms(s.a)); b = Math.max(b, ms(s.b)); }); }); var X = lin(a, b, lw, W - 2);
    lanes.forEach(function (l, i) { var y = i * (rh + 4) + 2; if (l.n) o.push(T(0, y + rh / 2 + 4, clipT(l.n, lw - 8, 11.5), 'ev-nm')); l.s.forEach(function (s) { var x = X(ms(s.a)), w = Math.max(1, X(ms(s.b)) - x); o.push('<g' + tip((l.n ? l.n + '\n' : '') + s.n + '\n' + nice(s.a) + ' to ' + nice(s.b) + (s.t ? '\n' + s.t : '')) + '>' + R(x, y, Math.max(0.8, w - (w > 4 ? 1 : 0)), rh, toneCol(s.c)) + (w > tw(s.n, 10.5) + 8 ? '<text x="' + (x + w / 2).toFixed(1) + '" y="' + (y + rh / 2 + 4).toFixed(1) + '" text-anchor="middle" class="ev-cell" style="fill:' + ink(toneCol(s.c)) + '">' + esc(s.n) + '</text>' : '') + '</g>'); }); });
    var y0 = new Date(a).getUTCFullYear(), y1 = new Date(b).getUTCFullYear(), ev = Math.max(1, Math.ceil((y1 - y0 + 1) / Math.max(3, Math.floor((W - lw) / 54)))), yy; if (y1 - y0 >= 2) for (yy = y1; yy > y0; yy -= ev) o.push(T(X(Date.UTC(yy, 0, 1)), H - 5, yy, 'ev-ax', 'middle')); else { var sh = W - lw < 210; o.push(T(lw, H - 5, nice(new Date(a).toISOString().slice(0, 10), sh), 'ev-ax')); o.push(T(W - 2, H - 5, nice(new Date(b).toISOString().slice(0, 10), sh), 'ev-ax', 'end')); }
    return o.join('') + '</svg>';
  };
  D.states.rows = function (sp) { var o = [['Lane', 'State', 'From', 'To']]; sp.lanes.forEach(function (l) { l.s.slice().reverse().forEach(function (s) { o.push([l.n || '', s.n, nice(s.a), nice(s.b)]); }); }); return o; };
  function runs(p, f) { var o = []; p.forEach(function (r, i) { var s = f(r[1], r); if (!s) return; var e = i + 1 < p.length ? p[i + 1][0] : r[0]; if (o.length && o[o.length - 1].n === s[0]) o[o.length - 1].b = e; else o.push({ a: r[0], b: e, n: s[0], c: s[1] }); }); return o; }

  /* ---------- events: a calendar of dots, one lane per kind ---------- */
  D.events = function (sp, W) {
    var ev = sp.events.filter(function (e) { return isFinite(ms(e.d)); }), lanes = sp.lanes || uniq(ev, 'lane').map(function (e) { return e.lane; }), lw = Math.min(W * 0.3, Math.max.apply(null, lanes.map(function (l) { return tw(l, 11.5); })) + 12), a = sp.from ? ms(sp.from) : Math.min.apply(null, ev.map(function (e) { return ms(e.d); })), b = sp.to ? ms(sp.to) : Math.max.apply(null, ev.map(function (e) { return ms(e.d); })), pad = (b - a || 864e5) * 0.02, X = lin(a - pad, b + pad, lw, W - 8), hs = lanes.map(function () { return 30; }), placed = [], smax = Math.max.apply(null, ev.map(function (e) { return num(e.s) || 0; }).concat([0]));
    lanes.forEach(function (l, i) { var occ = []; ev.filter(function (e) { return e.lane === l; }).sort(function (x, y) { return ms(x.d) - ms(y.d) || (y.s || 0) - (x.s || 0); }).forEach(function (e) { var x = X(ms(e.d)), r = smax && e.s ? 3 + 9 * Math.sqrt(e.s / smax) : 5, lw2 = e.l ? tw(e.l, 10) + 6 : 2, flip = e.l && x + r + 3 + tw(e.l, 10) > W - 1, k = 0; while (occ[k] != null && x - r - (flip ? lw2 : 0) < occ[k]) k++; if (k > (sp.stack || 7)) { return; } occ[k] = x + r + (flip ? 1 : lw2); placed.push([e, x, i, k, r]); hs[i] = Math.max(hs[i], (k + 1) * 15 + 12); }); });
    var H = hs.reduce(function (s, h) { return s + h; }, 0) + 22, o = [svgOpen(W, H, sp)], y = 0, yo = [];
    lanes.forEach(function (l, i) { yo.push(y); o.push(Ln(lw, y + hs[i], W, y + hs[i], C.grid)); o.push(T(0, y + 17, clipT(l, lw - 8, 11.5), 'ev-nm')); y += hs[i]; });
    var now = sp.now ? ms(sp.now) : null; if (now && now > a && now < b) { o.push(Ln(X(now), 0, X(now), H - 18, C.tx2, ' stroke-dasharray="3 3"')); o.push(T(X(now), H - 5, 'Today', 'ev-axn', 'middle')); }
    var n = Math.max(3, Math.floor((W - lw) / 80)), k, sp2 = (b - a) / 864e5; var lastD = ''; for (k = 0; k <= n; k++) { var t = a + (b - a) * k / n, x = X(t); if (now && Math.abs(x - X(now)) < 46) continue; var d = new Date(t); var ds = String(sp2 > 900 ? d.getUTCFullYear() : sp2 > 200 ? MON[d.getUTCMonth()] + " '" + String(d.getUTCFullYear()).slice(2) : MON[d.getUTCMonth()] + ' ' + d.getUTCDate()); if (ds === lastD) continue; lastD = ds; o.push(T(x, H - 5, ds, 'ev-ax', k === n ? 'end' : 'middle')); }
    placed.forEach(function (p) { var e = p[0], cy = yo[p[2]] + 13 + p[3] * 15; o.push('<g' + tip((e.n || e.l || e.lane) + '\n' + nice(e.d) + (e.t ? '\n' + e.t : '')) + act(e) + '><circle cx="' + p[1].toFixed(1) + '" cy="' + cy + '" r="' + p[4].toFixed(1) + '" fill="' + (e.c ? toneCol(e.c) : C.acc) + '" fill-opacity=".85" stroke="' + C.s1 + '"/>' + (e.l ? (p[1] + p[4] + 3 + tw(e.l, 10) > W - 1 ? T(p[1] - p[4] - 3, cy + 3.5, e.l, 'ev-lab', 'end') : T(p[1] + p[4] + 3, cy + 3.5, e.l, 'ev-lab')) : '') + '</g>'); });
    var hid = ev.length - placed.length; sp._note = hid > 0 ? plural(hid, 'more event') + ' on crowded days ' + (hid === 1 ? 'is' : 'are') + ' in the numbers.' : ''; return o.join('') + '</svg>';
  };
  D.events.rows = function (sp) { return [['Date', 'Kind', 'What', 'Detail']].concat(sp.events.slice().sort(function (a, b) { return ms(a.d) - ms(b.d); }).slice(0, 500).map(function (e) { return [nice(e.d), e.lane, e.n || e.l || '', (e.t || '').replace(/\n/g, '; ')]; })); };

  /* ---------- tree: what makes up the whole ---------- */
  D.tree = function (sp, W) {
    var H = sp.h || Math.max(260, Math.min(420, W * 0.48)), items = sp.items.filter(function (i) { return num(i.s) > 0; }).sort(byDesc('s')), tot = items.reduce(function (s, i) { return s + i.s; }, 0), o = [svgOpen(W, H, sp)], x = 0, y = 0, w = W, h = H, i = 0, f = sp.f || fmt, k = W * H / (tot || 1);
    function worst(r, side) { var s = 0, mx = 0, mn = Infinity; r.forEach(function (z) { var a = z.s * k; s += a; mx = Math.max(mx, a); mn = Math.min(mn, a); }); return Math.max(side * side * mx / (s * s), s * s / (side * side * mn)); }
    function label(z, bx, by, bw, bh, bg, most) {
      var val = bh > 36 && num(z.v) != null, L = fit(z.n, bw, bh - (val ? 15 : 0), most), lh = L.fs * 1.15, mid = by + bh / 2 - (val ? 7 : 0), y0 = mid - (L.lines.length - 1) * lh / 2 + L.fs * 0.35, cx = (bx + bw / 2).toFixed(1);
      return L.lines.map(function (l, n) { return '<text x="' + cx + '" y="' + (y0 + n * lh).toFixed(1) + '" text-anchor="middle" style="font:600 ' + L.fs.toFixed(1) + 'px var(--evs);fill:' + ink(bg) + '">' + esc(l) + '</text>'; }).join('') + (val ? '<text x="' + cx + '" y="' + (y0 + (L.lines.length - 1) * lh + 15).toFixed(1) + '" text-anchor="middle" class="ev-cell" style="fill:' + ink(bg) + '">' + esc((sp.f || fmt)(z.v)) + '</text>' : '');
    }
    /* the whole name in its tile: as large as fits, over two or three lines where there is room, cut only when nothing else works */
    function fit(n, bw, bh, most) {
      var ws = String(n).split(' '), best = null, room = bw - 8;
      [1, 2, 3].forEach(function (k) {
        if (k > ws.length) return; var lines = [''], per = String(n).length / k;
        ws.forEach(function (x) { var l = lines[lines.length - 1]; if (l && lines.length < k && l.length + x.length / 2 >= per) lines.push(x); else lines[lines.length - 1] = l ? l + ' ' + x : x; });
        var wide = Math.max.apply(null, lines.map(function (l) { return tw(l, 1); })), fs = Math.min(most, room / wide, (bh - 6) / (lines.length * 1.18)); if (!best || fs > best.fs + 1.2) best = { fs: fs, lines: lines };
      });
      return best.fs >= 8.5 ? best : { fs: 9.5, lines: [clipT(n, room, 9.5)] };
    }
    while (i < items.length) {
      var side = Math.min(w, h), r = [items[i]], j = i + 1; while (j < items.length && worst(r.concat([items[j]]), side) <= worst(r, side)) r.push(items[j++]);
      var sum = r.reduce(function (s, z) { return s + z.s * k; }, 0), th = sum / side, at = 0;
      r.forEach(function (z) { var len = z.s * k / th, bx = w < h ? x + at : x, by = w < h ? y : y + at, bw = w < h ? len : th, bh = w < h ? th : len, bg = z.c ? toneCol(z.c) : sp.seq ? ramp(SEQ, z.v / sp.seq) : heat(z.v, sp.span || 1), big1 = bw > 46 && bh > 22, fs = Math.max(10, Math.min(17, bw / 6.5)); at += len;
        o.push('<g' + tip(z.n + '\n' + (sp.sizeLabel || 'Size') + ': ' + (sp.sf || big)(z.s) + (num(z.v) != null ? '\n' + (sp.label || 'Change') + ': ' + f(z.v) : '') + (z.t ? '\n' + z.t : '')) + act(z) + '>' + R(bx + 1, by + 1, bw - 2, bh - 2, bg, ' rx="2"') + (big1 ? label(z, bx, by, bw, bh, bg, fs) : '') + '</g>'); });
      if (w < h) { y += th; h -= th; } else { x += th; w -= th; } i = j;
    }
    return o.join('') + '</svg>';
  };
  D.tree.rows = function (sp) { return [['Name', sp.sizeLabel || 'Size', sp.label || 'Change']].concat(sp.items.slice().sort(byDesc('s')).map(function (z) { return [z.n, (sp.sf || big)(z.s), num(z.v) == null ? '' : (sp.f || fmt)(z.v)]; })); };

  /* ---------- map: the world or the US states, colored by one measure ---------- */
  function plain(s) { return String(s == null ? '' : s).normalize('NFD').replace(/[\u0300-\u036f]+/g, '').toLowerCase().replace(/[.']/g, '').replace(/[^a-z0-9]+/g, ' ').trim(); }
  function placeId(x, sp) { var c = sp.codes || {}, s = String(x == null ? '' : x).trim(), u = s.toUpperCase(), g = sp.geo.states || sp.geo.paths; if (g[u] || (c.dot || {})[u]) return u; if ((c.i2 || {})[u]) return c.i2[u]; var p = plain(s).replace(/^the /, ''); if ((c.nm || {})[p]) return c.nm[p]; if (sp.geo.states) for (var k in g) if (plain(g[k].name) === p) return k; return null; }
  function bboxOf(d) { var n = String(d).match(/-?\d+(?:\.\d+)?/g) || [], b = null, subs = String(d).split(/(?=M)/); subs.forEach(function (q) { var m = q.match(/-?\d+(?:\.\d+)?/g) || [], x0 = Infinity, x1 = -Infinity, y0 = Infinity, y1 = -Infinity, i; for (i = 0; i + 1 < m.length; i += 2) { x0 = Math.min(x0, +m[i]); x1 = Math.max(x1, +m[i]); y0 = Math.min(y0, +m[i + 1]); y1 = Math.max(y1, +m[i + 1]); } if (!b || (x1 - x0) * (y1 - y0) > (b[1] - b[0]) * (b[3] - b[2])) b = [x0, x1, y0, y1]; }); return n.length ? b : null; }   // the largest piece of a place carries its figure
  function mapTone(sp) { var V = sp.rows.map(function (r) { return num(r.v); }).filter(function (v) { return v != null; }), mid = sp.mid == null ? 0 : sp.mid, seq = sp.scale === 'seq', lo = sp.lo != null ? sp.lo : q(V, 0.04), hi = sp.hi != null ? sp.hi : q(V, 0.96), span = sp.span || Math.max(Math.abs(hi - mid), Math.abs(lo - mid)) || 1; return { lo: seq ? lo : mid - span, hi: seq ? hi : mid + span, mid: mid, seq: seq, of: function (v) { return seq ? ramp(SEQ, Math.max(0.04, Math.min(1, (v - lo) / ((hi - lo) || 1)))) : heat((sp.bad ? -1 : 1) * (v - mid), span); } }; }
  D.map = function (sp, W) {
    var us = !!sp.geo.states, gw = us ? 975 : sp.geo.w, gh = us ? 610 : sp.geo.h, k = W / gw, mh = gh * k, H = Math.round(mh + 30), f = sp.f || fmt, M = mapTone(sp), g = us ? sp.geo.states : sp.geo.paths, by = {}, o = [svgOpen(W, H, sp)], lab = [], box = [];
    sp.rows.forEach(function (r) { var id = placeId(r.id == null ? r.n : r.id, sp); if (id && num(r.v) != null) by[id] = r; });
    o.push('<g transform="scale(' + k.toFixed(4) + ')" stroke="' + C.s1 + '" stroke-width="' + (0.7 / k).toFixed(2) + '" stroke-linejoin="round">');
    Object.keys(g).forEach(function (id) { var d = us ? g[id].d : g[id], r = by[id], fill = r ? (r.c ? toneCol(r.c) : M.of(r.v)) : C.s2, b; o.push('<path d="' + d + '" fill="' + fill + '"' + (r ? tip(r.n + '\n' + (sp.label ? sp.label + ': ' : '') + f(r.v) + (r.t ? '\n' + r.t : '')) + act(r) : tip((us ? g[id].name : ((sp.codes || {}).names || {})[id] || id) + '\nno reading')) + '/>'); if (r && (b = bboxOf(d))) lab.push([(b[1] - b[0]) * k, (b[3] - b[2]) * k, (b[0] + b[1]) / 2 * k, (b[2] + b[3]) / 2 * k, f(r.v), fill, id]); });
    o.push('</g>');
    if (!us) Object.keys((sp.codes || {}).dot || {}).forEach(function (id) { var r = by[id], d = sp.codes.dot[id]; if (r && !g[id]) o.push('<circle cx="' + (d[0] * k).toFixed(1) + '" cy="' + (d[1] * k).toFixed(1) + '" r="' + (W > 600 ? 4 : 2.6) + '" fill="' + (r.c ? toneCol(r.c) : M.of(r.v)) + '" stroke="' + C.s1 + '"' + tip(r.n + '\n' + (sp.label ? sp.label + ': ' : '') + f(r.v) + (r.t ? '\n' + r.t : '')) + act(r) + '/>'); });
    var NUDGE = us ? { FL: [14, 6], LA: [-7, -4], MI: [9, 12], ID: [0, 16], CA: [-4, 2], MD: [0, -2] } : { USA: [6, 2], CAN: [-14, 24], RUS: [0, 10], NOR: [-10, 16], FRA: [0, 0], CHL: [0, 0] };
    lab.sort(function (a, b) { return b[0] * b[1] - a[0] * a[1]; }).forEach(function (l) { var fs = W > 620 ? 10.5 : 9.5, w = tw(l[4], fs), n = NUDGE[l[6]] || [0, 0], x = l[2] + n[0] * k, y = l[3] + n[1] * k, b = [x - w / 2 - 1, y - 6, w + 2, 12]; if (l[0] < w + 2 || l[1] < 11 || box.some(function (z) { return b[0] < z[0] + z[2] && z[0] < b[0] + b[2] && b[1] < z[1] + z[3] && z[1] < b[1] + b[3]; })) return; box.push(b); o.push('<text x="' + x.toFixed(1) + '" y="' + (y + 3.6).toFixed(1) + '" text-anchor="middle" class="ev-cell" pointer-events="none" style="font-size:' + fs + 'px;fill:' + ink(l[5]) + '">' + esc(l[4]) + '</text>'); });
    var lw = Math.min(220, W * 0.45), n = 22, i, ly = H - 16; for (i = 0; i < n; i++) o.push(R(lw / n * i, ly - 8, lw / n + 0.6, 8, M.of(M.lo + (M.hi - M.lo) * (i + 0.5) / n)));
    o.push(T(0, ly + 12, f(M.lo) + (sp.ends ? ' ' + sp.ends[0] : ''), 'ev-ax')); o.push(T(lw, ly + 12, f(M.hi) + (sp.ends ? ' ' + sp.ends[1] : ''), 'ev-ax', 'end')); if (!M.seq && W > 420) o.push(T(lw / 2, ly + 12, f(M.mid), 'ev-ax', 'middle'));
    o.push(R(lw + 18, ly - 8, 12, 8, C.s2)); o.push(T(lw + 35, ly, 'no reading', 'ev-ax'));
    return o.join('') + '</svg>';
  };
  D.map.rows = function (sp) { return [[sp.geo.states ? 'State' : 'Country', sp.label || 'Reading']].concat(sp.rows.filter(function (r) { return num(r.v) != null; }).sort(byDesc('v')).map(function (r) { return [r.n, (sp.f || fmt)(r.v)]; })); };

  /* ---------- water: parts that add up ---------- */
  D.water = function (sp, W) {
    var L = 8, n = sp.legs.length + (sp.total === false ? 0 : 1), slot = (W - L * 2) / n, H = sp.h || 250, top = 22, bot = 40, f = sp.f || fmt, run = 0, pos = [], lo = 0, hi = 0; sp.legs.forEach(function (l) { var a = run; run += l.v; pos.push([a, run]); lo = Math.min(lo, run, a); hi = Math.max(hi, run, a); }); var Y = lin(lo, hi, H - bot, top), o = [svgOpen(W, H, sp)]; o.push(Ln(L, Y(0), W - L, Y(0), C.mute));
    sp.legs.concat(sp.total === false ? [] : [{ n: sp.totalLabel || 'Total', v: run, tot: 1 }]).forEach(function (l, i) { var p = l.tot ? [0, run] : pos[i], x = L + slot * i, y1 = Y(Math.max(p[0], p[1])), y2 = Y(Math.min(p[0], p[1])), col = l.tot ? C.acc : l.c ? toneCol(l.c) : l.v >= 0 ? C.up : C.dn; o.push('<g' + tip(l.n + '\n' + f(l.v) + (l.t ? '\n' + l.t : '')) + '>' + R(x, top, slot, H - top - bot, 'transparent') + R(x + slot * 0.14, y1, slot * 0.72, Math.max(1.5, y2 - y1), col, ' rx="2"') + T(x + slot / 2, y1 - 5, f(l.v), 'ev-val', 'middle') + T(x + slot / 2, H - 22, clipT(l.n, slot - 4, 10.5), 'ev-axn', 'middle') + '</g>'); if (!l.tot && i < n - 1) o.push(Ln(x + slot * 0.86, Y(p[1]), x + slot * 1.14, Y(p[1]), C.mute)); });
    return o.join('') + '</svg>';
  };
  D.water.rows = function (sp) { return [['Part', 'Amount']].concat(sp.legs.map(function (l) { return [l.n, (sp.f || fmt)(l.v)]; })); };

  /* ---------- split: one whole ---------- */
  D.split = function (sp, W) {
    var P = sp.parts.filter(function (p) { return num(p.v) > 0; }), tot = P.reduce(function (s, p) { return s + p.v; }, 0), x = 0, lx = 0, ly = 68, o = [], f = sp.f || function (v) { return fmt(v, 0); };
    P.forEach(function (p, i) { var w = W * p.v / tot, col = p.c ? toneCol(p.c) : SERIES[i % 6], s = f(p.v), t = p.n + ' ' + s; o.push('<g' + tip(p.n + '\n' + s + ' (' + fmt(p.v / tot * 100, 0) + '%)' + (p.t ? '\n' + p.t : '')) + '>' + R(x + 1, 2, w - 2, 44, col, ' rx="4"') + (w > tw(s, 14) + 10 ? '<text x="' + (x + w / 2).toFixed(1) + '" y="29" text-anchor="middle" style="font:600 14px var(--evs);fill:' + ink(col) + '">' + esc(s) + '</text>' : '') + '</g>'); x += w; if (lx && lx + tw(t, 11) + 16 > W) { lx = 0; ly += 17; } o.push(R(lx, ly - 8, 9, 9, col, ' rx="2"') + T(lx + 14, ly, t, 'ev-lab')); lx += tw(t, 11) + 30; });
    return svgOpen(W, ly + 10, sp) + o.join('') + '</svg>';
  };
  D.split.rows = function (sp) { return [['Part', 'Amount']].concat(sp.parts.map(function (p) { return [p.n, fmt(p.v)]; })); };

  /* ---------- cols: counts or flows through time ---------- */
  D.cols = function (sp, W) {
    var n = sp.cats.length, H = sp._h || sp.h || 220, L = 48, Rr = 8, top = 10, bot = 22, S = sp.series, f = sp.f || function (v) { return fmt(v); }, pos = [], neg = []; sp.cats.forEach(function (_, i) { var a = 0, b = 0; S.forEach(function (s) { var v = num(s.v[i]) || 0; if (sp.group) { a = Math.max(a, v); b = Math.min(b, v); } else if (v > 0) a += v; else b += v; }); pos.push(a); neg.push(b); });
    var hi = Math.max.apply(null, pos.concat([0])), lo = Math.min.apply(null, neg.concat([0])); if (hi === lo) hi = lo + 1; var Y = lin(lo, hi, H - bot, top), sl = (W - L - Rr) / n, o = [svgOpen(W, H, sp)], ev = Math.max(1, Math.ceil(n / Math.max(2, Math.floor((W - L - Rr) / 58))));
    ticks(lo, hi, 4).forEach(function (t) { o.push(Ln(L, Y(t), W - Rr, Y(t), t === 0 ? C.mute : C.grid)); o.push(T(L - 6, Y(t) + 3.5, f(t), 'ev-ax', 'end')); });
    sp.cats.forEach(function (c, i) { var x = L + sl * i, a = 0, b = 0, bw = Math.max(1, sl * (sp.group ? 0.8 / S.length : 0.78)); o.push('<g' + tip((/^\d{4}-\d{2}/.test(c) ? nice(c) : c) + S.map(function (s) { return '\n' + s.n + ': ' + f(s.v[i]); }).join('')) + '>' + R(x, top, sl, H - top - bot, 'transparent')); S.forEach(function (s, j) { var v = num(s.v[i]); if (!v) return; var bs = sp.group ? 0 : v > 0 ? a : b, y1 = Y(Math.max(bs, bs + v)), y2 = Y(Math.min(bs, bs + v)); if (v > 0) a += v; else b += v; o.push(R(sp.group ? x + sl * 0.1 + j * bw : x + (sl - bw) / 2, y1, bw - (sl > 8 ? 1 : 0), Math.max(0.8, y2 - y1 - (S.length > 1 && !sp.group ? 1 : 0)), s.sign ? (v >= 0 ? C.up : C.dn) : s.c ? toneCol(s.c) : SERIES[j % 6], ' rx="' + (sl > 10 ? 1.5 : 0) + '"')); }); o.push('</g>'); if ((n - 1 - i) % ev === 0) o.push(T(i === n - 1 && sl < 40 ? W - 2 : x + sl / 2, H - 6, /^\d{4}-\d{2}-\d{2}/.test(c) ? nice(c, true) : /^\d{4}-\d{2}$/.test(c) ? nice(c).replace(' 20', " '") : c, 'ev-ax', i === n - 1 && sl < 40 ? 'end' : 'middle')); });
    if (sp.line) { var d = ''; sp.line.v.forEach(function (v, i) { if (num(v) != null) d += (d ? 'L' : 'M') + (L + sl * (i + 0.5)).toFixed(1) + ' ' + Y(v).toFixed(1); }); o.push('<path d="' + d + '" fill="none" stroke="' + C.tx + '" stroke-width="1.8"/>'); }
    return o.join('') + '</svg>';
  };
  D.cols.rows = function (sp) { var f = sp.f || fmt; return [['Date'].concat(sp.series.map(function (s) { return s.n; }))].concat(sp.cats.map(function (c, i) { return [c].concat(sp.series.map(function (s) { return f(s.v[i]); })); }).reverse()); };

  /* ---------- funnel: how many pass each test ---------- */
  D.funnel = function (sp, W) {
    var S = sp.steps.filter(function (s) { return num(s.v) != null; }), rh = 34, H = S.length * rh + 4, mx = Math.max.apply(null, S.map(function (s) { return s.v; })) || 1, lw = Math.min(W * 0.46, Math.max.apply(null, S.map(function (s) { return tw(s.n, 11.5); })) + 12), o = [svgOpen(W, H, sp)], f = sp.f || function (v) { return fmt(v, 0); };
    S.forEach(function (s, i) { var y = i * rh + 4, w = Math.max(2, (W - lw - 60) * (sp.log ? Math.log(1 + s.v) / Math.log(1 + mx) : s.v / mx)), last = i === S.length - 1; o.push('<g' + tip(s.n + '\n' + f(s.v) + (i ? '\n' + fmt(s.v / (S[i - 1].v || 1) * 100, 0) + '% of the step before' : '') + (s.t ? '\n' + s.t : '')) + '>' + T(0, y + 16, clipT(s.n, lw - 8, 11.5), 'ev-nm') + R(lw, y, w, rh - 10, last ? C.up : ramp(['#2f56b8', '#5b8cff'], i / Math.max(1, S.length - 1)), ' rx="3"') + T(lw + w + 7, y + 16, f(s.v), 'ev-val') + '</g>'); });
    if (sp.log) sp._note = 'Bar lengths are on a log scale so the small steps stay visible.'; return o.join('') + '</svg>';
  };
  D.funnel.rows = function (sp) { return [['Test', 'Names left']].concat(sp.steps.map(function (s) { return [s.n, fmt(s.v, 0)]; })); };

  /* ---------- kpi: headline numbers (html) ---------- */
  function spark(p, W, H, col) { var v = p.map(function (r) { return Array.isArray(r) ? r[1] : r; }).filter(function (x) { return num(x) != null; }); if (v.length < 3) return ''; var lo = Math.min.apply(null, v), hi = Math.max.apply(null, v), X = lin(0, v.length - 1, 2, W - 4), Y = lin(lo, hi === lo ? lo + 1 : hi, H - 3, 3), st = Math.max(1, Math.floor(v.length / W)), d = '', i; for (i = 0; i < v.length; i += st) d += (d ? 'L' : 'M') + X(i).toFixed(1) + ' ' + Y(v[i]).toFixed(1); d += 'L' + X(v.length - 1).toFixed(1) + ' ' + Y(v[v.length - 1]).toFixed(1); return '<svg width="' + W + '" height="' + H + '" aria-hidden="true"><path d="' + d + '" fill="none" stroke="' + (col || C.acc) + '" stroke-width="1.5"/><circle cx="' + X(v.length - 1).toFixed(1) + '" cy="' + Y(v[v.length - 1]).toFixed(1) + '" r="2.4" fill="' + (col || C.acc) + '"/></svg>'; }
  function kpis(list) { return '<div class="ev-kpis">' + list.filter(Boolean).map(function (k) { return '<div class="ev-kpi"' + (k.t ? tip(k.t) : '') + '><span>' + esc(k.n) + '</span><b' + (k.c ? ' style="color:' + toneCol(k.c) + '"' : '') + '>' + esc(k.v) + '</b>' + (k.sub ? '<em>' + esc(k.sub) + '</em>' : '') + (k.spark ? spark(k.spark, 96, 24, k.sc && toneCol(k.sc)) : '') + '</div>'; }).join('') + '</div>'; }

  /* ---------- the section ---------- */
  var CSS = '@media(max-width:560px){.jev .jev-h{flex-wrap:wrap}.jev .jev-h h3{flex:1 1 100%}}.jev{--evs:"IBM Plex Sans",Inter,system-ui,-apple-system,"Segoe UI",sans-serif;--evm:"IBM Plex Mono",ui-monospace,SFMono-Regular,Menlo,monospace;all:initial;display:block;box-sizing:border-box;width:100%;max-width:1400px;margin:14px auto 22px;padding:0 16px;color:' + C.tx + ';font:13px/1.45 var(--evs);text-align:left;clear:both;grid-column:1/-1;flex:1 1 100%;position:relative}.jev *{box-sizing:border-box}'
    + '.jev-top{display:flex;gap:6px 18px;align-items:baseline;justify-content:space-between;flex-wrap:wrap;margin:0 0 10px}.jev-read{flex:1 1 420px;margin:0;padding:0;border:0;background:none;text-shadow:none;font:600 17px/1.38 var(--evs);color:' + C.tx + ';letter-spacing:0;text-transform:none;max-width:920px}.jev-sub{margin:-4px 0 10px;font:400 13px/1.5 var(--evs);color:' + C.tx2 + ';max-width:920px}.jev-age{font:11.5px var(--evm);color:' + C.ax + ';white-space:nowrap}.jev-age.old{color:' + C.spx + '}'
    + '.jev-tools{display:inline-flex;gap:6px;align-items:center;flex-wrap:wrap}.jev-tools:empty{display:none}.jev-tools>button{position:static!important;box-sizing:border-box!important;display:inline-flex!important;align-items:center;height:24px!important;padding:0 9px!important;margin:0!important;border-radius:5px!important;border:1px solid ' + C.line + '!important;background:none!important;box-shadow:none!important;font:500 11.5px/22px var(--evs)!important;color:' + C.tx2 + '!important;cursor:pointer}.jev-tools>button:hover{color:' + C.tx + '!important;border-color:' + C.ax + '!important}'
    + '.jev-grid{display:grid;grid-template-columns:repeat(12,minmax(0,1fr));gap:12px}.jev-card{grid-column:span 6;min-width:0;background:' + C.s1 + ';border:1px solid ' + C.line + ';border-radius:8px;padding:12px 14px 10px;position:relative}.jev-card.w12{grid-column:span 12}.jev-card.w8{grid-column:span 8}.jev-card.w7{grid-column:span 7}.jev-card.w5{grid-column:span 5}.jev-card.w4{grid-column:span 4}.jev-card.w3{grid-column:span 3}@media(max-width:900px){.jev-card,.jev-card.w12,.jev-card.w8,.jev-card.w7,.jev-card.w5,.jev-card.w4,.jev-card.w3{grid-column:span 12}}'
    + '.jev-h{display:flex;gap:10px;align-items:baseline;justify-content:space-between;margin:0 0 2px}.jev-h h3{margin:0;padding:0;border:0;font:600 13.5px/1.35 var(--evs);color:' + C.tx + ';letter-spacing:0;text-transform:none}.jev-h span.b{display:flex;gap:4px;flex:none}.jev button{all:unset;cursor:pointer;font:11px var(--evs);color:' + C.ax + ';padding:1px 6px;border-radius:4px}.jev button:hover,.jev button.on{color:' + C.tx + ';background:' + C.s2 + '}.jev button:focus-visible{outline:2px solid ' + C.acc + '}'
    + '.jev-p{margin:0 0 6px;font:12px/1.45 var(--evs);color:' + C.tx2 + '}.jev-n{margin:5px 0 0;font:11px/1.4 var(--evs);color:' + C.ax + '}.jev-leg{display:flex;gap:4px 14px;flex-wrap:wrap;font:11px var(--evs);color:' + C.tx2 + ';margin:2px 0 4px}.jev-leg i{display:inline-block;width:10px;height:10px;border-radius:3px;margin-right:5px;vertical-align:-1px}.jev-leg i.o{border-radius:50%;border:1.6px solid ' + C.tx + ';width:9px;height:9px;background:none}.jev-leg i.l{height:3px;width:14px;vertical-align:3px}'
    + '.jev-plot{overflow-x:auto;overflow-y:hidden;-webkit-overflow-scrolling:touch}.jev svg{display:block;max-width:none;max-height:none;overflow:visible}.jev text{font:10.5px var(--evm);fill:' + C.ax + '}.jev text.ev-ax{fill:' + C.ax + ';font:10px var(--evm)}.jev text.ev-axn{fill:' + C.tx2 + ';font:10.5px var(--evs)}.jev text.ev-halo{paint-order:stroke;stroke:' + C.s1 + ';stroke-width:3.5px;stroke-linejoin:round}.jev text.ev-nm{fill:' + C.tx + ';font:11.5px var(--evs)}.jev text.ev-lab{fill:' + C.tx + ';font:10.5px var(--evs);paint-order:stroke;stroke:' + C.s1 + ';stroke-width:3px;stroke-linejoin:round}.jev text.ev-spx{fill:' + C.spx + ';font-weight:700}.jev text.ev-cor{fill:' + C.ax + ';font:600 11px var(--evs)}.jev text.ev-val{fill:' + C.tx2 + ';font:11px var(--evm);paint-order:stroke;stroke:' + C.s1 + ';stroke-width:4px;stroke-linejoin:round}.jev text.ev-cell{font:10.5px var(--evm)}.jev [data-k],.jev [data-h]{cursor:pointer}.jev .ev-row:hover rect:first-child{fill:rgba(255,255,255,.045)}'
    + '.ev-kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(132px,1fr));gap:10px}.ev-kpi{min-width:0}.ev-kpi span{display:block;font:11.5px/1.35 var(--evs);color:' + C.tx2 + '}.ev-kpi b{display:block;font:600 21px/1.25 var(--evs);color:' + C.tx + '}.ev-kpi em{display:block;font:normal 11px/1.35 var(--evs);color:' + C.ax + '}'
    + '.jev-tip{position:fixed;z-index:99999;pointer-events:none;background:#1c2029;border:1px solid #323642;border-radius:6px;padding:7px 9px;font:11.5px/1.45 var(--evs);color:' + C.tx + ';white-space:pre-line;max-width:300px;display:none;box-shadow:0 6px 24px rgba(0,0,0,.5)}.jev-tb{max-height:340px;overflow:auto}.jev-tb table{border-collapse:collapse;width:100%;font:11.5px var(--evm);color:' + C.tx2 + '}.jev-tb th{position:sticky;top:0;background:' + C.s2 + ';font:600 11px var(--evs);text-align:left;color:' + C.tx2 + ';padding:5px 8px;text-transform:none;letter-spacing:0}.jev-tb td{padding:4px 8px;border-bottom:1px solid ' + C.grid + '}.jev-tb td+td,.jev-tb th+th{text-align:right}';

  function legendHtml(sp) {
    var L = sp.legend || (sp.type === 'cols' && sp.series.length > 1 ? sp.series.map(function (s, i) { return [s.n, s.c || SERIES[i % 6]]; }).concat(sp.line ? [[sp.line.n, C.tx, 'l']] : []) : sp.type === 'rank' && sp.ringLabel ? [[sp.ringLabel, '', 'o']] : sp.type === 'strips' && sp.ringLabel ? [[sp.ringLabel, '', 'o']] : null);
    return L ? '<div class="jev-leg">' + L.map(function (l) { return '<span><i class="' + (l[2] || '') + '"' + (l[2] === 'o' ? '' : ' style="background:' + toneCol(l[1]) + '"') + '></i>' + esc(l[0]) + '</span>'; }).join('') + '</div>' : '';
  }
  function plot(sp, W) { if (sp.type === 'kpi') return kpis(sp.items); return D[sp.type](sp, Math.max(240, Math.round(W))); }
  function tableHtml(sp) { var r = D[sp.type].rows(sp); return '<div class="jev-tb"><table data-jh-own-order="1"><thead><tr>' + r[0].map(function (c) { return '<th>' + esc(c) + '</th>'; }).join('') + '</tr></thead><tbody>' + r.slice(1).map(function (x) { return '<tr>' + x.map(function (c) { return '<td>' + esc(c) + '</td>'; }).join('') + '</tr>'; }).join('') + '</tbody></table></div>'; }
  function card(sp, i, W) {
    var body = sp._tbl ? tableHtml(sp) : plot(sp, W), b = '';
    if (sp.type === 'hist') { var p = sp.series[0].p, yrs = (ms(p[p.length - 1][0]) - ms(p[0][0])) / 3.15576e10; [[1, '1Y'], [5, '5Y'], [10, '10Y'], [0, 'All']].forEach(function (s) { if (s[0] && yrs < s[0] * 1.2) return; if (!s[0] && yrs < 1.2) return; b += '<button type="button" data-ev-span="' + s[0] + '"' + ((sp._span || 0) === s[0] ? ' class="on"' : '') + '>' + s[1] + '</button>'; }); }
    if (sp.type !== 'kpi') b += '<button type="button" data-ev-tbl="1"' + (sp._tbl ? ' class="on"' : '') + '>' + (sp._tbl ? 'Chart' : 'Numbers') + '</button>';
    return (sp.title || b ? '<div class="jev-h"><h3>' + esc(sp.title || '') + '</h3><span class="b">' + b + '</span></div>' : '') + (sp.read ? '<p class="jev-p">' + esc(sp.read) + '</p>' : '') + (sp._tbl ? '' : legendHtml(sp)) + '<div class="jev-plot">' + body + '</div>' + (sp.note || sp._note ? '<p class="jev-n">' + esc([sp.note, sp._note].filter(Boolean).join(' ')) + '</p>' : '');
  }
  function ageOf(asOf, now) { var t = ms(asOf); if (!isFinite(t)) return null; return Math.floor((now - t) / 864e5); }
  function headHtml(v, now) {
    var a = ageOf(v.asOf, now), old = a != null && a > (v.sla || 5);
    return '<div class="jev-top"><h2 class="jev-read" data-jh-no-badge="1">' + esc(v.read || '') + '</h2>' + (v.asOf && a != null ? '<span class="jev-age' + (old ? ' old' : '') + '">Data from ' + esc(nice(v.asOf)) + (old ? ', ' + a + ' days old' : '') + '</span>' : '') + '<span class="jev-tools"></span></div>' + (v.sub ? '<p class="jev-sub">' + esc(v.sub) + '</p>' : '');
  }

  function pageName(win) { var p = String((win.location && win.location.pathname) || '').replace(/^\/+/, ''); if (!p || /\/$/.test(p)) p += 'index.html'; if (!/\.html$/.test(p)) p = PAGES[p + '.html'] ? p + '.html' : p; return p; }
  function place(doc, host) {
    var at = VIEWS[pageName(doc.defaultView || {})], el = at && at.before && doc.querySelector(at.before); if (el && el.parentNode) { el.parentNode.insertBefore(host, el); return true; }  // a page whose own markup is broken names its spot
    var h1 = doc.querySelector('main h1, .wrap h1, .container h1, h1'), a = null;
    if (h1) { a = h1; var up = h1.parentElement, n = 0; while (up && up !== doc.body && n++ < 5) { var r = up.getBoundingClientRect(); if ((/^(HEADER)$/.test(up.tagName) && r.height < 640) || (/\b(hero|header|head|hdr|top|page-head|masthead|intro|title|titlebar|topbar)\b/i.test(up.className || '') && r.height < 420) || (r.height < 230 && r.height > 0 && up.tagName !== 'MAIN' && !up.querySelector('section,nav,table,form'))) a = up; up = up.parentElement; } }
    if (a && a.parentNode && a !== doc.body) { var gs = doc.defaultView && doc.defaultView.getComputedStyle, pr = a.parentElement, it = a, up4 = 0, cs; while (gs && pr && pr !== doc.body && pr.tagName !== 'MAIN' && up4++ < 4) { cs = gs(pr); if (/flex/.test(cs.display) && !/^column/.test(cs.flexDirection) && pr.children.length > 1 && pr.getBoundingClientRect().height < 1100 && pr.clientWidth > 1.25 * it.getBoundingClientRect().width) a = pr; it = pr; pr = pr.parentElement; } var nx = a.nextElementSibling; while (nx && nx !== host && /^(P|NAV|SMALL)$/.test(nx.tagName) && nx.getBoundingClientRect().height < 130) { a = nx; nx = nx.nextElementSibling; } a.parentNode.insertBefore(host, a.nextSibling); }
    else if (doc.body) { doc.body.insertBefore(host, doc.body.firstChild); return false; }
    return true;
  }
  var cache = {};
  function load(win, key) {
    if (cache[key]) return cache[key];
    var go = function (u, o) { return win.fetch(u, o).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); if (!/\.gz(\?|$)/.test(u)) return r.json(); return r.arrayBuffer().then(function (b) { var h = new Uint8Array(b, 0, 2); if (h[0] !== 31 || h[1] !== 139) return JSON.parse(new TextDecoder().decode(b)); return new Response(new Blob([b]).stream().pipeThrough(new DecompressionStream('gzip'))).json(); }); }); };
    if (/^(FRED|YF):/.test(key)) { var id = key.replace(/^YF:/, ''); return cache[key] = go(/^YF:/.test(key) ? PROXY + '/yf-ohlc?symbol=' + encodeURIComponent(id) + '&range=max&interval=1mo&nowarehouse=1' : PROXY + '/series?id=' + encodeURIComponent(key)).then(function (d) { return d.bars ? d.bars.map(function (b) { return [new Date(b.time * 1000).toISOString().slice(0, 10), num(b.close)]; }) : (d.obs || []).map(function (o) { return Array.isArray(o) ? [o[0], num(o[1])] : [o.date, num(o.value)]; }).filter(function (p) { return p[1] != null; }); }).catch(function () { return null; }); }
    var mine = null; try { mine = win.performance.getEntriesByType('resource').filter(function (e) { var i = e.name.indexOf('/' + key); return i > 0 && /^(\?|$)/.test(e.name.slice(i + key.length + 1)) && e.responseEnd > 0; })[0]; } catch (e) {}
    return cache[key] = (mine ? go(mine.name, { cache: 'force-cache' }) : Promise.reject()).catch(function () { return go('/' + key); }).catch(function () { return go(S3 + key); }).catch(function () { return null; });
  }
  function openSymbol(win, s) { try { if (win.top && win.top !== win && typeof win.top.jhOpenSymbol === 'function') { win.top.jhOpenSymbol(s); return; } } catch (e) {} win.location.href = '/why.html?ticker=' + encodeURIComponent(s); }

  function draw(win, host, v) {
    var grid = host.querySelector('.jev-grid'), P = v.panels; if (!grid.children.length) grid.innerHTML = P.map(function (sp, i) { return '<div class="jev-card w' + (sp.w || (P.length === 1 ? 12 : 6)) + '" data-i="' + i + '" data-type="' + sp.type + '"></div>'; }).join('');
    P.forEach(function (sp, i) { var el = grid.children[i]; sp._h = 0; el.style.alignSelf = 'start'; el.innerHTML = card(sp, i, el.clientWidth - 30); });
    /* charts that can grow fill the row beside a taller card */
    var row = {}; P.forEach(function (sp, i) { var el = grid.children[i], t = Math.round(el.offsetTop); (row[t] = row[t] || []).push([sp, i, el, el.offsetHeight]); });
    Object.keys(row).forEach(function (t) { var mx = Math.max.apply(null, row[t].map(function (r) { return r[3]; })); row[t].forEach(function (r) { var sv = r[2].querySelector('.jev-plot svg'), gap = mx - r[3]; if (gap > 14 && sv && /^(quad|dist|cols|hist)$/.test(r[0].type)) { r[0]._h = Math.min(640, sv.getBoundingClientRect().height + gap); r[2].innerHTML = card(r[0], r[1], r[2].clientWidth - 30); } r[2].style.alignSelf = ''; }); });
  }
  /* the site's own buttons (Post to X, the written explanation, the list of every figure) stand in the picture's head, never over its newest data
     (Khalid, 2027-01-01: "it blocks the most current data . Like i cant see it"; 2026-12-31: "i need all the space i can get there") */
  function tools(doc, host) {
    var at = host.querySelector('.jev-tools'); if (!at || !host.offsetHeight) return;
    ['jhpx-btn', 'jhpai-fab'].map(function (id) { return doc.getElementById(id); }).concat([doc.querySelector('.jed-jump')]).forEach(function (b) { if (b && b.parentNode === doc.body) at.appendChild(b); });
  }
  function wire(win, host, v) {
    var doc = win.document, tipEl = doc.createElement('div'); tipEl.className = 'jev-tip'; host.appendChild(tipEl);
    function show(e, t) { tipEl.textContent = t; tipEl.style.display = 'block'; var w = tipEl.offsetWidth, h = tipEl.offsetHeight, x = e.clientX + 14, y = e.clientY + 14; if (x + w > win.innerWidth - 6) x = e.clientX - w - 12; if (y + h > win.innerHeight - 6) y = e.clientY - h - 12; tipEl.style.left = Math.max(4, x) + 'px'; tipEl.style.top = Math.max(4, y) + 'px'; }
    function hide() { tipEl.style.display = 'none'; var c = host.querySelectorAll('.ev-cur'), i; for (i = 0; i < c.length; i++) c[i].style.display = 'none'; }
    host.addEventListener('mousemove', function (e) {
      var g = e.target.closest && e.target.closest('[data-t]'); if (g) return show(e, g.getAttribute('data-t'));
      var cd = e.target.closest && e.target.closest('.jev-card[data-type=hist]'), sp = cd && v.panels[+cd.getAttribute('data-i')], sv = cd && cd.querySelector('.jev-plot svg'); if (!sp || !sp._hover || !sv || sp._tbl) return hide();
      var hv = sp._hover, bx = sv.getBoundingClientRect(), x = (e.clientX - bx.left) * hv.W / bx.width; if (x < hv.L || x > hv.R || e.clientY < bx.top || e.clientY > bx.bottom) return hide(); var t = hv.t0 + (x - hv.L) / (hv.R - hv.L) * (hv.t1 - hv.t0), o = [], d0 = null;
      hv.series.forEach(function (s) { var a = 0, b = s.p.length - 1; if (b < 0) return; while (b - a > 1) { var m = (a + b) >> 1; if (ms(s.p[m][0]) <= t) a = m; else b = m; } var k = Math.abs(ms(s.p[a][0]) - t) < Math.abs(ms(s.p[b][0]) - t) ? a : b; if (!d0) d0 = s.p[k][0]; o.push(s.n + ': ' + s.f(s.p[k][1])); if (hv.yc && s === hv.series[0]) { var mi = hv.main.indexOf(s.p[k]); if (mi >= 0 && hv.yc[mi] != null) o.push('From a year earlier: ' + hv.fy(hv.yc[mi])); } });
      var cur = sv.querySelector('.ev-cur'); if (cur) { cur.style.display = ''; cur.setAttribute('x1', x); cur.setAttribute('x2', x); } show(e, nice(d0) + '\n' + o.join('\n'));
    });
    host.addEventListener('mouseleave', hide);
    host.addEventListener('click', function (e) {
      var b = e.target.closest && e.target.closest('button'), cd = e.target.closest && e.target.closest('.jev-card'), sp = cd && v.panels[+cd.getAttribute('data-i')];
      if (b && sp) { e.preventDefault(); e.stopPropagation(); if (b.hasAttribute('data-ev-tbl')) sp._tbl = !sp._tbl; else sp._span = +b.getAttribute('data-ev-span') || 0; hide(); cd.innerHTML = card(sp, 0, cd.clientWidth - 30); return; }
      var k = e.target.closest && e.target.closest('[data-k],[data-h]'); if (k) { if (k.getAttribute('data-h')) win.location.href = k.getAttribute('data-h'); else openSymbol(win, k.getAttribute('data-k')); }
    });
  }
  function clean(v) { if (!v) return null; v.panels = (v.panels || []).filter(function (p) { if (!p || p.type === 'map' && !(p.geo && (p.geo.states || p.geo.paths))) return false; if (p.type === 'kpi') { p.items = p.items.filter(Boolean); return p.items.length > 0; } var a = p.type === 'hist' ? p.series.filter(function (s) { return s.p && s.p.length > 2; }) : p.type === 'events' ? p.events : p.pts || p.rows || p.values || p.lanes || p.events || p.items || p.legs || p.parts || p.cats || p.steps; if (p.type === 'hist') p.series = a; if (p.type === 'rank') a = a.filter(function (r) { return num(r.v) != null; }); if (p.type === 'strips') a = a.filter(function (r) { return num(r.pos) != null; }); return a && a.length > (p.type === 'dist' ? 7 : p.type === 'states' || p.type === 'hist' ? 0 : 1); }); return v.panels.length && v.read ? v : null; }

  var VIEWS = {};
  function add(page, spec) { VIEWS[page] = spec; }
  function boot(win) {
    if (!win || !win.document || win.__jhEngineView) return; var doc = win.document, st = win.__jhEngineView = { version: VERSION, status: 'none' }, page = pageName(win); st.page = page;
    if (!PAGES[page]) return;
    st.status = 'waiting';
    function go() {
      if (doc.querySelector('.jev:not([data-fold])') || (doc.body && doc.body.hasAttribute('data-jh-no-view'))) return; var spec = VIEWS[page]; if (!spec) { st.status = 'no view'; return; }
      st.status = 'loading'; Promise.all(spec.docs.map(function (k) { return load(win, k); })).then(function (L) { return new Promise(function (ok) { var t = 0; (function look() { if (t++ > 20 || doc.querySelector('h1')) ok(L); else win.setTimeout(look, 150); })(); }); }).then(function (L) {   // a page that writes its own title late is waited for, three seconds at most
        var d = {}, v = null; st.docs = {}; spec.docs.forEach(function (k, i) { d[k] = L[i]; st.docs[k] = L[i] ? 'read' : 'not read'; });
        try { v = clean(spec.view.apply(null, L.concat([d]))); } catch (e) { st.error = String(e && e.stack || e).slice(0, 300); }
        if (!v) { st.status = 'empty'; return; }
        if (!doc.getElementById('jev-css')) { var s = doc.createElement('style'); s.id = 'jev-css'; s.textContent = CSS; doc.head.appendChild(s); }
        var host = doc.createElement('section'); host.className = 'jev'; host.id = 'engine-view'; host.setAttribute('data-jh-own-order', '1'); host.setAttribute('data-jh-chrome', '1'); host.setAttribute('data-jh-no-modes', '1'); host.innerHTML = headHtml(v, win.__jhNow || Date.now()) + '<div class="jev-grid"></div>'; var seated = place(doc, host);
        try { draw(win, host, v); st.status = 'drawn'; st.panels = v.panels.map(function (p) { return p.type; }); st.read = v.read; } catch (e) { st.status = 'draw failed'; st.error = String(e && e.stack || e).slice(0, 300); host.parentNode.removeChild(host); return; }
        wire(win, host, v); var w0 = host.clientWidth, rt; win.addEventListener('resize', function () { clearTimeout(rt); rt = setTimeout(function () { if (host.clientWidth !== w0) { w0 = host.clientWidth; draw(win, host, v); } }, 180); });
        var n = 0, iv = win.setInterval(function () { if (++n > 40) win.clearInterval(iv); tools(doc, host); if (!seated && doc.contains(host) && doc.querySelector('h1')) seated = place(doc, host); if (!doc.contains(host)) { seated = place(doc, host); st.replaced = (st.replaced || 0) + 1; } if (host.clientWidth !== w0) { w0 = host.clientWidth; draw(win, host, v); } }, 1500);
      });
    }
    var s = doc.createElement('script'); s.src = FILES[PAGES[page]]; s.async = true; s.onload = function () { if (doc.readyState === 'loading') doc.addEventListener('DOMContentLoaded', function () { win.setTimeout(go, 60); }); else win.setTimeout(go, 60); }; s.onerror = function () { st.status = 'bundle not read'; }; doc.head.appendChild(s);
  }

  /* The view of another page, drawn into a given element: a page that was folded into this one keeps its picture (jh-fold.js).
     Resolves to 'drawn', or to the reason there is nothing to draw. */
  function show(win, page, into) {
    var doc = win.document; if (!PAGES[page]) return Promise.resolve('no view');
    return new Promise(function (ok) { if (VIEWS[page]) return ok(); var s = doc.createElement('script'); s.src = FILES[PAGES[page]]; s.async = true; s.onload = ok; s.onerror = ok; doc.head.appendChild(s); }).then(function () {
      var spec = VIEWS[page]; if (!spec) return 'bundle not read';
      return Promise.all(spec.docs.map(function (k) { return load(win, k); })).then(function (L) {
        var d = {}, v = null; spec.docs.forEach(function (k, i) { d[k] = L[i]; });
        try { v = clean(spec.view.apply(null, L.concat([d]))); } catch (e) { return 'view failed: ' + String(e && e.message || e); }
        if (!v) return 'empty';
        if (!doc.getElementById('jev-css')) { var c = doc.createElement('style'); c.id = 'jev-css'; c.textContent = CSS; doc.head.appendChild(c); }
        var host = doc.createElement('section'); host.className = 'jev'; host.setAttribute('data-fold', page); host.setAttribute('data-jh-own-order', '1'); host.setAttribute('data-jh-chrome', '1'); host.setAttribute('data-jh-no-modes', '1');
        host.innerHTML = headHtml(v, win.__jhNow || Date.now()) + '<div class="jev-grid"></div>'; into.appendChild(host);
        try { draw(win, host, v); } catch (e) { into.removeChild(host); return 'draw failed: ' + String(e && e.message || e); }
        wire(win, host, v); var w0 = host.clientWidth, rt; win.addEventListener('resize', function () { clearTimeout(rt); rt = setTimeout(function () { if (doc.contains(host) && host.clientWidth && host.clientWidth !== w0) { w0 = host.clientWidth; draw(win, host, v); } }, 180); });
        return 'drawn';
      });
    });
  }

  return { VERSION: VERSION, C: C, F: F, PAGES: PAGES, VIEWS: VIEWS, add: add, boot: boot, show: show, place: place, D: D, clean: clean, card: card, headHtml: headHtml, num: num, fmt: fmt, sgn: sgn, money: money, big: big, nice: nice, ms: ms, cap: cap, words: words, engine: engine, list: list, plural: plural, rowsOf: rowsOf, get: get, q: q, median: median, pctile: pctile, byDesc: byDesc, byAsc: byAsc, count: count, uniq: uniq, pts: pts, leadRank: leadRank, isSpx: isSpx, spxFirst: spxFirst, runs: runs, heat: heat, yearAgo: yearAgo };
});
