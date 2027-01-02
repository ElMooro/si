'use strict';
// The app's live readings from the site's engines: the market strip in the status bar, the Watch list
// (early warning, risk regime, smart money, global cycle), "what changed" with a Windows toast when a
// reading moves to a new band, and reminders before high-impact releases from the catalyst calendar.
// The functions at the top are pure (unit tested); Watcher does the fetching on a timer.

const TAPE_DOC = 'data/market-tape.json';
const CALENDAR_DOC = 'data/catalyst-calendar.json';
const { chartFor } = require('../shared/calchart');
const AL = require('./alarms');
const LV = require('./leverage');
const SX = require('./spxwatch');
const MW = require('./momwatch');
const QF = require('./quickfeeds');
const CA = require('./crisisalarm');
const WATCH_DOCS = {
  canary: 'data/canary-warroom.json',
  crisis: 'data/crisis-score.json',
  regime: 'data/regime-map.json',
  smart: 'data/smart-money-footprints.json',
  cycle: 'data/global-business-cycle.json',
  brain: 'data/brain-check.json',
  turns: 'data/trend-turns.json',
  surprise: 'data/surprise-index.json',
  world: 'data/world-indices.json',
  outlook: 'data/return-outlook.json',
};

const READINGS = [
  { id: 'canary', title: 'Early warning', href: '/canaries.html', tip: 'Canary war room: the master early warning level, 0 to 100' },
  { id: 'crisis', title: 'Crisis score', href: '/crisis-score.html', tip: 'Crisis score: the three most stressed of six areas (volatility, funding and dollar, early warning, official conditions, euro area, credit), each against its own last ten years. Areas at WATCH (60) or above flash red, faster at ELEVATED (75), STRESSED (85) and CRISIS (95).' },
  { id: 'regime', title: 'Risk regime', href: '/regime-map.html', tip: 'Risk map: what risk assets and the stores of value are doing together' },
  { id: 'smart', title: 'Smart money', href: '/smart-money-footprints.html', tip: 'Smart money footprints: share of stocks being bought and sold by informed money' },
  { id: 'cycle', title: 'Global cycle', href: '/global-cycle.html', tip: 'OECD leading indicators: the world index (100 = long-term trend) and how many countries are expanding' },
  { id: 'brain', title: 'Brain rules', href: '/brain-check.html', tip: 'Brain check: ideas from the brain notes that held up on history since 1996 and are switched on now' },
  { id: 'turns', title: 'Trend turns', href: '/trend-turns.html', tip: 'Trend turns: share of the economy whose change from a year earlier is improving, and measures that just turned' },
  { id: 'surprise', title: 'Data surprises', href: '/economic-surprise.html', tip: 'Economic surprise index: are US releases beating or missing the economists\' consensus (90 days, above +20 beating, below -20 missing)' },
  { id: 'world', title: 'World markets', href: '/world-indices.html', tip: 'World indices breadth: booming and rising markets minus falling and dumping ones, each in its own currency (+40 or more a broad boom, -40 or less a broad dump)' },
  { id: 'outlook', title: 'Return outlook', href: '/return-outlook.html', tip: 'Return outlook: what the S&P 500 did over the next 1 month, 6 months and 1 year after past months that looked like today (ten readings since the 1950s, tested month by month since 1975)' },
];
const READING_IDS = READINGS.map(r => r.id);

const num = (v) => (typeof v === 'number' && isFinite(v) ? v : (typeof v === 'string' && v.trim() !== '' && isFinite(+v) ? +v : null));
const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');
const fmt = (v, d = 1) => (v == null ? '' : v.toFixed(d));

// Khalid, 2026-12-13: areas starting to show stress (WATCH) and stressed ones flash red in Watch.
// flash 0 = calm, 1 WATCH, 2 ELEVATED, 3 STRESSED, 4 CRISIS (faster each step).
const CRISIS_BANDS = [{ from: 0, band: 'CALM' }, { from: 60, band: 'WATCH' }, { from: 75, band: 'ELEVATED' }, { from: 85, band: 'STRESSED' }, { from: 95, band: 'CRISIS' }];
const FLASH = { CALM: 0, WATCH: 1, ELEVATED: 2, STRESSED: 3, CRISIS: 4 };
function crisisBand(x, bands) {
  if (x == null) return null;
  const b = (Array.isArray(bands) && bands.length ? bands : CRISIS_BANDS).filter(z => z && num(z.from) != null && str(z.band)).sort((a, c) => a.from - c.from);
  let out = b.length ? b[0].band : null;
  for (const z of b) if (x >= z.from) out = z.band;
  return out;
}
function flashOf(band) { return FLASH[String(band || '').toUpperCase()] || 0; }
// The early warning room's own bands: WATCH and worse flash red too.
function canaryFlash(band) {
  const b = band.toUpperCase();
  if (/CRISIS|CRITICAL|SEVERE/.test(b)) return 4;
  if (/WARNING|HIGH|ALERT|STRESS/.test(b)) return 3;
  if (/ELEVATED/.test(b)) return 2;
  if (/WATCH/.test(b)) return 1;
  return 0;
}

function canaryTone(band) {
  const b = band.toUpperCase();
  if (/CALM|NORMAL|LOW/.test(b)) return 'good';
  if (/WARNING|CRITICAL|CRISIS|SEVERE|HIGH|ALERT/.test(b)) return 'bad';
  if (/WATCH|ELEVATED/.test(b)) return 'warn';
  return '';
}
function regimeTone(label) {
  const l = label.toUpperCase();
  if (/RISK-OFF|SELL-OFF|LIQUIDATION|FLIGHT/.test(l)) return 'bad';
  if (/RISK-ON|EVERYTHING UP/.test(l)) return 'good';
  if (/MIXED|BIFURCATED|NARROW|ROTATION/.test(l)) return 'warn';
  return '';
}

// One reading per engine document; a document that is missing or unreadable gives no reading.
function readingFrom(id, doc) {
  const meta = READINGS.find(r => r.id === id);
  if (!meta || !doc || typeof doc !== 'object') return null;
  const base = { id, title: meta.title, href: meta.href, tip: meta.tip };
  if (id === 'canary') {
    const m = doc.master || {};
    const band = str(m.band), lvl = num(m.early_warning_0_100);
    if (!band && lvl == null) return null;
    return { ...base, value: [band, lvl == null ? '' : fmt(lvl, 0) + '/100'].filter(Boolean).join(' '), state: band || null, tone: canaryTone(band), flash: canaryFlash(band),
      detail: str(m.headline), asOf: str(doc.generated_at || doc.as_of || doc.generated) };
  }
  if (id === 'crisis') {
    // The crisis score and the six areas it is built from, most stressed first.
    const score = num(doc.score);
    if (score == null) return null;
    const band = crisisBand(score, doc.bands) || str(doc.band);
    const areas = (Array.isArray(doc.parts) ? doc.parts : []).filter(p => p && num(p.pct) != null).map(p => {
      const b = crisisBand(num(p.pct), doc.bands);
      const ch = str(p.channel);
      return { channel: ch, name: ch.charAt(0).toUpperCase() + ch.slice(1), label: str(p.label), pct: num(p.pct), band: b, flash: flashOf(b), counts: !!p.counts_today };
    }).sort((a, b) => b.pct - a.pct);
    const hot = areas.filter(a => a.flash > 0);
    return { ...base, value: `${band} ${fmt(score, 0)}/100 · ${hot.length} of ${areas.length} areas under stress`, state: band, tone: flashOf(band) > 0 ? 'bad' : 'good', flash: flashOf(band), areas,
      detail: [`Crisis score ${fmt(score, 1)} (${band}); alarm line ${num(doc.alarm_at) == null ? '?' : doc.alarm_at}.`,
        hot.length ? 'At WATCH or above: ' + hot.map(a => `${a.name} ${fmt(a.pct, 0)} (${a.band})`).join(' · ') + '.' : 'No area at WATCH or above.'].join(' '),
      asOf: str(doc.generated_at || doc.as_of) };
  }
  if (id === 'regime') {
    const r = doc.regime || {};
    const label = str(r.label);
    if (!label || label === 'NOT READ') return null;
    return { ...base, value: label.charAt(0) + label.slice(1).toLowerCase(), state: label, tone: regimeTone(label),
      detail: str(r.summary), asOf: str(doc.generated_at || doc.as_of || doc.generated) };
  }
  if (id === 'smart') {
    const f = ((doc.market || {}).footprints) || {};
    const b = num(f.buying_share_pct), s = num(f.selling_share_pct);
    if (b == null || s == null) return null;
    const gap = b - s;
    const side = gap > 3 ? 'Buying' : gap < -3 ? 'Selling' : 'Mixed';
    const t = ((doc.market || {}).tape) || {};
    const acc = num(t.accumulation_share_pct), dist = num(t.distribution_share_pct);
    return { ...base, value: `${side}: ${fmt(b, 0)}% bought, ${fmt(s, 0)}% sold`, state: side, tone: side === 'Buying' ? 'good' : side === 'Selling' ? 'bad' : 'warn',
      detail: acc != null && dist != null ? `Whole market tape: ${fmt(acc, 0)}% of stocks under accumulation, ${fmt(dist, 0)}% under distribution.` : '',
      asOf: str(doc.as_of || doc.generated_at) };
  }
  if (id === 'cycle') {
    // The page keeps the engine's inherited portfolio advice out of view, so the app shows only the readings.
    const g = doc.global_composite_latest || {};
    const cli = num(g.cli), breadth = num(g.expansion_breadth_pct);
    if (cli == null) return null;
    const side = cli >= 100 ? 'Above trend' : 'Below trend';
    const most = breadth == null ? '' : breadth >= 50 ? 'most countries expanding' : 'most countries not expanding';
    return { ...base, value: ['World ' + fmt(cli, 1), breadth == null ? '' : fmt(breadth, 0) + '% expanding'].filter(Boolean).join(' · '),
      state: [side, most].filter(Boolean).join(', '), tone: cli >= 100 ? 'good' : 'warn',
      detail: `World leading index ${fmt(cli, 2)} (100 = long-term trend)${str(g.period) ? ', latest month ' + str(g.period) : ''}.`,
      asOf: str(doc.generated_at || doc.as_of || doc.generated) };
  }
  if (id === 'brain') {
    // Only ideas that held up on history count here; a toast fires when the set switched on changes.
    if (!Array.isArray(doc.rules)) return null;
    // Brain check 2.0 adds the rules from the full brain read (rules2); both lists count.
    const all = doc.rules.concat(Array.isArray(doc.rules2) ? doc.rules2 : []);
    const on = all.filter(r => r && r.on_now && (r.verdict === 'held' || r.verdict === 'held_thin'));
    const warn = on.filter(r => num(r.dir) != null && r.dir < 0);
    return { ...base, value: on.length ? `${on.length} switched on${warn.length ? `, ${warn.length} warning` : ''}` : 'None switched on',
      state: on.map(r => str(r.key)).sort().join(',') || 'none', tone: warn.length ? 'bad' : on.length ? 'good' : '',
      detail: on.length ? on.map(r => str(r.idea)).join(' · ') : 'No idea that held up on history is switched on.',
      asOf: str(doc.generated) };
  }
  if (id === 'turns') {
    // The economy's share improving sets the band; a toast also fires for each new turn that has held (newTurns).
    const h = doc.head || {};
    const econ = num(h.econ);
    if (econ == null) return null;
    const mk = num(h.markets);
    const band = econ >= 65 ? 'Strong' : econ < 35 ? 'Weak' : 'Middling';
    const held = turnsHeld(doc).slice(0, 4);
    return { ...base, value: `Economy ${fmt(econ, 0)}% improving${mk == null ? '' : ` · markets ${fmt(mk, 0)}%`}`, state: band,
      tone: band === 'Strong' ? 'good' : band === 'Weak' ? 'bad' : 'warn',
      detail: [`${band} band${str(h.month) ? ', latest full month ' + str(h.month) : ''}.`,
        held.length ? 'Latest turns: ' + held.map(t => `${str(t.name)} ${t.dir === 'up' ? 'up' : 'down'} (${t.tone === 'good' ? 'good news' : t.tone === 'bad' ? 'bad news' : 'mixed'})`).join(' · ') : ''].filter(Boolean).join(' '),
      asOf: str(doc.generated) };
  }
  if (id === 'surprise') {
    const h = doc.head || {};
    const us = num(h.us_growth);
    if (us == null) return null;
    const band = us >= 20 ? 'Beating' : us <= -20 ? 'Missing' : 'In line';
    const sig = (v) => (v > 0 ? '+' : v < 0 ? '-' : '') + Math.abs(v).toFixed(0);
    const w = num(h.world_growth), inf = num(h.us_inflation), was = num(h.us_growth_4w);
    return { ...base, value: `US ${sig(us)} ${band.toLowerCase()}${w == null ? '' : ` · world ${sig(w)}`}`, state: band,
      tone: band === 'Beating' ? 'good' : band === 'Missing' ? 'bad' : '',
      detail: [`US releases against consensus: ${sig(us)}${was == null ? '' : ` (4 weeks ago ${sig(was)})`}.`,
        inf == null ? '' : `US inflation surprise ${sig(inf)}${inf >= 20 ? ', prices hotter than expected' : inf <= -20 ? ', prices cooler than expected' : ''}.`].filter(Boolean).join(' '),
      asOf: str(doc.generated) };
  }
  if (id === 'world') {
    // Global stock market breadth: one bar per group (developed, emerging, frontier, Hong Kong, Korea, Japan) and every market combined.
    const groups = Array.isArray(doc.groups) ? doc.groups : [];
    const w = groups.find(g => g && g.id === 'world');
    const now = (w && w.now) || null;
    const net = now ? num(now.net) : null;
    if (net == null) return null;
    const label = str(now.label) || 'Mixed';
    const c = now.counts || {};
    const sig = (v) => (v > 0 ? '+' : v < 0 ? '-' : '') + Math.abs(v).toFixed(0);
    const tone = (l) => (/boom|up/i.test(l) ? 'good' : /dump/i.test(l) ? 'bad' : /down/i.test(l) ? 'warn' : '');
    const order = ['developed', 'emerging', 'frontier', 'HK', 'KR', 'JP', 'world'];
    const bars = order.map(gid => groups.find(g => g && g.id === gid)).filter(Boolean).map(g => {
      const b = g.now || {};
      const counts = {};
      for (const k of ['DUMPING', 'FALLING', 'MIXED', 'RISING', 'BOOMING']) counts[k] = Math.max(0, Math.round(num((b.counts || {})[k]) || 0));
      return { id: g.id, name: g.id === 'world' ? 'All markets' : str(g.short) || str(g.name), n: num(b.n) || 0, net: num(b.net), label: str(b.label), tone: tone(str(b.label)), counts };
    });
    const parts = bars.filter(b => b.id !== 'world' && b.label).map(b => `${b.name} ${b.label.toLowerCase()} (${sig(b.net)})`);
    return { ...base, value: `${label} ${sig(net)} · ${num(c.BOOMING) || 0} booming, ${num(c.DUMPING) || 0} dumping`, state: label, tone: tone(label), bars,
      detail: [`${num(now.n) || 0} national markets: ${num(c.BOOMING) || 0} booming, ${num(c.RISING) || 0} rising, ${num(c.MIXED) || 0} mixed, ${num(c.FALLING) || 0} falling, ${num(c.DUMPING) || 0} dumping.`,
        parts.length ? parts.join(' · ') + '.' : ''].filter(Boolean).join(' '),
      asOf: str(doc.generated) };
  }
  if (id === 'outlook') {
    // S&P 500 over the next 1 month, 6 months and 1 year: the expected change against the usual result, from history.
    const hz = doc.horizons || {};
    const sig = (v) => (v > 0 ? '+' : v < 0 ? '-' : '') + Math.abs(v).toFixed(1) + '%';
    const names = { '1m': '1 month', '6m': '6 months', '12m': '1 year' };
    const cols = ['1m', '6m', '12m'].map(k => {
      const h = hz[k] || {};
      const e = num(h.expected), u = num(h.usual);
      if (e == null) return null;
      const v = str(h.verdict);
      return { key: k, name: names[k], expected: e, usual: u, up: num(h.prob_up), usualUp: num(h.usual_up), low: num(h.range_low), high: num(h.range_high),
        verdict: v, record: str(h.record), tone: /better/i.test(v) ? 'good' : /worse/i.test(v) ? 'bad' : '' };
    }).filter(Boolean);
    if (cols.length < 3) return null;
    const y = cols[2];
    return { ...base, value: cols.map(c => `${c.key === '12m' ? '1y' : c.key} ${sig(c.expected)}`).join(' · '), state: y.verdict || 'About usual', tone: y.tone, cols,
      detail: cols.map(c => `${c.name}: ${sig(c.expected)} (usual ${c.usual == null ? '?' : sig(c.usual)}), ${c.up == null ? '?' : c.up.toFixed(0)}% chance of a gain, ${c.verdict.toLowerCase()}.`).join(' ') +
        (str((doc.head || {}).as_of) ? ` Readings as of ${str(doc.head.as_of)}.` : ''),
      asOf: str(doc.generated) };
  }
  return null;
}

// Turns that have held for at least a month, newest first.
function turnsHeld(doc) {
  const list = Array.isArray(doc && doc.recent_turns) ? doc.recent_turns : [];
  return list.filter(t => t && t.held && str(t.key) && str(t.m));
}
// Held turns not seen before. The first look only remembers what is there, so the app never opens with a burst.
function newTurns(doc, seen) {
  const all = turnsHeld(doc).map(t => ({ ...t, id: `${str(t.key)}|${str(t.m)}|${t.dir}` }));
  if (!Array.isArray(seen)) return { fresh: [], seen: all.map(t => t.id) };
  const known = new Set(seen);
  const fresh = all.filter(t => !known.has(t.id));
  return { fresh, seen: [...new Set([...all.map(t => t.id), ...seen])].slice(0, 400) };
}
function turnsToast(fresh) {
  if (!fresh.length) return null;
  const word = (t) => `${str(t.name)} ${t.dir === 'up' ? 'up' : 'down'}${t.tone === 'good' ? ' (good news)' : t.tone === 'bad' ? ' (bad news)' : ''}`;
  const good = fresh.filter(t => t.tone === 'good').length, bad = fresh.filter(t => t.tone === 'bad').length;
  return { title: fresh.length === 1 ? `Trend turn: ${word(fresh[0])}` : `${fresh.length} measures turned: ${good} good, ${bad} bad`,
    body: fresh.length === 1 ? 'Its change from a year earlier has turned and held a month.' : fresh.slice(0, 4).map(word).join(' · ') + (fresh.length > 4 ? ` · and ${fresh.length - 4} more` : ''),
    href: '/trend-turns.html' };
}

function readings(docs) {
  return READING_IDS.map(id => readingFrom(id, docs && docs[id])).filter(Boolean);
}

// Readings whose band or label moved since the last look. A reading seen for the first time is not a change.
function changes(prevStates, list) {
  const out = [];
  for (const r of list) {
    const was = prevStates && prevStates[r.id];
    if (r.state && was && was !== r.state) out.push({ id: r.id, title: r.title, href: r.href, from: was, to: r.state, value: r.value });
  }
  return out;
}
function statesOf(list, prev) {
  const s = { ...(prev || {}) };
  for (const r of list) if (r.state) s[r.id] = r.state;
  return s;
}

// What chart.html charts for a tape item: index symbols as they are, the rest through names chart.html already
// knows (its own aliases: BTCUSD, GOLD, US10Y, VIX). Anything else (the broad dollar, CPI) is not chartable.
const CHART_BY_SYMBOL = { BTCUSD: 'BTCUSD', GCUSD: 'GOLD', CLUSD: 'USOIL' };
const CHART_BY_LABEL = { US10Y: 'US10Y', VIX: 'VIX', SPX: '^GSPC', COMP: '^IXIC', DXY: 'DXY', GOLD: 'GOLD', BTC: 'BTCUSD' };
function chartSymbol(sym, label) {
  if (/^\^[A-Z]{2,6}$/.test(sym)) return sym;
  if (CHART_BY_SYMBOL[sym]) return CHART_BY_SYMBOL[sym];
  return CHART_BY_LABEL[String(label || '').toUpperCase()] || '';
}

// The market strip: the site's own market tape, in its order.
function tapeItems(doc) {
  const items = (doc && Array.isArray(doc.items)) ? doc.items : [];
  const out = [];
  for (const it of items) {
    if (!it || typeof it !== 'object') continue;
    const value = num(it.value);
    const label = str(it.label) || str(it.definition) || str(it.provider_symbol);
    if (!label || value == null) continue;
    const sym = str(it.provider_symbol).toUpperCase();
    const chart = chartSymbol(sym, label);
    out.push({ label, value, display: str(it.display), chg: num(it.chg_pct), unit: str(it.unit), symbol: sym, chart,
      source: str(it.source), observed: str(it.observed_at || it.observation_date), definition: str(it.definition) });
  }
  return out;
}

// ---------- the catalyst calendar ----------
function eventTime(e) {
  if (!e || !/^\d{4}-\d{2}-\d{2}$/.test(String(e.date || ''))) return null;
  const t = /^(\d{1,2}):(\d{2})/.exec(String(e.time || ''));
  if (!t || (t[1] === '00' && t[2] === '00')) return null;   // the economic calendar writes 00:00 for a day with no time
  const ms = Date.parse(`${e.date}T${t[1].padStart(2, '0')}:${t[2]}:00Z`);
  return isFinite(ms) ? ms : null;
}
function eventDay(e) {
  const ms = Date.parse(`${e && e.date}T00:00:00Z`);
  return isFinite(ms) ? ms : null;
}
const US = /^(US|USA|U\.S\.|UNITED STATES)$/i;
function isUS(e) { return e.type === 'FOMC' || US.test(String(e.country || '')) || /^US\b/.test(String(e.subtitle || '')); }
function eventId(e) { return [e.date, e.time || '', e.type, e.country || '', e.title].join('|'); }

// High-impact releases and central bank decisions in the next `days` days, soonest first.
// scope: 'us' = US releases and the Fed, 'all' = every country the calendar lists.
function upcoming(doc, now, { days = 7, scope = 'us', limit = 12 } = {}) {
  const events = (doc && Array.isArray(doc.events)) ? doc.events : [];
  const end = now + days * 86400000;
  const today = Date.parse(new Date(now).toISOString().slice(0, 10) + 'T00:00:00Z');
  const out = [];
  for (const e of events) {
    if (!e || !(e.type === 'ECON' || e.type === 'FOMC')) continue;
    if (String(e.impact || '').toUpperCase() !== 'HIGH' && e.type !== 'FOMC') continue;
    if (scope !== 'all' && !isUS(e)) continue;
    const at = eventTime(e);
    const day = eventDay(e);
    if (at != null ? (at < now - 30 * 60000 || at > end) : (day == null || day < today || day > end)) continue;
    const ch = chartFor(e);
    out.push({ id: eventId(e), at, date: e.date, title: str(e.title), subtitle: str(e.subtitle), type: e.type, country: str(e.country) || (e.type === 'FOMC' ? 'US' : ''), chart: ch ? ch.s : '', chartWhat: ch ? ch.what : '' });
  }
  out.sort((a, b) => ((a.at != null ? a.at : eventDay(a) + 86399000) - (b.at != null ? b.at : eventDay(b) + 86399000)) || a.title.localeCompare(b.title));
  return out.slice(0, limit);
}

// Releases that start within `leadMin` minutes and have not been reminded yet.
function due(list, now, reminded, leadMin = 15) {
  const seen = new Set(reminded || []);
  return list.filter(e => e.at != null && !seen.has(e.id) && e.at - now <= leadMin * 60000 && e.at - now > -2 * 60000);
}

// ---------- the runner ----------
class Watcher {
  constructor({ fetchDoc, store, notify, onWatch, onTape, log, now }) {
    this.fetchDoc = fetchDoc;           // (path) => Promise<object|null>
    this.store = store;
    this.notify = notify || (() => {});  // ({ title, body, href }) => void
    this.onWatch = onWatch || (() => {});
    this.onTape = onTape || (() => {});
    this.log = log || (() => {});
    this.now = now || (() => Date.now());
    this.tape = { items: [], at: null, generated: '' };
    this.watch = { readings: [], log: this.store.get('watchLog') || [], upcoming: [], at: null, calendarAt: '' };
    this.calendar = null;
    this.timers = [];
  }
  state() {
    return { ...this.watch, notify: this.store.get('watchNotify') || {}, remindScope: this.store.get('remindScope') || 'us' };
  }
  async refreshTape() {
    const doc = await this.fetchDoc(TAPE_DOC);
    if (!doc) return false;
    this.tape = { items: tapeItems(doc), at: new Date(this.now()).toISOString(), generated: str(doc.generated_at || doc.generated) };
    this.onTape(this.tape);
    return true;
  }
  async refreshWatch() {
    const docs = {};
    await this.refreshCrisis();
    await Promise.all(READING_IDS.map(async id => { docs[id] = await this.fetchDoc(WATCH_DOCS[id]); }));
    const list = readings(docs);
    if (!list.length) {
      // No engine reading came back this time (Windows test 2026-12-19: reads stalled). The other Watch blocks still
      // refresh, so the S&P 500 screens, alarms, leverage and momentum show without waiting for the readings.
      await this.refreshAlarms(); await this.refreshLeverage(); await this.refreshSpx(); await this.refreshMomentum();
      this.onWatch(this.state());
      return false;
    }
    const prev = this.store.get('watchState') || {};
    const moved = changes(prev, list);
    this.store.set('watchState', statesOf(list, prev));
    if (moved.length) {
      const stamp = new Date(this.now()).toISOString();
      const logList = [...moved.map(m => ({ ...m, at: stamp })), ...(this.store.get('watchLog') || [])].slice(0, 40);
      this.store.set('watchLog', logList);
      const on = this.store.get('watchNotify') || {};
      for (const m of moved) {
        if (on[m.id] === false) continue;
        this.notify({ title: `${m.title}: ${m.to}`, body: `Was ${m.from}. Now ${m.value}.`, href: m.href });
      }
      this.log(`watch changed: ${moved.map(m => `${m.id} ${m.from} -> ${m.to}`).join(', ')}`);
    }
    if (docs.turns) this.checkTurns(docs.turns);
    await this.refreshAlarms();
    await this.refreshLeverage();
    await this.refreshSpx();
    await this.refreshMomentum();
    this.watch.readings = list;
    this.watch.log = this.store.get('watchLog') || [];
    this.watch.at = new Date(this.now()).toISOString();
    this.onWatch(this.state());
    return true;
  }
  // The Alarms section: four blocks from the alarm board. A toast when a block's band rises.
  async refreshAlarms() {
    let doc = null;
    try { doc = await this.fetchDoc(AL.ALARM_DOC); } catch (e) { doc = null; }
    const al = AL.alarmsFrom(doc);
    if (!al) return null;
    const prev = this.store.get('alarmState');
    const moved = prev ? AL.alarmChanges(prev, al) : [];
    this.store.set('alarmState', AL.alarmStates(al));
    if (moved.length) {
      const stamp = new Date(this.now()).toISOString();
      this.store.set('watchLog', [...moved.map(m => ({ id: 'alarms', title: m.title, href: m.href, from: m.from, to: m.to, value: '', at: stamp })), ...(this.store.get('watchLog') || [])].slice(0, 40));
      if ((this.store.get('watchNotify') || {}).alarms !== false) {
        for (const m of moved.filter(x => x.up)) this.notify({ title: `${m.title} alarm: ${m.to}`, body: `Was ${m.from}. ${m.why}`.slice(0, 380), href: m.href });
      }
      this.log(`alarms changed: ${moved.map(m => `${m.id} ${m.from} -> ${m.to}`).join(', ')}`);
    }
    this.watch.alarms = al;
    return al;
  }
  // The Leverage section: margin debt and 3x bull and inverse funds, from the leverage pulse.
  async refreshLeverage() {
    let doc = null;
    try { doc = await this.fetchDoc(LV.LEVERAGE_DOC); } catch (e) { doc = null; }
    const lv = LV.leverageFrom(doc);
    if (lv) this.watch.leverage = lv;
    return lv;
  }
  // The crisis alarm's chip in the bottom bar: his rule on the dollar, CCC bonds and overnight repo.
  async refreshCrisis() {
    let doc = null;
    try { doc = await this.fetchDoc(CA.CRISIS_DOC); } catch (e) { doc = null; }
    if (doc) this.crisisDoc = doc; // one failed read keeps the last one until it is too old
    this.watch.crisis = CA.crisisFrom(doc || this.crisisDoc, this.now());
    return this.watch.crisis;
  }
  // S&P 500 screens inside Watch: the largest members dumping, at lows and highs, near a ceiling, with a floor, candles,
  // Bollinger bands and double bottoms and tops, from the S&P 500 Watch engine.
  async refreshSpx() {
    let doc = null;
    try { doc = await this.fetchDoc(SX.SPX_DOC); } catch (e) { doc = null; }
    const sx = SX.spxFrom(doc);
    if (sx) this.watch.spx = sx;
    return sx;
  }
  // Momentum inside Watch: the S&P 500's own momentum, sectors ranked, the most and least momentum stocks (leaders first).
  async refreshMomentum() {
    let doc = null, order = null;
    try { doc = await this.fetchDoc(MW.MOM_DOC); } catch (e) { doc = null; }
    try { order = await this.fetchDoc(MW.ORDER_DOC); } catch (e) { order = null; }
    const mm = MW.momFrom(doc, order);
    if (mm) this.watch.momentum = mm;
    return mm;
  }
  checkTurns(doc) {
    const r = newTurns(doc, this.store.get('turnsSeen'));
    this.store.set('turnsSeen', r.seen);
    const n = turnsToast(r.fresh);
    if (!n) return [];
    const stamp = new Date(this.now()).toISOString();
    const entries = r.fresh.slice(0, 6).map(t => ({ id: 'turns', title: str(t.name), href: '/trend-turns.html', from: t.dir === 'up' ? 'falling' : 'rising', to: t.dir === 'up' ? 'rising' : 'falling', value: '', at: stamp }));
    this.store.set('watchLog', [...entries, ...(this.store.get('watchLog') || [])].slice(0, 40));
    if ((this.store.get('watchNotify') || {}).turns !== false) this.notify(n);
    this.log(`trend turns: ${r.fresh.map(t => t.id).join(', ')}`);
    return r.fresh;
  }
  async refreshCalendar() {
    const doc = await this.fetchDoc(CALENDAR_DOC);
    if (doc) { this.calendar = doc; this.watch.calendarAt = str(doc.as_of || doc.generated_at); }
    this.recomputeUpcoming();
    return !!doc;
  }
  recomputeUpcoming() {
    const scope = this.store.get('remindScope') || 'us';
    this.watch.upcoming = this.calendar ? upcoming(this.calendar, this.now(), { scope: scope === 'off' ? 'us' : scope }) : [];
    // The Economic calendar button's panel: every country's high-impact releases and central bank decisions for two weeks.
    this.watch.calendarAll = this.calendar ? upcoming(this.calendar, this.now(), { scope: 'all', days: 14, limit: 60 }) : [];
    if (this.earningsDoc) this.watch.earnings = QF.earningsSoon(this.earningsDoc, this.now(), { days: 7, limit: 30 });
    this.onWatch(this.state());
  }
  // News and earnings for the News and Economic calendar buttons.
  async refreshFeeds() {
    let news = null, earn = null;
    try { news = await this.fetchDoc(QF.NEWS_DOC); } catch (e) { news = null; }
    try { earn = await this.fetchDoc(QF.EARNINGS_DOC); } catch (e) { earn = null; }
    if (news) this.watch.news = { items: QF.marketNews(news, { limit: 30 }), generated: str(news.generated_at) };
    if (earn) { this.earningsDoc = earn; this.watch.earningsAt = str(earn.as_of || earn.generated_at); }
    this.recomputeUpcoming();
    return !!(news || earn);
  }
  checkReminders() {
    const scope = this.store.get('remindScope') || 'us';
    if (scope === 'off' || !this.calendar) return [];
    const list = upcoming(this.calendar, this.now(), { scope, days: 1, limit: 50 });
    const fire = due(list, this.now(), this.store.get('reminded'));
    if (!fire.length) return [];
    const keep = (this.store.get('reminded') || []).slice(-200);
    this.store.set('reminded', [...keep, ...fire.map(e => e.id)]);
    for (const e of fire) {
      const mins = Math.max(0, Math.round((e.at - this.now()) / 60000));
      this.notify({ title: `${e.title} ${mins > 0 ? 'in ' + mins + ' min' : 'now'}`, body: [e.country && e.country !== 'US' ? e.country : '', e.subtitle].filter(Boolean).join(' · ') || 'High-impact release', href: '/catalyst-calendar.html' });
    }
    return fire;
  }
  setNotify(id, on) {
    if (!READING_IDS.includes(id) && id !== 'alarms') return;
    this.store.set('watchNotify', { ...(this.store.get('watchNotify') || {}), [id]: !!on });
    this.onWatch(this.state());
  }
  setRemindScope(v) {
    if (!['us', 'all', 'off'].includes(v)) return;
    this.store.set('remindScope', v);
    this.recomputeUpcoming();
  }
  start({ tapeMs = 5 * 60000, watchMs = 15 * 60000, calendarMs = 60 * 60000, feedsMs = 30 * 60000, tickMs = 60000 } = {}) {
    const run = (fn) => { Promise.resolve().then(fn).catch(e => this.log('watch ' + (e && e.message))); };
    run(() => this.refreshTape()); run(() => this.refreshWatch()); run(() => this.refreshCalendar()); run(() => this.refreshFeeds());
    this.timers.push(setInterval(() => run(() => this.refreshFeeds()), feedsMs));
    this.timers.push(setInterval(() => run(() => this.refreshTape()), tapeMs));
    this.timers.push(setInterval(() => run(() => this.refreshWatch()), watchMs));
    this.timers.push(setInterval(() => run(() => this.refreshCalendar()), calendarMs));
    this.timers.push(setInterval(() => { try { this.checkReminders(); this.recomputeUpcoming(); } catch (e) { this.log('reminders ' + (e && e.message)); } }, tickMs));
  }
  stop() { this.timers.forEach(clearInterval); this.timers = []; }
}

module.exports = { CRISIS_BANDS, crisisBand, flashOf, canaryFlash, READINGS, READING_IDS, WATCH_DOCS, TAPE_DOC, CALENDAR_DOC, readingFrom, readings, turnsHeld, newTurns, turnsToast, changes, statesOf, tapeItems, eventTime, upcoming, due, isUS, Watcher };
