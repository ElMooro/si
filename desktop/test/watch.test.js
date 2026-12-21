'use strict';
const test = require('node:test');
const assert = require('node:assert');
const os = require('os'), fs = require('fs'), path = require('path');
const W = require('../src/main/watch');
const WS = require('../src/main/workspaces');
const { classify } = require('../src/main/links');
const { Store } = require('../src/main/store');

// Shapes as the engines write them (read from S3 by ops 7496 on Dec 11, values from that read).
const canary = { generated_at: '2026-12-11T22:00:00Z', master: { early_warning_0_100: 20.3, band: 'WATCH', headline: 'Early warning is on watch.' }, barometer: { score: 45.1, band: 'ELEVATED' } };
const regime = { generated_at: '2026-12-11T21:00:00Z', regime: { label: 'BROAD RISK-OFF', summary: 'Risk assets are falling broadly.' } };
const smart = { as_of: '2026-12-11', market: { footprints: { buying_share_pct: 28.0, selling_share_pct: 21.9 }, tape: { accumulation_share_pct: 20.6, distribution_share_pct: 53.6 } } };
const cycle = { global_composite_latest: { cli: 98.69, expansion_breadth_pct: 46.6, global_z: -0.132, period: '2026-12' }, portfolio_action: 'WAIT' };

test('four readings, one per engine, each opening its page', () => {
  const r = W.readings({ canary, regime, smart, cycle });
  assert.deepStrictEqual(r.map(x => x.id), ['canary', 'regime', 'smart', 'cycle']);
  assert.deepStrictEqual(r.map(x => x.href), ['/canaries.html', '/regime-map.html', '/smart-money-footprints.html', '/global-cycle.html']);
  assert.strictEqual(r[0].value, 'WATCH 20/100');
  assert.strictEqual(r[0].state, 'WATCH');
  assert.strictEqual(r[0].tone, 'warn');
  assert.strictEqual(r[1].value, 'Broad risk-off');
  assert.strictEqual(r[1].tone, 'bad');
  assert.strictEqual(r[2].value, 'Buying: 28% bought, 22% sold');
  assert.strictEqual(r[2].state, 'Buying');
  assert.match(r[2].detail, /54% under distribution/);
  assert.strictEqual(r[3].value, 'World 98.7 · 47% expanding');
  assert.strictEqual(r[3].state, 'Below trend, most countries not expanding');
});

test('the global cycle reading never shows the engine\'s inherited portfolio advice', () => {
  const r = W.readingFrom('cycle', cycle);
  assert.ok(!JSON.stringify(r).includes('WAIT'));
});

test('a missing or unreadable document gives no reading, and nothing is made up', () => {
  assert.deepStrictEqual(W.readings({ canary: null, regime: { regime: { label: 'NOT READ' } }, smart: { market: {} }, cycle: {} }), []);
  assert.strictEqual(W.readingFrom('canary', { master: {} }), null);
});

test('smart money within three points either way reads as mixed', () => {
  const r = W.readingFrom('smart', { market: { footprints: { buying_share_pct: 25, selling_share_pct: 27 } } });
  assert.strictEqual(r.state, 'Mixed');
  assert.strictEqual(r.tone, 'warn');
});

test('a change is a band or label that moved; a first look is not a change', () => {
  const list = W.readings({ canary, regime });
  assert.deepStrictEqual(W.changes({}, list), []);
  const moved = W.changes({ canary: 'CALM', regime: 'BROAD RISK-OFF' }, list);
  assert.deepStrictEqual(moved.map(m => [m.id, m.from, m.to]), [['canary', 'CALM', 'WATCH']]);
  assert.deepStrictEqual(W.statesOf(list, { smart: 'Mixed' }), { smart: 'Mixed', canary: 'WATCH', regime: 'BROAD RISK-OFF' });
});

test('market strip items keep the tape\'s order; only market symbols are chartable', () => {
  const items = W.tapeItems({ items: [
    { value: 7065.91, chg_pct: 0.27446, provider_symbol: '^GSPC', source: 'FMP', definition: 'S&P 500' },
    { value: 2.9, chg_pct: null, provider_symbol: 'CPIAUCSL', source: 'FRED', label: 'US CPI SA YoY', display: '2.9%' },
    { value: null, provider_symbol: '^VIX', definition: 'VIX' },
  ] });
  assert.strictEqual(items.length, 2);
  assert.deepStrictEqual([items[0].label, items[0].chart, items[0].chg], ['S&P 500', '^GSPC', 0.27446]);
  assert.deepStrictEqual([items[1].label, items[1].chart, items[1].display], ['US CPI SA YoY', '', '2.9%']);
});

const cal = { events: [
  { date: '2026-12-12', time: '13:30', type: 'ECON', title: 'Retail Sales MoM', impact: 'HIGH', country: 'US', subtitle: 'US · consensus 0.4%' },
  { date: '2026-12-12', time: '10:00', type: 'ECON', title: 'GDP Growth Rate', impact: 'HIGH', country: 'Euro Area' },
  { date: '2026-12-12', time: '15:00', type: 'ECON', title: 'Wholesale Inventories', impact: 'LOW', country: 'US' },
  { date: '2026-12-16', time: '19:00', type: 'FOMC', title: 'FOMC decision', impact: 'HIGH' },
  { date: '2026-12-13', time: null, type: 'ECON', title: 'Budget Statement', impact: 'HIGH', country: 'US' },
  { date: '2026-12-30', time: '13:30', type: 'ECON', title: 'Too far', impact: 'HIGH', country: 'US' },
  { date: '2026-12-12', time: '12:30', type: 'EARNINGS', title: 'XYZ reports', impact: 'HIGH', ticker: 'XYZ' },
] };
const NOW = Date.parse('2026-12-12T13:00:00Z');

test('calendar times are UTC, and 00:00 means the day has no time', () => {
  assert.strictEqual(W.eventTime(cal.events[0]), Date.parse('2026-12-12T13:30:00Z'));
  assert.strictEqual(W.eventTime(cal.events[4]), null);
  assert.strictEqual(W.eventTime({ date: '2026-12-14', time: '00:00', title: 'G20 Meeting' }), null);
});

test('tape items chart through names chart.html knows; the broad dollar and CPI do not chart', () => {
  const items = W.tapeItems({ items: [
    { label: 'BTC', value: 46742.69, provider_symbol: 'BTCUSD', source: 'FMP' },
    { label: 'GOLD', value: 3751, provider_symbol: 'GCUSD', source: 'FMP' },
    { label: 'US10Y', value: 4.93, source: 'FRED', display: '4.93%' },
    { label: 'VIX', value: 26.23, source: 'FRED' },
    { label: 'USD BROAD', value: 124.59, source: 'FRED' },
    { label: 'US CPI SA YoY', value: 3.73 },
  ] });
  assert.deepStrictEqual(items.map(i => i.chart), ['BTCUSD', 'GOLD', 'US10Y', 'VIX', '', '']);
});

test('coming up: high-impact US releases and the Fed within a week, soonest first', () => {
  const up = W.upcoming(cal, NOW);
  assert.deepStrictEqual(up.map(e => e.title), ['Retail Sales MoM', 'Budget Statement', 'FOMC decision']);
  assert.strictEqual(up[2].country, 'US');
  const all = W.upcoming(cal, Date.parse('2026-12-12T09:00:00Z'), { scope: 'all' });
  assert.deepStrictEqual(all.map(e => e.title), ['GDP Growth Rate', 'Retail Sales MoM', 'Budget Statement', 'FOMC decision']);
});

test('a reminder fires 15 minutes ahead, once', () => {
  const up = W.upcoming(cal, NOW);
  assert.deepStrictEqual(W.due(up, NOW, []), []);                       // 30 minutes out
  const at = Date.parse('2026-12-12T13:16:00Z');
  const fire = W.due(up, at, []);
  assert.deepStrictEqual(fire.map(e => e.title), ['Retail Sales MoM']);
  assert.deepStrictEqual(W.due(up, at, fire.map(e => e.id)), []);
  assert.deepStrictEqual(W.due(up, Date.parse('2026-12-12T13:40:00Z'), []), []);   // long past: no late toast
});

function tmpStore() { return new Store(fs.mkdtempSync(path.join(os.tmpdir(), 'jh-watch-'))); }

test('the watcher toasts a moved band, logs it, and respects a reading turned off', async () => {
  const store = tmpStore();
  const docs = { 'data/canary-warroom.json': canary, 'data/regime-map.json': regime, 'data/smart-money-footprints.json': smart, 'data/global-business-cycle.json': cycle };
  const shown = [];
  const w = new W.Watcher({ fetchDoc: async (p) => docs[p] || null, store, notify: (n) => shown.push(n), now: () => NOW });
  await w.refreshWatch();
  assert.strictEqual(shown.length, 0);
  assert.strictEqual(w.state().readings.length, 4);
  docs['data/canary-warroom.json'] = { master: { band: 'WARNING', early_warning_0_100: 61 } };
  docs['data/regime-map.json'] = { regime: { label: 'RISK-ON' } };
  w.setNotify('regime', false);
  await w.refreshWatch();
  assert.deepStrictEqual(shown.map(n => n.title), ['Early warning: WARNING']);
  assert.strictEqual(shown[0].href, '/canaries.html');
  assert.deepStrictEqual(w.state().log.map(c => c.id), ['canary', 'regime']);
  assert.strictEqual(store.get('watchState').canary, 'WARNING');
});

test('the watcher reminds once before a release and stays quiet when reminders are off', async () => {
  const store = tmpStore();
  let now = Date.parse('2026-12-12T13:17:00Z');
  const shown = [];
  const w = new W.Watcher({ fetchDoc: async (p) => (p === W.CALENDAR_DOC ? cal : null), store, notify: (n) => shown.push(n), now: () => now });
  await w.refreshCalendar();
  w.checkReminders(); w.checkReminders();
  assert.deepStrictEqual(shown.map(n => n.title), ['Retail Sales MoM in 13 min']);
  assert.strictEqual(shown[0].href, '/catalyst-calendar.html');
  w.setRemindScope('off');
  now = Date.parse('2026-12-16T18:50:00Z');
  w.checkReminders();
  assert.strictEqual(shown.length, 1);
});

test('the market strip refreshes from the tape document', async () => {
  const store = tmpStore();
  let got = null;
  const w = new W.Watcher({ fetchDoc: async () => ({ generated_at: 'x', items: [{ value: 1, chg_pct: -1, provider_symbol: '^VIX', definition: 'VIX' }] }), store, onTape: (t) => { got = t; } });
  assert.ok(await w.refreshTape());
  assert.strictEqual(got.items[0].chart, '^VIX');
});

// ---------- saved workspaces ----------
const tabsState = { active: 't3', tabs: [
  { id: 'chart', pinned: true, url: 'https://justhodl.ai/chart.html#s=SPY' },
  { id: 't2', url: 'https://justhodl.ai/canaries.html' },
  { id: 't3', url: 'https://justhodl.ai/chart.html#s=NVDA' },
  { id: 't4', url: 'https://example.com/x' },
  { id: 't5', url: 'https://justhodl.ai/broken.html', failed: true },
] };

test('a workspace keeps the main chart, the app tabs and which one was in view', () => {
  const ws = WS.fromTabs('  Morning   macro ', tabsState, classify, Date.parse('2026-12-11T23:00:00Z'));
  assert.deepStrictEqual(ws, { name: 'Morning macro', chart: 'https://justhodl.ai/chart.html#s=SPY', urls: ['https://justhodl.ai/canaries.html', 'https://justhodl.ai/chart.html#s=NVDA'], active: 1, saved: '2026-12-11T23:00:00.000Z' });
  assert.strictEqual(WS.fromTabs('   ', tabsState, classify), null);
});

test('saving under the same name replaces it; delete and find ignore case', () => {
  let list = WS.save([], WS.fromTabs('A', tabsState, classify));
  list = WS.save(list, WS.fromTabs('B', tabsState, classify));
  list = WS.save(list, { ...WS.fromTabs('a', tabsState, classify), urls: [] });
  assert.deepStrictEqual(list.map(w => [w.name, w.urls.length]), [['a', 0], ['B', 2]]);
  assert.strictEqual(WS.find(list, 'b').name, 'B');
  assert.deepStrictEqual(WS.remove(list, 'A').map(w => w.name), ['B']);
  assert.strictEqual(WS.nextName([{ name: 'Workspace 1', urls: [] }]), 'Workspace 2');
});

test('saved workspaces drop anything that is not an app address', () => {
  const v = WS.valid([{ name: 'x', chart: 'https://evil.example/chart.html', urls: ['https://justhodl.ai/a.html', 'javascript:alert(1)', 5] }, { name: '', urls: [] }, null], classify);
  assert.deepStrictEqual(v, [{ name: 'x', chart: '', urls: ['https://justhodl.ai/a.html'] }]);
});

test('the brain rules reading counts only ideas that held up and are switched on', () => {
  const doc = { generated: '2026-12-12T17:30:00+00:00', rules: [
    { key: 'credit_first', idea: 'Credit cracks first', verdict: 'held', on_now: true, dir: -1 },
    { key: 'dollar_oil_em', idea: 'Dollar and oil', verdict: 'held_thin', on_now: true, dir: -1 },
    { key: 'sofr_spike', idea: 'SOFR spike', verdict: 'too_few', on_now: true, dir: -1 },
    { key: 'oil_spike_stocks', idea: 'Oil spike', verdict: 'held', on_now: false, dir: -1 }] };
  const r = W.readingFrom('brain', doc);
  assert.strictEqual(r.value, '2 switched on, 2 warning');
  assert.strictEqual(r.state, 'credit_first,dollar_oil_em');
  assert.strictEqual(r.tone, 'bad');
  assert.strictEqual(r.href, '/brain-check.html');
  const both = W.readingFrom('brain', { ...doc, rules2: [
    { key: 'g1_046', idea: 'Money base speeding up', verdict: 'held', on_now: true, dir: 1 },
    { key: 'g3_110', idea: 'Inflation over 3% and rising', verdict: 'chance', on_now: true, dir: -1 }] });
  assert.strictEqual(both.value, '3 switched on, 2 warning');
  assert.strictEqual(both.state, 'credit_first,dollar_oil_em,g1_046');
  const none = W.readingFrom('brain', { rules: [{ key: 'x', verdict: 'failed', on_now: true, dir: -1 }] });
  assert.strictEqual(none.value, 'None switched on');
  assert.strictEqual(W.readingFrom('brain', {}), null);
});

// Shape as justhodl-trend-turns 1.0.0 writes it (dry-run document of Dec 12, values trimmed).
const turnsDoc = (extra) => ({ generated: '2026-12-12T17:15:00+00:00', head: { month: '2026-10', econ: 64.8, markets: 21.6 },
  recent_turns: [
    { key: 'epu', name: 'Economic policy uncertainty, US', m: '2026-12', dir: 'up', tone: 'bad', held: false },
    { key: 'payems', name: 'Payrolls', m: '2026-10', dir: 'up', tone: 'good', held: true },
    { key: 'hy', name: 'High-yield spread', m: '2026-09', dir: 'up', tone: 'bad', held: true },
    ...(extra || [])] });

test('the trend turns reading bands the economy and lists turns that held', () => {
  const r = W.readingFrom('turns', turnsDoc());
  assert.strictEqual(r.value, 'Economy 65% improving · markets 22%');
  assert.strictEqual(r.state, 'Middling');
  assert.strictEqual(r.tone, 'warn');
  assert.strictEqual(r.href, '/trend-turns.html');
  assert.match(r.detail, /Payrolls up \(good news\) · High-yield spread up \(bad news\)/);
  assert.doesNotMatch(r.detail, /policy uncertainty/);
  assert.strictEqual(W.readingFrom('turns', { head: { econ: 70 } }).state, 'Strong');
  assert.strictEqual(W.readingFrom('turns', { head: { econ: 30 } }).tone, 'bad');
  assert.strictEqual(W.readingFrom('turns', { head: {} }), null);
});

test('new turns toast once, after a silent first look, and respect the switch', async () => {
  const store = tmpStore();
  let doc = turnsDoc();
  const shown = [];
  const w = new W.Watcher({ fetchDoc: async (p) => (p === 'data/trend-turns.json' ? doc : null), store, notify: (n) => shown.push(n), now: () => NOW });
  await w.refreshWatch();
  assert.strictEqual(shown.length, 0);
  doc = turnsDoc([{ key: 'indpro', name: 'Industrial production', m: '2026-11', dir: 'down', tone: 'bad', held: true }]);
  await w.refreshWatch();
  assert.deepStrictEqual(shown.map(n => n.title), ['Trend turn: Industrial production down (bad news)']);
  assert.strictEqual(shown[0].href, '/trend-turns.html');
  assert.strictEqual(w.state().log[0].title, 'Industrial production');
  await w.refreshWatch();
  assert.strictEqual(shown.length, 1);
  doc = turnsDoc([{ key: 'a', name: 'A', m: '2026-11', dir: 'up', tone: 'good', held: true }, { key: 'b', name: 'B', m: '2026-11', dir: 'down', tone: 'bad', held: true }]);
  await w.refreshWatch();
  assert.strictEqual(shown[1].title, '2 measures turned: 1 good, 1 bad');
  w.setNotify('turns', false);
  doc = turnsDoc([{ key: 'c', name: 'C', m: '2026-11', dir: 'up', tone: 'good', held: true }]);
  await w.refreshWatch();
  assert.strictEqual(shown.length, 2);
});

test('the data surprises reading bands the US surprise index', () => {
  const doc = { generated: '2026-12-12T21:20:00+00:00', head: { us_growth: 31.4, us_growth_4w: 12, world_growth: -4.2, us_inflation: -25 } };
  const r = W.readingFrom('surprise', doc);
  assert.strictEqual(r.value, 'US +31 beating · world -4');
  assert.strictEqual(r.state, 'Beating');
  assert.strictEqual(r.tone, 'good');
  assert.strictEqual(r.href, '/economic-surprise.html');
  assert.match(r.detail, /4 weeks ago \+12/);
  assert.match(r.detail, /cooler than expected/);
  assert.strictEqual(W.readingFrom('surprise', { head: { us_growth: -5 } }).state, 'In line');
  assert.strictEqual(W.readingFrom('surprise', { head: {} }), null);
});

test('the world markets reading shows global breadth by group, all markets last', () => {
  const g = (id, short, net, label, counts) => ({ id, short, name: short, now: { n: Object.values(counts).reduce((a, b) => a + b, 0), net, label, counts } });
  const doc = { generated: '2026-12-12T22:55:00+00:00', groups: [
    g('developed', 'Developed', -10, 'Mixed', { DUMPING: 3, FALLING: 2, MIXED: 1, RISING: 4, BOOMING: 0 }),
    g('emerging', 'Emerging', -60, 'Broad dump', { DUMPING: 5, FALLING: 3, MIXED: 0, RISING: 1, BOOMING: 1 }),
    { id: 'frontier', short: 'Frontier', name: 'Frontier markets', now: null },
    g('HK', 'Hong Kong', -100, 'Broad dump', { DUMPING: 2 }),
    g('KR', 'South Korea', 50, 'Broad boom', { BOOMING: 1, RISING: 1 }),
    g('JP', 'Japan', -20, 'Leaning down', { FALLING: 1, MIXED: 1, DUMPING: 0 }),
    { id: 'world', short: 'World', name: 'Every market combined', now: { n: 20, net: -35, label: 'Leaning down', counts: { DUMPING: 8, FALLING: 5, MIXED: 1, RISING: 5, BOOMING: 1 } } },
  ] };
  const r = W.readingFrom('world', doc);
  assert.strictEqual(r.value, 'Leaning down -35 · 1 booming, 8 dumping');
  assert.strictEqual(r.state, 'Leaning down');
  assert.strictEqual(r.tone, 'warn');
  assert.strictEqual(r.href, '/world-indices.html');
  assert.deepStrictEqual(r.bars.map(b => b.id), ['developed', 'emerging', 'frontier', 'HK', 'KR', 'JP', 'world']);
  assert.strictEqual(r.bars[6].name, 'All markets');
  assert.strictEqual(r.bars[2].n, 0);
  assert.strictEqual(r.bars[1].tone, 'bad');
  assert.strictEqual(r.bars[4].tone, 'good');
  assert.strictEqual(r.bars[3].counts.DUMPING, 2);
  assert.match(r.detail, /Emerging broad dump \(-60\)/);
  assert.strictEqual(W.readingFrom('world', { groups: [] }), null);
  assert.ok(W.WATCH_DOCS.world === 'data/world-indices.json');
});

test('the return outlook reading gives the S&P 500 over 1 month, 6 months and 1 year against the usual result', () => {
  const h = (e, u, up, v) => ({ expected: e, usual: u, prob_up: up, usual_up: 62, range_low: -12, range_high: 18, verdict: v, record: 'useful' });
  const doc = { generated: '2026-12-13T21:40:00+00:00', head: { as_of: '2026-12' },
    horizons: { '1m': h(0.6, 0.7, 58, 'About usual'), '6m': h(1.5, 4.0, 55, 'Worse than usual'), '12m': h(2.1, 8.0, 57, 'Worse than usual') } };
  const r = W.readingFrom('outlook', doc);
  assert.strictEqual(r.value, '1m +0.6% · 6m +1.5% · 1y +2.1%');
  assert.strictEqual(r.state, 'Worse than usual');
  assert.strictEqual(r.tone, 'bad');
  assert.strictEqual(r.href, '/return-outlook.html');
  assert.deepStrictEqual(r.cols.map(c => c.key), ['1m', '6m', '12m']);
  assert.strictEqual(r.cols[0].tone, '');
  assert.strictEqual(r.cols[2].up, 57);
  assert.match(r.detail, /1 year: \+2\.1% \(usual \+8\.0%\), 57% chance of a gain, worse than usual\./);
  assert.strictEqual(W.readingFrom('outlook', { horizons: { '1m': h(1, 1, 50, 'About usual') } }), null);
  assert.ok(W.WATCH_DOCS.outlook === 'data/return-outlook.json');
});

test('the crisis score reading lists the six areas, most stressed first, and flashes red from WATCH up', () => {
  const doc = { generated_at: '2026-12-13T17:23:56Z', score: 84.04, band: 'ELEVATED', alarm_at: 85,
    bands: [{ from: 0, band: 'CALM' }, { from: 60, band: 'WATCH' }, { from: 75, band: 'ELEVATED' }, { from: 85, band: 'STRESSED' }, { from: 95, band: 'CRISIS' }],
    parts: [{ channel: 'credit', label: 'Crisis composite', pct: 42.5, counts_today: false }, { channel: 'volatility', label: 'Global stress', pct: 91.9, counts_today: true },
      { channel: 'early warning', label: 'Canary war room', pct: 69.0, counts_today: true }, { channel: 'funding and dollar', label: 'Eurodollar stress', pct: 91.2, counts_today: true }] };
  const r = W.readingFrom('crisis', doc);
  assert.strictEqual(r.href, '/crisis-score.html');
  assert.strictEqual(r.value, 'ELEVATED 84/100 · 3 of 4 areas under stress');
  assert.strictEqual(r.state, 'ELEVATED');
  assert.strictEqual(r.tone, 'bad');
  assert.strictEqual(r.flash, 2);
  assert.deepStrictEqual(r.areas.map(a => [a.name, a.band, a.flash]), [['Volatility', 'STRESSED', 3], ['Funding and dollar', 'STRESSED', 3], ['Early warning', 'WATCH', 1], ['Credit', 'CALM', 0]]);
  assert.match(r.detail, /At WATCH or above: Volatility 92 \(STRESSED\)/);
  const calm = W.readingFrom('crisis', { ...doc, score: 40, parts: [{ channel: 'credit', pct: 10 }] });
  assert.strictEqual(calm.flash, 0);
  assert.strictEqual(calm.tone, 'good');
  assert.strictEqual(W.readingFrom('crisis', { parts: [] }), null);
  assert.ok(W.WATCH_DOCS.crisis === 'data/crisis-score.json');
});

test('the early warning row flashes red from WATCH up', () => {
  assert.strictEqual(W.readingFrom('canary', canary).flash, 1);
  assert.strictEqual(W.readingFrom('canary', { master: { band: 'WARNING', early_warning_0_100: 61 } }).flash, 3);
  assert.strictEqual(W.readingFrom('canary', { master: { band: 'CALM', early_warning_0_100: 5 } }).flash, 0);
  assert.strictEqual(W.crisisBand(60), 'WATCH');
  assert.strictEqual(W.crisisBand(59.9), 'CALM');
});
