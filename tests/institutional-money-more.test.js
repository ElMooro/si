'use strict';
// institutional-money.html, the three desks added beside the first three (jh-institutional-money-more.js): registered
// funds from N-PORT, FINRA's dark-pool weeks, and 13D / 13G stakes beside insiders' Form 4s.
// Khalid 2026-11-30: "Per-stock mutual-fund ownership from SEC N-PORT. FINRA's dark-pool file. A feed of 13D/13G stakes
// and insider Form 4s." The documents here are made up in the engines' own shapes.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const ROOT = path.join(__dirname, '..');
const M = require(path.join(ROOT, 'jh-institutional-money.js'));
const X = require(path.join(ROOT, 'jh-institutional-money-more.js'));
const SRC = fs.readFileSync(path.join(ROOT, 'jh-institutional-money-more.js'), 'utf8');
const MAIN = fs.readFileSync(path.join(ROOT, 'jh-institutional-money.js'), 'utf8');
const PAGE = fs.readFileSync(path.join(ROOT, 'institutional-money.html'), 'utf8');
const text = (html) => html.replace(/<title>[\s\S]*?<\/title>/g, ' ').replace(/<[^>]+>/g, ' ').replace(/&amp;/g, '&').replace(/&#39;/g, "'").replace(/\s+/g, ' ').trim();
const ids = (html) => [...html.matchAll(/data-im-grid="([^"]+)"/g)].map((m) => m[1]);

const fs_ = (t, n, net, o = {}) => Object.assign({ t, n, sec: 'Technology', funds: 900, funds_b: 880, val: 5e10, val_b: 4.6e10, out: 24.4, new: 30, closed: 10, buy: Math.max(net, 0) + 2e9, sell: Math.max(-net, 0) + 2e9, net }, o);
const ff = (name, flow, o = {}) => Object.assign({ name, family: 'Alpha Trust', etf: false, kind: 'Stock', net: 2e10, as_of: '2026-06-30', sales: Math.max(flow, 0) + 1e9, reinvest: 2e8, redeem: Math.max(-flow, 0) + 1e9, flow,
  flow_pct: 100 * flow / 2e10, both: true, stocks: 1.9e10, bonds: 0, funds: 0, cash: 1e9, other: 0, wrapper: 'Mutual and other funds', index: 'Active funds' }, o);
const fg = (name, flow, o = {}) => Object.assign({ name, funds: 100, net: 1e12, sales: 3e11, reinvest: 2e10, redeem: 3e11 - flow, flow, flow_pct: 100 * flow / 1e12 }, o);
const H = { schema: 'fund-owners.v1', generated_at: '2026-11-30T23:53:10+00:00', period: { newest: '2026q3_nport.zip', before: '2026q2_nport.zip', report_months: { '2026-05': 2680, '2026-06': 7025, '2026-07': 4194 }, newest_report: '2026-07-31' },
  totals: { funds: 13900, funds_in_both: 13375, net_assets: 45.3e12, sales: 3.68e12, reinvest: 1.85e11, redeem: 3.37e12, flow: 3.04e11, stocks: 8060, stocks_value: 25.2e12, bought: 9e11, sold: 8e11 },
  by_kind: [fg('Stock', 2.7e10, { funds: 6510 }), fg('Bond', 2.29e11, { funds: 3409 }), fg('Mixed', 3.7e10)], by_wrapper: [fg('Mutual and other funds', -5e10), fg('ETF', 4e11), fg('Fund with an ETF share class', 3e10)],
  by_management: [fg('Index funds', 4.2e11), fg('Active funds', -1.1e11)],
  months: [{ month: '2026-01', funds: 9480, sales: 8.3e11, reinvest: 1.7e10, redeem: 7.5e11, flow: 8.4e10, by_kind: { Stock: 2e10, Bond: 6e10 }, full: false },
    { month: '2026-02', funds: 13601, sales: 9.98e11, reinvest: 2.6e10, redeem: 8.34e11, flow: 1.64e11, by_kind: { Stock: 5e10, Bond: 1e11, Mixed: 4e9 }, full: true },
    { month: '2026-03', funds: 13609, sales: 1.27e12, reinvest: 5.8e10, redeem: 1.2e12, flow: 7.6e10, by_kind: { Stock: -1e10, Bond: 6e10 }, full: true }],
  holdings: [{ name: 'US stocks', val: 24.3e12, same: 24.28e12, before: 21.5e12, chg: 2.74e12, chg_pct: 12.7 }, { name: 'Treasuries', val: 2.33e12, same: 2.33e12, before: 2.28e12, chg: 4.8e10, chg_pct: 2.1 },
    { name: 'Municipal bonds', val: 1.21e12, same: 1.2e12, before: 1.17e12, chg: 3.4e10, chg_pct: 2.88 }, { name: 'Commodities and real estate', val: 1.8e10, same: 1.8e10, before: 1.9e10, chg: -1.1e9, chg_pct: -5.86 }],
  registrants: { count: 2100, in: [fg('iShares Trust', 1.29e11)], out: [fg('Fidelity Investment Trust', -1.45e10)] },
  funds_in: Array.from({ length: 11 }, (_, i) => ff('Inflow fund ' + i, (11 - i) * 1e9)), funds_out: [ff('Leaving Fund', -6e9)], funds_in_pct: [ff('New ETF', 2e10, { wrapper: 'ETF', etf: true, flow_pct: 335.5 })], funds_out_pct: [ff('Leaving Fund', -6e9, { flow_pct: -72.2 })],
  boards: { bought: [fs_('AAA', 'Alpha Inc.', 1.58e10), fs_('CCC', 'Gamma Corp', 9e9)], sold: [fs_('BBB', 'Beta Corp', -1.51e10)], held: [fs_('AAA', 'Alpha Inc.', 1.58e10, { val: 1.37e12 })], most_funds: [fs_('BBB', 'Beta Corp', -1.51e10, { funds: 2533 })],
    new: [fs_('AAA', 'Alpha Inc.', 1.58e10, { new: 365 })], closed: [fs_('BBB', 'Beta Corp', -1.51e10, { closed: 113 })], share: [fs_('DDD', 'Delta Resorts', 1e8, { out: 78.57 })],
    listed: [fs_('SPN', 'Spun Off Co', 0, { funds: 772, funds_b: 0, val: 1.77e10, val_b: 0 })], gone: [fs_('GON', 'Acquired Co', 0, { funds: 0, funds_b: 410, val: 0, val_b: 9e9 })] },
  quality: { splits_read: 9, joined_by_name: ['XOM', 'HON'], funds_in_the_census: 13120 }, notes: ['Funds report for different month-ends.', 'Money in and out of a fund is shares sold less shares redeemed.'] };
const HT = { schema: 'fund-owners.v1', ticker: 'AAA', name: 'Alpha Inc.', period: H.period, summary: Object.assign(fs_('AAA', 'Alpha Inc.', 1.58e10), { sh: 4e9, split: 4, life: null, add: 800, cut: 700 }),
  columns: ['fund', 'family', 'shares', 'value', 'pct_of_fund', 'chg_shares', 'chg_usd', 'what', 'as_of', 'etf', 'kind'],
  holders: [['Total Market Index Fund', 'Vanguard Index Funds', 6e8, 1.46e11, 6.3554, -2e6, -4.8e8, 'cut', '2026-06-30', false, 'Stock'], ['Core 500 ETF', 'iShares Trust', 2.7e8, 6.67e10, 7.5059, 1.7e7, 4.18e9, 'added', '2026-06-30', true, 'Stock']],
  buyers: [['Core 500 ETF', 'iShares Trust', 2.7e8, 6.67e10, 7.5059, 1.7e7, 4.18e9, 'added', '2026-06-30', true, 'Stock']], sellers: [['Growth Fund', 'Capital Trust', 1e8, 2.4e10, 3.1, -7e6, -1.68e9, 'cut', '2026-05-31', false, 'Stock']] };
const ds = (t, n, ats, o = {}) => Object.assign({ t, n, tier: 'T1', wk: '2026-11-09', ats, ats_sh: 3.2e8, ats_tr: 3.4e6, otc: ats * 2.5, otc_sh: 9e8, off: ats * 3.5, ats_of_off: 28.6, vol: ats * 7, ats_pct: 13.77, off_pct: 49.38, ats_4w: ats / 2,
  ats_chg: 100.0, ats_pct_4w: 13.68, ats_pct_chg: 0.09, trade: 94, weeks: 53 }, o);
const D = { engine: 'justhodl-dark-pool-weekly', schema: 'dark-pool-weekly.v1', generated_at: '2026-12-01T03:18:40+00:00', as_of: { T1: '2026-11-09', T2: '2026-10-26', OTCE: null }, finra_updated: '2026-11-30',
  note: 'The file carries shares, trades and dollars and no side: dollars here are dollars traded, not bought or sold.', tiers: { T1: { week: '2026-11-09', stocks: 2717, ats: 8.05e11, otc: 1.21e12 }, T2: { week: '2026-10-26', stocks: 10283, ats: 1.56e11, otc: 2.17e11 } },
  totals: [['2026-10-12', 9.89e11, 1.36e12, 3e10, 5e10, 4.94e12, 20.02, 47.51], ['2026-10-19', 9.4e11, 1.29e12, 3e10, 5e10, 4.68e12, 20.07, 47.69], ['2026-10-26', 1.04e12, 1.37e12, 3e10, 5e10, 5.18e12, 20.09, 46.47]], stocks: 13603, current: 13000,
  boards: { largest: [ds('AAA', 'Alpha Inc.', 5.4e10), ds('BBB', 'Beta Corp', 2.4e10)], share: [ds('CCC', 'Gamma Corp', 4e7, { ats_pct: 48.61 })], off_share: [ds('BBB', 'Beta Corp', 2.4e10, { off_pct: 71.2 })], rise: [ds('AAA', 'Alpha Inc.', 5.4e10, { ats_chg: 220.8 })],
    fall: [ds('BBB', 'Beta Corp', 2.4e10, { ats_chg: -34.6 })], share_rise: [ds('CCC', 'Gamma Corp', 4e7, { ats_pct_chg: 15.24 })], share_fall: [ds('BBB', 'Beta Corp', 2.4e10, { ats_pct_chg: -4.05 })], blocks: [ds('SPX', 'Index Trust', 3.2e10, { trade: 392 })] },
  venues: { week: '2026-10-26', rows: [{ name: 'UBSA UBS ATS', usd: 1.39e11, sh: 3e9, trades: 2e7, share: 13.32, trade: 150, chg: 8.3 }, { name: 'SGMT SIGMA X2', usd: 9.97e10, sh: 2e9, trades: 1.5e7, share: 9.57, trade: 133, chg: -2.5 }] },
  firms: { week: '2026-10-26', rows: [{ name: 'CITADEL SECURITIES LLC', usd: 3.15e11, sh: 9e9, trades: 9e7, share: 23.04, trade: 100, chg: 1.1 }] } };
const DT = Object.assign(ds('AAA', 'Alpha Inc.', 5.4e10), { schema: 'dark-pool-weekly-stock.v1', series: [['2026-11-02', 1e8, 1.7e10, 1e6, 4e8, 6e10, 9e6, 1.2e11, 14.17, 64.17], ['2026-11-09', 3.2e8, 5.4e10, 3.4e6, 9e8, 1.35e11, 2e7, 3.9e11, 13.77, 49.38]],
  venue_weeks: 4, venues: [['UBSA UBS ATS', 1.6e10, 9e7, 15.11], ['SGMT SIGMA X2', 9.4e9, 5e7, 8.8]] });
const sk = (acc, what, t, o = {}) => Object.assign({ filed: '2026-11-18', form: what.includes('activist') ? '13D' : '13G', what, t, company: t ? t + ' Corp' : 'Private Co', cik: 1001, filer: 'Raider Capital LP', filer_type: 'investment adviser', pct: 7.4,
  pct_prev: null, chg_pt: null, shares: 8.76e6, chg_shares: null, usd: 1.2e8, chg_usd: null, event: '2026-11-11', amendment: null, group: false, purpose: null, accession: acc, sector: 'Technology' }, o);
const it = (insider, t, side, usd) => ({ filed: '2026-11-20', side, t, company: t + ' Corp', insider, role: 'CEO', shares: 1e4, price: usd / 1e4, usd, txn_date: '2026-11-18', sector: 'Technology', accession: 'F-' + insider });
const os = (t, o = {}) => Object.assign({ t, company: t + ' Corp', sector: 'Technology', stake_filings: 2, activist: 1, new_stakes: 1, raised: 1, cut: 0, holders: 2, held_pct: 18.5, buyers: 3, sellers: 0, bought: 3.21e5, sold: 0, net: 3.21e5, newest: '2026-11-20' }, o);
const O = { schema: 'ownership-feed.v1', generated_at: '2026-11-30T21:38:02+00:00', as_of: { stakes: '2026-11-27', insiders: '2026-11-27' }, window: { since: '2026-10-16', days: 45, stake_history_days: 200 },
  counts: { stake_filings: 6335, by_form: { '13D': 189, '13D/A': 645, '13G': 1861, '13G/A': 3640 }, by_what: { 'new activist stake': 189, 'new passive stake': 1700, raised: 410, cut: 520, unchanged: 300, 'below 5%': 610, amended: 2606 }, named: 4100,
    insider_buys: 725, insider_sells: 3020, insider_bought: 4.1e8, insider_sold: 9.6e9 },
  days: [{ day: '2026-11-19', d13: 4, d13a: 20, g13: 24, g13a: 8, buys: 30, sells: 140, bought: 2e7, sold: 4e8 }, { day: '2026-11-20', d13: 18, d13a: 44, g13: 22, g13a: 16, buys: 41, sells: 120, bought: 9e7, sold: 3e7 }],
  boards: { new_activist: [sk('A-1', 'new activist stake', 'TRIP', { purpose: 'The Reporting Persons believe the Shares were undervalued.' })], new_passive: [sk('B-1', 'new passive stake', 'AAA')],
    raised: [sk('A-2', 'raised', 'AAA', { form: '13D/A', pct: 8.9, pct_prev: 6.2, chg_pt: 2.7, chg_usd: 5.4e6 })], cut: [sk('A-3', 'cut', 'BBB', { form: '13D/A', pct: 7.5, pct_prev: 8.9, chg_pt: -1.4, chg_usd: -2.8e6 })],
    below_5: [sk('B-2', 'below 5%', null, { form: '13G/A', pct: 4.1, usd: null })], largest_stakes: [sk('B-1', 'new passive stake', 'AAA', { usd: 9e9 })],
    insider_buys: [it('Ann Lee', 'AAA', 'buy', 2e5)], insider_sells: [it('Di Evans', 'BBB', 'sell', 4e7)], clusters: [os('AAA')], both: [os('AAA')],
    sectors: [{ name: 'Technology', bought: 3e8, sold: 6e9, buys: 300, sells: 1500, net: -5.7e9 }, { name: 'Not stated', bought: 1, sold: 2, buys: 1, sells: 1, net: -1 }] },
  stocks: 2900, notes: ['A 13D is filed by a holder of over five percent who may seek to influence the company; a 13G by a passive one.'] };
const OT = { schema: 'ownership-feed.v1', ticker: 'AAA', summary: os('AAA'), holder_columns: ['filer', 'form', 'pct', 'shares', 'usd', 'filed', 'what', 'filer_type'],
  holders: [['Index Giant Inc', '13G', 11.0, 1.1e6, 2.2e7, '2026-11-12', 'new passive stake', 'investment adviser'], ['Raider Capital LP', '13D/A', 7.5, 7.5e5, 1.5e7, '2026-11-10', 'cut', 'investment adviser']],
  stake_columns: ['filed', 'form', 'what', 't', 'company', 'filer', 'filer_type', 'pct', 'pct_prev', 'chg_pt', 'shares', 'chg_shares', 'usd', 'chg_usd', 'event', 'amendment', 'group', 'purpose', 'accession'],
  stakes: [['2026-11-12', '13G', 'new passive stake', 'AAA', 'AAA Corp', 'Index Giant Inc', 'investment adviser', 11.0, null, null, 1.1e6, null, 2.2e7, null, '2026-11-10', null, false, null, 'B-1']],
  insider_columns: ['filed', 'side', 't', 'company', 'insider', 'role', 'shares', 'price', 'usd', 'txn_date', 'sector', 'accession'], insiders: [['2026-11-20', 'buy', 'AAA', 'AAA Corp', 'Ann Lee', 'CEO', 1e4, 20, 2e5, '2026-11-18', 'Technology', 'F-1']] };

test('registered funds: the reports\' months, dollars in and out month by month and by kind of fund, asset classes, every board', () => {
  const html = X.fundsHtml(H), t = text(html);
  assert.ok(t.includes('Reports for May 2026 to Jul 2026 · 13,900 registered funds, 13,375 in both quarters'));
  for (const s of ['Sold to investors $3.68T', 'Redeemed $3.37T', 'New money +$304B sold less redeemed', 'Reinvested $185B distributions; not new money', 'Stocks: bought · sold $900B · $800B']) assert.ok(t.includes(s), s);
  assert.ok(t.includes('Feb 2026') && t.includes('Mar 2026') && !/im-h-nm[\s\S]{0,4000}Jan 2026/.test(html.split('data-im-grid')[0]), 'the picture draws the months nine funds in ten have reported; the list holds every month');
  assert.deepEqual(ids(html), ['n-months', 'n-kind', 'n-wrap', 'n-mgmt', 'n-hold', 'n-b', 'n-s', 'n-new', 'n-cl', 'n-mf', 'n-sh', 'n-held', 'n-fi', 'n-fo', 'n-fip', 'n-fop', 'n-ri', 'n-ro', 'n-nl', 'n-gn']);
  for (const s of ['ETFs and mutual funds', 'Index funds and active funds', 'What funds hold, by asset class', 'US stocks $24.30T', 'Treasuries $2.33T', 'Municipal bonds $1.21T', 'New in funds', 'Gone from funds', 'the SEC\'s census knows 13,120 of the funds'])
    assert.ok(t.includes(s), s);
  assert.ok(html.includes('data-im-load="n-all"') && html.includes('id="im-slot-n-all"') && html.includes('data-im-load="n-allf"'), 'the whole tables are one click away');
  assert.ok(text(X.fundsHtml(null)).includes('not on file yet') && text(X.fundsHtml(undefined)).includes('Reading'));
});

test('a card of funds shows eight and opens all eleven; every column sorts both ways', () => {
  const g = { id: 'n-fi', title: 'Largest inflows', cols: [{ label: 'Fund' }, { label: 'New money', kind: 'usds' }], rows: H.funds_in.map((f) => [f.name, f.flow]), sort: { j: 1, dir: 'desc' }, unit: 'funds' };
  assert.equal((M.gridHtml(g).match(/<tr>/g) || []).length - 1, 8);
  assert.equal((M.gridHtml(Object.assign({}, g, { open: true })).match(/<tr>/g) || []).length - 1, 11);
  assert.equal(M.shown(Object.assign({}, g, { sort: { j: 1, dir: 'asc' } }))[0][0], 'Inflow fund 10');
});

test('dark pools: dollars traded carry no side, so they are drawn in a neutral ink and their changes written in ink', () => {
  const html = X.darkHtml(D), t = text(html);
  assert.ok(t.includes('Largest stocks: week of Nov 9, 2026 · other listed stocks: week of Oct 26, 2026'));
  for (const s of ['Dark pools, a week $1.04T', 'Other off-exchange $1.37T', "Dark pools' share 20.1%", 'All off-exchange 46.5%', 'Largest stocks $805B 2,717 stocks', 'Other listed stocks $156B 10,283 stocks']) assert.ok(t.includes(s), s);
  const pic = html.split('Dark pools, week by week')[1].split('data-im-grid')[0];
  assert.equal((pic.match(/<rect /g) || []).length, 3);
  assert.ok(pic.includes('fill="' + X.NEUTRAL + '"') && !pic.includes(M.IN) && !pic.includes(M.OUT) && !pic.includes('url(#'), 'neither money in nor money out');
  assert.ok(pic.includes('Week of Oct 26, 2026: dark pools $1.04T, 20.1% of volume; other off-exchange $1.37T'), 'a bar says what it is when pointed at');
  assert.deepEqual(ids(html), ['d-weeks', 'd-big', 'd-share', 'd-rise', 'd-fall', 'd-sr', 'd-sf', 'd-off', 'd-blk', 'd-ven', 'd-firm']);
  const rise = html.split('data-im-grid="d-rise"')[1].split('data-im-grid')[0];
  assert.ok(/<td class="r">\+220\.8%<\/td>/.test(rise), 'a rise in dollars traded is not money in: no in/out colour on it');
  assert.ok(t.includes('UBSA UBS ATS') && t.includes('CITADEL SECURITIES LLC') && t.includes('dollars here are dollars traded, not bought or sold'));
  assert.ok(html.includes('data-im-load="d-all"'));
});

test('stakes and insiders: what happened to each stake, insiders in and out, clusters, and a filing\'s own stated purpose', () => {
  const html = X.stakesHtml(O), t = text(html);
  assert.ok(t.includes('Stake filings through Nov 27, 2026 · insiders’ trades through Nov 27, 2026 · the last 45 days'));
  for (const s of ['New activist stakes 189', 'New passive stakes 1,700', 'Raised · cut 410 · 520', 'Fell below 5% 610', 'Insiders bought $410M 725 purchases', 'Insiders sold $9.60B 3,020 sales']) assert.ok(t.includes(s), s);
  assert.deepEqual(ids(html), ['o-na', 'o-up', 'o-dn', 'o-big', 'o-out', 'o-np', 'o-ib', 'o-is', 'o-cl', 'o-both']);
  assert.ok(t.includes('The Reporting Persons believe the Shares were undervalued.') && t.includes('+2.70 pt') && t.includes('−1.40 pt'));
  const up = html.split('data-im-grid="o-up"')[1].split('data-im-grid')[0], out = html.split('data-im-grid="o-out"')[1].split('data-im-grid')[0];
  assert.ok(up.includes('<td class="l in">raised</td>') && out.includes('<td class="l out">below 5%</td>') && out.includes('Private Co') && !out.includes('data-im-open="t:null"'), 'a company with no ticker is named, not linked');
  const days = html.split('Day by day')[1].split('<h2>')[0];
  assert.ok(days.includes('url(#im-h-od)') && days.includes(M.IN) && days.includes('fill="' + X.NEUTRAL + '"'), 'insiders\' net dollars in and out; the count of filings in neutral ink');
  assert.ok(html.includes('im-h-os') && !t.includes('Not stated net'), 'sectors as bought and sold');
  assert.ok(html.includes('data-im-load="o-all"') && html.includes('data-im-load="o-alls"'));
});

test('found by looking at the live page: a fund\'s money in is sold to investors, not bought; a lone fund\'s month is not the reports\' month; a change in worth is in ink', () => {
  const html = X.fundsHtml(H);
  const pic = html.slice(html.indexOf('Dollars in and out, month by month'), html.indexOf('Every month on file'));
  assert.ok(pic.includes('money in · sold to investors') && pic.includes('money out · redeemed'), 'the legend says what a fund\'s money in and out are');
  assert.ok(/>redeemed<\/text>/.test(pic) && />sold to investors<\/text>/.test(pic) && !/>bought<\/text>/.test(pic) && !/>sold<\/text>/.test(pic), 'and so do the picture\'s two sides');
  const first = M.pairBars([{ label: 'A', in: 2, out: 1 }], 'x');
  assert.ok(/>sold<\/text>/.test(first) && />bought<\/text>/.test(first) && M.key().includes('money in · bought') && M.key().includes('money out · sold'), 'the first three desks\' pictures keep their words');
  const strag = Object.assign({}, H, { period: Object.assign({}, H.period, { report_months: { '2026-04': 1, '2026-05': 2680, '2026-06': 7025, '2026-07': 4194 } }) });
  assert.ok(text(X.fundsHtml(strag)).includes('Reports for May 2026 to Jul 2026'), 'one fund reporting for April does not make April a month of the reports');
  const cls = html.slice(html.indexOf('data-im-grid="n-hold"'));
  const row = cls.slice(cls.indexOf('US stocks'), cls.indexOf('</tr>', cls.indexOf('US stocks')));
  assert.ok(!/class="[^"]*\b(in|out)\b[^"]*"/.test(row), 'a change in what funds hold is price and trading together: written in ink, not as money in or out: ' + row.slice(0, 300));
});

test('a merger paid in shares: every holder\'s shares moved together, listed apart and never as buying', () => {
  const plain = X.fundsHtml(H);
  assert.ok(!ids(plain).includes('n-rs') && !text(plain).includes('Share count changed for every holder'), 'no such stock, no empty list');
  const b = Object.assign({}, H.boards, { reshaped: [{ t: 'DVN', n: 'Devon Energy', sec: 'Energy', funds: 933, funds_b: 745, val: 4.1e10, val_b: 2.2e10, net: 3e8, every: 1.8, life: 'more shares to every holder' }] });
  const html = X.fundsHtml(Object.assign({}, H, { boards: b })), t = text(html);
  assert.deepEqual(ids(html).slice(-3), ['n-nl', 'n-gn', 'n-rs']);
  for (const s of ['Share count changed for every holder a merger paid in shares, or a share count shrunk for all · not counted as buying or selling', 'DVN', '1.8 for 1', '+$300M']) assert.ok(t.includes(s), s);
  const part = text(X.fundsPart('AAA', { 'data/fund-owners/t/AAA.json': Object.assign({}, HT, { summary: Object.assign({}, HT.summary, { life: 'more shares to every holder', every: 1.8, split: null }) }) }, M.gridHtml));
  assert.ok(part.includes('Every holder’s shares rose together with no split (a merger paid in shares): only what a fund did beyond that counts as buying or selling. Shares now for each share before, the median fund: 1.8.'), part.slice(0, 600));
  assert.ok(!part.includes('No fund holds it now'), 'a stock that is not gone is not called gone');
});

test('a stock\'s own sheet gains its fund holders, its dark-pool weeks and its stakes and insiders; a part with no document says nothing', () => {
  const docs = { 'data/fund-owners/t/AAA.json': HT, 'data/dark-pool-weekly/t/AAA.json': DT, 'data/ownership-feed/t/AAA.json': OT };
  const f = text(X.fundsPart('AAA', docs, M.gridHtml)), d = X.darkPart('AAA', docs, M.gridHtml), o = text(X.stakesPart('AAA', docs, M.gridHtml));
  for (const s of ['Registered funds · mutual funds and ETFs N-PORT reports for May 2026 to Jul 2026', 'Funds holding it 900 +20 against the quarter before', 'Of its shares 24.40%', 'Net bought +$15.8B 30 new · 10 closed', 'A share split of 4 for 1',
    'Largest fund holders', 'Total Market Index Fund', 'Funds that bought most', 'Funds that sold most', 'Growth Fund']) assert.ok(f.includes(s), s);
  for (const s of ['Dark pools and off-exchange trading FINRA, week of Nov 9, 2026 · dollars traded, no side', 'Of its volume 13.77%', 'Against its 4 weeks +100.0%', 'Where it trades in the dark', 'UBSA UBS ATS']) assert.ok(text(d).includes(s), s);
  assert.ok(d.includes('fill="' + X.NEUTRAL + '"') && !d.includes('url(#'));
  for (const s of ['Stakes and insiders', 'Holders above 5% 2 the newest filings add to 18.5%', 'Insiders bought $321K 3 insiders', 'Index Giant Inc', 'Raider Capital LP', 'Ann Lee']) assert.ok(o.includes(s), s);
  assert.equal(X.fundsPart('ZZZ', docs, M.gridHtml) + X.darkPart('ZZZ', docs, M.gridHtml) + X.stakesPart('ZZZ', docs, M.gridHtml), '');
  const sheet = M.sheetHtml({ kind: 't', id: 'AAA' }, Object.assign({ 'data/institutions/t/AAA.json': null, 'data/etf-universe/s/AAA.json': null, 'data/etf-universe/f/AAA.json': null }, docs), M.gridHtml);
  assert.ok(sheet.includes('Registered funds') && sheet.includes('Dark pools and off-exchange trading') && sheet.includes('Stakes and insiders') && !sheet.includes('Check the ticker'), 'a stock no 13F manager reports still has its sheet');
  const none = M.sheetHtml({ kind: 't', id: 'ZZZ' }, { 'data/institutions/t/ZZZ.json': null, 'data/etf-universe/s/ZZZ.json': null, 'data/etf-universe/f/ZZZ.json': null }, M.gridHtml);
  assert.ok(none.includes('Check the ticker'));
});

test('the whole tables are read column by name', () => {
  const stocks = X.allFundStocks({ columns: ['life', 't', 'n', 'net', 'val', 'funds', 'funds_b', 'sec'], rows: [['gone', 'GON', 'Acquired Co', 0, 0, 0, 410, 'Energy'], [null, 'AAA', 'Alpha Inc.', 5e9, 9e10, 900, 880, 'Technology']] });
  assert.equal(stocks.id, 'n-all');
  assert.deepEqual(M.shown(stocks)[0].slice(0, 3), ['AAA', 'Alpha Inc.', 5e9]);
  assert.equal(M.shown(stocks)[1][14], 'gone');
  const funds = X.allFundFunds({ columns: ['wrapper', 'name', 'flow', 'net'], rows: [['ETF', 'Core 500 ETF', 6e10, 9e11]] });
  assert.deepEqual([funds.rows[0][0], funds.rows[0][1], funds.rows[0][3], funds.rows[0][9]], ['Core 500 ETF', 6e10, 9e11, 'ETF']);
  assert.deepEqual(funds.cols.slice(0, 4).map((c) => c.label), ['Fund', 'New money', 'Of its assets', 'Assets'], 'a card is half a screen wide: the figures stand right after the name');
  assert.equal(funds.cols[funds.sort.j].label, 'Assets');
  const dark = X.allDark({ columns: ['t', 'n', 'ats', 'tier', 'wk'], rows: [['AAA', 'Alpha Inc.', 5.4e10, 'T1', '2026-11-09'], ['SML', 'Small Co', 1e6, 'T2', '2026-10-26']] });
  assert.deepEqual(dark.rows[1].slice(0, 3).concat(dark.rows[1][11]), ['SML', 'Small Co', 1e6, 'Other listed']);
  const feed = X.allFeed({ since: '2026-10-16', stake_columns: OT.stake_columns.concat(['cik']), stakes: [OT.stakes[0].concat([1001])], insider_columns: OT.insider_columns, insiders: OT.insiders });
  assert.deepEqual(feed.map((g) => g.id), ['o-all', 'o-alli']);
  assert.ok(feed[0].rows[0][5] === 'Index Giant Inc' && feed[1].rows[0][8] === 'bought');
  assert.deepEqual(feed[0].cols.slice(0, 6).map((c) => c.label), ['Ticker', 'Company', 'Stake', 'Change', 'Worth', 'Filer']);
  assert.deepEqual(feed[1].cols.slice(0, 4).map((c) => c.label), ['Ticker', 'Company', 'Dollars', 'Insider']);
  assert.ok(feed[0].cols[feed[0].sort.j].label === 'Filed' && feed[1].cols[feed[1].sort.j].label === 'Filed', 'each list still sorts by the column it sorted by');
  assert.equal(X.allOwnStocks({ columns: ['t', 'company', 'net', 'newest'], rows: [['AAA', 'AAA Corp', 3.21e5, '2026-11-20']] }).rows[0][0], 'AAA');
  // found on the live site (ops 7109): a whole table fetched by a click came up as a card of eight rows to open again
  const own = X.allOwnStocks({ columns: ['t', 'company', 'net', 'newest'], rows: [['AAA', 'AAA Corp', 3.21e5, '2026-11-20']] });
  for (const g of [stocks, funds, dark, feed[0], feed[1], own]) assert.equal(g.open, true, g.id + ' opens whole');
  const many = X.allDark({ columns: ['t', 'n', 'ats', 'tier', 'wk'], rows: Array.from({ length: 30 }, (_, i) => ['S' + i, 'Stock ' + i, 1e6 * (i + 1), 'T2', '2026-10-26']) });
  assert.equal((M.gridHtml(many).match(/<tr>/g) || []).length - 1, 30, 'all thirty rows are drawn, not eight');
});

test('on the page the three desks stand beside the first three: a tab reads its own document when it is opened, and a ticker asks for every part', async () => {
  const asked = [], handlers = {}, view = { innerHTML: '', addEventListener: (k, fn) => { handlers[k] = fn; }, querySelector: () => null };
  const store = { 'data/institutions.json': null, 'data/etf-universe.json': null, 'data/dark-pool-weekly.json': D, 'data/fund-owners.json': H, 'data/ownership-feed.json': O, 'data/dark-pool-weekly/t/AAA.json': DT };
  const el = { 'im-view': view, 'im-find': { addEventListener: () => {} }, 'im-from-chart': null, 'im-data-style': {} };
  const win = { document: { getElementById: (id) => el[id] || null, createElement: () => ({}), head: { appendChild: () => {} } }, scrollY: 0, scrollTo: () => {}, location: { search: '?tab=dark', pathname: '/institutional-money.html' },
    history: { replaceState: () => {} }, fetch: (u) => { asked.push(u.replace(/^\//, '')); return Promise.resolve({ ok: store[u.replace(/^\//, '')] != null, json: () => Promise.resolve(store[u.replace(/^\//, '')]) }); } };
  win.top = win;
  M.mount(win);
  const settle = () => new Promise((r) => setTimeout(r, 5));
  await settle(); await settle();
  assert.ok(asked.includes('data/dark-pool-weekly.json'), 'an address can ask for the tab');
  const tabs = [...view.innerHTML.matchAll(/data-im-tab="([^"]+)"/g)].map((m) => m[1]);
  assert.deepEqual(tabs, ['institutions', 'flows', 'look', 'funds', 'dark', 'stakes'], 'the first three keep their names and their places');
  assert.ok(/class="im-tab on"[^>]*data-im-tab="dark"/.test(view.innerHTML) && view.innerHTML.includes('Dark pools, week by week'));
  const click = (attr, value) => handlers.click({ target: { closest: () => ({ hasAttribute: (a) => a === attr, getAttribute: () => value, querySelector: () => ({ textContent: '' }), parentNode: { style: {} } }) }, preventDefault: () => {} });
  click('data-im-tab', 'stakes');
  await settle();
  assert.ok(asked.includes('data/ownership-feed.json') && view.innerHTML.includes('New activist stakes'));
  click('data-im-tab', 'funds');
  await settle();
  assert.ok(asked.includes('data/fund-owners.json') && view.innerHTML.includes('Dollars in and out, month by month'));
  click('data-im-open', 't:AAA');
  await settle(); await settle();
  for (const p of ['data/institutions/t/AAA.json', 'data/etf-universe/s/AAA.json', 'data/fund-owners/t/AAA.json', 'data/dark-pool-weekly/t/AAA.json', 'data/ownership-feed/t/AAA.json']) assert.ok(asked.includes(p), p);
  assert.ok(view.innerHTML.includes('Dark pools and off-exchange trading') && view.innerHTML.includes('Back to the desk'));
});

test('every asset class: the look-through tab sums the funds\' flows by what each line is, and a fund\'s sheet says what its lines are', () => {
  const U = { as_of: '2026-11-27', lookthrough: { bought: [], sold: [], classes: [{ name: 'US stocks', val: 9e12, funds: 3000, lt1: 2e9, lt5: 3.1e10, lt20: 9e10 }, { name: 'Treasuries', val: 1.2e12, funds: 400, lt1: 1e9, lt5: 8e9, lt20: 2e10 },
    { name: 'Corporate and other bonds', val: 9e11, funds: 600, lt1: -2e8, lt5: -1.5e9, lt20: 4e9 }, { name: 'Not told', val: 1e11, funds: 50, lt1: 0, lt5: 1e8, lt20: 0 }] } };
  const html = M.lookHtml(U), t = text(html);
  assert.ok(t.includes('Every asset class what the funds hold, line by line, and where their flows went · 5 days'));
  const pic = html.split('Every asset class')[1].split('data-im-grid')[0];
  assert.ok(pic.includes('US stocks') && pic.includes('Treasuries') && pic.includes('url(#im-h-lc)') && !pic.includes('Not told'), 'money into a class is solid, money out of it hatched; lines nobody could name are in the list, not the picture');
  const g = html.split('data-im-grid="l-cls"')[1];
  for (const s of ['US stocks', '+$31.0B', '$9.00T', 'Corporate and other bonds', '−$1.50B', 'Not told']) assert.ok(text(g).includes(s), s);
  assert.ok(!text(M.lookHtml({ as_of: '2026-11-27', lookthrough: { bought: [], sold: [] } })).includes('Every asset class'), 'a document from before the classes says nothing of them');
  const lists = M.fundLists({ holdings: { n: 2, rows: [], as_of: '2026-11-27' }, mix: [['Treasuries', 80.2], ['Agency, mortgage and asset-backed', 15.1], ['Cash', 4.7]], series: [] });
  assert.deepEqual(lists.map((x) => x.id), ['fd-hold', 'fd-mix', 'fd-days']);
  assert.ok(text(M.gridHtml(lists[1])).includes('Treasuries 80.20%'));
  assert.deepEqual(M.fundLists({ holdings: { n: 0, rows: [] }, series: [] }).map((x) => x.id), ['fd-hold', 'fd-days']);
});

test('a fund\'s new money against its assets says what a figure above 100% is', () => {
  // justhodl-fund-owners 1.0.1 holds a flow against assets now or before it, whichever is larger; an inflow still reads
  // above 100% for a fund worth less now than the money it took in (2X single-stock daily funds: ops 7126)
  assert.ok(/label: "Of its assets", kind: "pcts", tip: "[^"]*Above 100%: the fund is worth less now than the money it took in"/.test(SRC));
});

test('the page loads the second script before the desk is mounted; the scripts read the warehouse and show no identifier', () => {
  const a = PAGE.indexOf('/jh-institutional-money.js?v='), b = PAGE.indexOf('/jh-institutional-money-more.js?v='), c = PAGE.indexOf('window.JHInstitutionalMoney.mount(window)');
  assert.ok(a > 0 && a < b && b < c);
  for (const key of ['data/fund-owners.json', 'data/fund-owners/stocks.json', 'data/fund-owners/funds.json', 'data/dark-pool-weekly.json', 'data/dark-pool-weekly/stocks.json', 'data/ownership-feed.json', 'data/ownership-feed/feed.json',
    'data/ownership-feed/stocks.json']) assert.ok(SRC.includes('"' + key + '"'), key + ' is named whole');
  for (const [engine, key] of [['justhodl-fund-owners', 'OUT = "data/fund-owners"'], ['justhodl-dark-pool-weekly', 'OUT = "data/dark-pool-weekly"'], ['justhodl-ownership-feed', 'OUT = "data/ownership-feed"']]) {
    assert.ok(fs.readFileSync(path.join(ROOT, 'aws', 'lambdas', engine, 'source', 'lambda_function.py'), 'utf8').includes(key), engine + ' writes what the page reads');
  }
  assert.ok(SRC.includes('jh-reskin-skip') && !/https?:\/\//.test(SRC) && !/cusip|isin\b|sedol/i.test(SRC));
  assert.ok(MAIN.includes('var EXTRA = { tabs: [], lazy: {}, parts: [] };') && MAIN.includes('["institutions", "Institutions · 13F"], ["flows", "ETF flows"], ["look", "ETF holdings · look-through"]'), 'the first three tabs are as he has them');
});
