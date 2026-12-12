'use strict';
// The Treasury buyers page (treasury-buyers.html + jh-treasury-buyers.js) against justhodl-treasury-buyers' own reading:
// tests/fixtures/treasury-buyers/doc.json.gz is the engine's document from its live dry run (2026-12-12; real New York Fed
// SOMA holdings and operations, Treasury auction results and investor class workbooks, DTCC GCF repo and New York Fed rates).
// Khalid: "how much treasuries fed is buying every week and overnight repo market". Totals first, then largest first.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-treasury-buyers.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'treasury-buyers', 'doc.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'treasury-buyers.html'), 'utf8');
const isNum = (v) => typeof v === 'number' && isFinite(v);

test('the page loads the chart kit and its own module, then mounts it, with every section it fills', () => {
  const a = PAGE.indexOf('/jh-month-charts.js'), c = PAGE.indexOf('/jh-treasury-buyers.js'), d = PAGE.indexOf('JHTreasuryBuyers.mount(window)');
  assert.ok(a > 0 && c > a && d > c);
  for (const id of ['tb-status', 'tb-tiles', 'tb-weekly', 'tb-ops', 'tb-buyers', 'tb-recent', 'tb-ic', 'tb-repo',
    'tb-chart-hold', 'tb-chart-buy', 'tb-chart-auc', 'tb-chart-ic', 'tb-chart-gcf', 'tb-chart-gap', 'tb-read']) {
    assert.ok(PAGE.includes('id="' + id + '"'), id);
  }
  assert.ok(PAGE.includes('<meta name="jh-primary-engine" content="justhodl-treasury-buyers">'));
  assert.ok(PAGE.includes('data-jh-own-order'));
  for (const p of ['auctions.html', 'repo.html', 'securities-held-outright.html']) {
    assert.ok(PAGE.includes('href="/' + p + '"'), 'links to ' + p);
    assert.ok(fs.readFileSync(path.join(R, p), 'utf8').includes('href="/treasury-buyers.html"'), p + ' links back');
  }
});

test('the Fed week by week: newest week first, and each week\'s parts add up to the change in holdings', () => {
  const W = DOC.fed_weekly;
  assert.ok(W.length >= 20);
  const weeks = W.map((w) => w.week);
  assert.deepEqual(weeks, weeks.slice().sort().reverse());
  for (const w of W) {
    const parts = w.bought_in_operations_bn - w.sold_bn + w.auction_addons_bn + w.inflation_comp_change_bn + w.matured_not_replaced_bn;
    assert.ok(Math.abs(parts - w.change_bn) < 0.2, w.week);
  }
  assert.equal(DOC.fed.as_of, weeks[0]);
  const html = F.weeklyHtml(DOC);
  assert.ok(html.indexOf(weeks[0]) < html.indexOf(weeks[1]));
});

test('auction buyers: all auctions first, then each kind of security', () => {
  const html = F.buyersHtml(DOC);
  const first = html.indexOf('All auctions');
  assert.ok(first > 0 && first < html.indexOf('>Bills<'));
  const all = DOC.auction_buyers_last_year[0];
  assert.equal(all.class, 'All');
  const s = all.indirect_pct + all.direct_pct + all.dealers_pct;
  assert.ok(s > 90 && s <= 100.5, 'competitive shares cover nearly all that was sold');
});

test('investor class: total first, then the largest buyers of notes and bonds first, and the shares add to about 100', () => {
  const ic = DOC.investor_class;
  assert.ok(ic.available);
  const last = ic.windows.coupons.last_year;
  const sum = ic.classes.reduce((t, c) => t + ((last[c.key] || {}).share_pct || 0), 0);
  assert.ok(Math.abs(sum - 100) < 0.6, String(sum));
  const html = F.icHtml(DOC);
  assert.ok(html.indexOf('Total issued') < html.indexOf(ic.classes[0].name));
  const shown = ic.classes.map((c) => [html.indexOf('<td class="l">' + c.name.replace(/&/g, '&amp;') + '</td>'), (ic.windows.all.last_year[c.key] || {}).share_pct || 0]).sort((a, b) => a[0] - b[0]);
  const shares = shown.map((x) => x[1]);
  assert.deepEqual(shares, shares.slice().sort((x, y) => y - x));
});

test('every block renders real numbers from the document, with no empty or broken values', () => {
  for (const fn of ['statusHtml', 'tilesHtml', 'weeklyHtml', 'opsHtml', 'buyersHtml', 'recentAuctionsHtml', 'icHtml', 'repoHtml', 'readHtml']) {
    const html = F[fn](DOC);
    assert.ok(html.length > 100, fn);
    assert.ok(!/undefined|NaN|\[object/.test(html), fn);
  }
  assert.ok(isNum(DOC.repo.tsy_rate));
  // the New York Fed prints a day's TGCR the next morning, so the newest DTCC day can stand without it; the day before has both
  assert.ok(DOC.repo_days.slice(0, 3).some((d) => isNum(d.tgcr) && isNum(d.tsy_vs_tgcr_bp)));
  assert.ok(DOC.auction_share_history.every((r) => r.indirect_pct === null || (r.indirect_pct >= 0 && r.indirect_pct <= 100)));
});
