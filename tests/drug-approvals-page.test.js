'use strict';
// Drug approvals (jh-drug-approvals.js on drug-approvals.html), from justhodl-drug-approvals (FDA Drugs@FDA through openFDA).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const D = require(path.join(R, 'jh-drug-approvals.js'));
const PAGE = fs.readFileSync(path.join(R, 'drug-approvals.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const DOC = { export_date: '2026-12-29', generated_at: '2026-12-30T13:15:00+00:00', ytd: [59, 47], ytd_uses: [140, 150],
  years: [[1985, 30, 0, 40.0, 50, 300, 0, null], [2018, 59, 12, 50.0, 160, 800, 7, 13], [2025, 52, 16, 55.0, 150, 700, 12, -4], [2026, 61, 18, 52.5, 141, 650, 14, 9]],
  months: [['2026-11', 6, 12, 50], ['2026-12', 4, 9, 40]],
  companies: [{ t: 'LLY', n: 'Eli Lilly', novel_1y: 3, uses_1y: 8, novel_5y: 9, novel_2000: 40, last_novel: '2026-11-05', last_brand: 'Zepbound' },
    { t: 'PFE', n: 'Pfizer', novel_1y: 1, uses_1y: 4, novel_5y: 12, novel_2000: 70, last_novel: null, last_brand: '' }],
  recent: [['2026-12-20', 'new_use', 'Zepbound', 'Tirzepatide', 'Lilly', 'LLY', 'GLP-1 Receptor Agonist', false, 'NDA217806'],
    ['2026-12-10', 'novel', 'Newdrug', 'Newmol', 'Smallbio', '', 'Kinase Inhibitor', true, 'NDA300001'],
    ['2026-12-01', 'biosimilar', 'Copymab', 'Copy-Abcd', 'Sandoz', '', '', false, 'BLA761300']],
  classes: [['Kinase Inhibitor', 30], ['Monoclonal Antibody', 22]] };

test('tiles: this year against the year before, the record, priority share, new uses, the S&P 500 leader', () => {
  const t = D.tiles(DOC);
  assert.match(t, /New medicines in 2026 so far/); assert.match(t, />59 <small>47 a year earlier/); assert.match(t, />59 <small>in 2018/);
  assert.match(t, /53%/); assert.match(t, /Eli Lilly <small>3/);
});

test('history bars and the year table with its change on a year', () => {
  const h = D.historySvg(DOC, 900);
  assert.equal((h.match(/data-da-y='2026'/g) || []).length, 2);
  const y = D.yearsHtml(DOC);
  assert.ok(y.indexOf('>2026<') < y.indexOf('>1985<'));
  assert.match(y, /class='up'>\+9</); assert.match(y, /class='dn'>-4</);
});

test('companies keep their order; the newest list filters by kind and by S&P 500', () => {
  const c = D.companiesHtml(DOC);
  assert.ok(c.indexOf("data-da-t='LLY'") < c.indexOf("data-da-t='PFE'"));
  assert.match(c, /none since 1985/);
  assert.equal((D.recentHtml(DOC, '').match(/data-da-k=/g) || []).length, 3);
  assert.equal((D.recentHtml(DOC, 'novel').match(/data-da-k=/g) || []).length, 1);
  assert.equal((D.recentHtml(DOC, 'sp').match(/data-da-k=/g) || []).length, 1);
  assert.match(D.recentHtml(DOC, ''), /New medicine, priority/);
  assert.match(D.keysHtml('sp'), /class='da-btn on' data-da-kind='sp'/);
  assert.equal((D.monthsSvg(DOC, 800).match(/data-da-m=/g) || []).length, 2);
  assert.match(D.classesHtml(DOC), /Kinase Inhibitor<\/td><td>30/);
});

test('the page and GO commands are wired', () => {
  for (const id of ['s-years', 's-companies', 's-recent', 's-months', 's-classes', 'da-tip', 'da-keys']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /jh-primary-engine" content="justhodl-drug-approvals"/);
  assert.match(PAGE, /id="s-companies" data-jh-sec="2" data-jh-own-order="1"/);
  for (const id of ['FDA', 'DRUG']) assert.ok(GO.includes('id: "' + id + '"'), id);
});
