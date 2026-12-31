'use strict';
// The crypto desk's pages (Khalid, 2026-12-31: "The next big gap i think my system need coverage on is crypto tool"; "Also you need to add bitcoin dominance,
// stable coins dominance. Bitcoin miners eelling and capitulation,  huge transfers into exchanges, altseason metrics").
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const K = require('../jh-crypto-kit.js');
const NAMES = ['desk', 'strategies', 'dominance', 'miners', 'screener', 'fees', 'seasons', 'together'];

for (const n of NAMES) {
  test('crypto-' + n + '.html holds every element its script fills, loads its file and names no private store', () => {
    const page = read('crypto-' + n + '.html'), js = read('jh-crypto-' + n + '.js');
    const made = new Set([...js.matchAll(/id='(x-[a-z0-9-]+)'/g)].map((m) => m[1]));
    for (const m of js.matchAll(/\$\("(x-[a-z0-9-]+)"\)/g)) assert.ok(page.includes('id="' + m[1] + '"') || made.has(m[1]), m[1]);
    assert.ok(page.includes('jh-crypto-kit.js') && page.includes('jh-crypto-' + n + '.js'));
    assert.match(page, /<meta name="jh-primary-engine" content="justhodl-crypto-(desk|strategies)"/);
    assert.match(js, /jh-reskin-skip/);
    assert.doesNotMatch(page + js, /crypto-lab-bank/); assert.doesNotMatch(page.replace(/<title>.*<\/title>/, '') + js, /—/);
    assert.doesNotThrow(() => require('../jh-crypto-' + n + '.js'));
  });
}

test('the row of crypto pages leads only to pages that exist', () => {
  assert.equal(K.PAGES[0][0], '/crypto-desk.html');
  for (const [href] of K.PAGES) assert.ok(fs.existsSync(path.join(R, href.slice(1))), href);
  for (const n of NAMES) assert.ok(K.PAGES.some((p) => p[0] === '/crypto-' + n + '.html'), n);
});

test('figures read as plain words and an empty one is never a zero', () => {
  assert.equal(K.pct(-0.0712, 1, true), '−7.1%'); assert.equal(K.pct(null), '–'); assert.equal(K.big(2.42e12), '$2.42T'); assert.equal(K.price(49854.2), '$49,854'); assert.equal(K.price(0.0001234), '$0.000123');
});

test('the desk says what the rules say today, and says none when none is in', () => {
  const D = require('../jh-crypto-desk.js');
  const j = { vote: { trend_in: 0, trend_n: 10, word: 'out' }, sum: { up1y: 16, top: 100 }, big: [{ p: 49854, m1: -.1, y1: -.45 }], dom: { stable: { v: 15.8, rank: 96 } }, season: 'neither', stress: true };
  const t = D.read(j); assert.match(t, /^<b>None of the 10 trend rules are in Bitcoin today, so the tested rules say stay out\.<\/b>/); assert.match(t, /16 of the 100 largest/); assert.match(t, /96 of 100 days/); assert.doesNotMatch(t, /undefined|NaN/);
  assert.match(D.toolsHtml({ tools: [{ g: 'Value', href: '/a.html', n: 'A', what: 'w', now: null }] }), /No reading today/);
});

test('the screener keeps its filters honest and explains every warning', () => {
  const S = require('../jh-crypto-screener.js');
  assert.ok(S.pass({ mc: 2e9, fl: [], s: 'ABC', n: 'Abc' }, { min: 1e9, clean: 1, q: 'ab' })); assert.ok(!S.pass({ mc: 2e9, fl: ['new'], s: 'ABC', n: 'Abc' }, { min: 0, clean: 1, q: '' }));
  assert.deepEqual(Object.keys(S.FL).sort(), ['crowded', 'dilution', 'down90', 'new', 'thin']);
  assert.ok(S.V.find((v) => v.id === 'fees').w.includes('not been tested'));
});
