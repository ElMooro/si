const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs');
const W = require('../jh-watch-why.js'), E = require('../jh-watch-edge.js');
const html = fs.readFileSync(__dirname + '/../barometers.html', 'utf8');
const f = [[118, 7, .22, .169], [28, 5, .821, .212]];
const story = (n, a, b, tone) => ({ n, what: 'What it is.', marks: ['m1', 'm2'], for: a, known: b, next: 'Next.', stocks: 'Fall.', credit: 'Widens.', dollar: 'Rises.', tone, test: { at: .75, fall: f, recession: f, held: true } });
const C = { marks: { m1: { on: 1, w: 'The dollar is climbing', how: 'pct', u: '%', v: 5.2 }, m2: { on: 0, w: 'Gold is not being sold', how: 'pct', u: '%', v: -1 } },
  stories: { squeeze: story('Dollars are getting scarce', 7, 8, -1), crisis: story('Something in the system is breaking', 2, 9, -1), rescue: story('Money is being printed because something broke', 0, 6, 0), easy: story('Money is easy', 3, 7, 1), inflation: story('Inflation is coming back', 3, 6, -1) },
  moves: { edrates: { n: 'Eurodollar rates', up: 'Up.', down: 'Down.', f: { n: 'The US 2-year yield', how: 'chg', by: .71, v: 4.85, was: 4.14 } } }, led: { squeeze: 300, easy: 20 },
  squeezes: [{ d: '2008-09-05', s: .86, w: -45, rec: 1, done: true, b: 'Lehman failed ten days later', known: true }, { d: '2026-10-30', s: .75, w: -8.8, rec: 0, done: false, b: null, known: false }],
  falls: [{ d: '1980-04-11', s: null, w: -3, rec: 1, done: true, b: 'x', known: true, by: 1.98, at: 13 }, { d: '2007-08-17', s: 1, w: -14, rec: 1, done: true, b: '<b>', known: true, by: .87, at: 4 }], sum: { on: { n: 7, fell10: 4, rec: 4, broke: 7 }, off: { n: 14, fell10: 3, rec: 1, broke: 10 }, usual10: .275, usualrec: .16 } };
const d = { deep: { m: 'edrates', side: 1, say: 'Futures see higher rates. Most likely because banks abroad outbid each other.', mean: 'Meaning.', lead: 'squeeze', fit: [['squeeze', 1, 'banks outbid'], ['inflation', 1, 'the Fed fights']], his: 'squeeze', adds: 'Adds.' } };

test('a Eurodollar list shows the reason, its signs, what comes next and the road of a crisis', () => {
  const h = W.full(d, C);
  for (const w of ['Dollars are getting scarce', '7 of 8', 'What usually comes next', 'Crisis fall or harmless fall', '7 of 7', '3 of 14', 'Lehman failed ten days later', 'Other reasons it could have', '82%']) assert.ok(h.includes(w), w);
  assert.ok(h.includes('&lt;b&gt;') && !/undefined|NaN/.test(h));
  assert.ok(/class="on"><small>Now<\/small><b>Dollars get scarce/.test(h));
});
test('a list about something else keeps the crisis table out', () => {
  const g = { deep: { ...d.deep, m: 'gold' } }; assert.ok(!W.full(g, { ...C, moves: { gold: { n: 'Gold', up: 'a', down: 'b' } } }).includes('Crisis fall'));
});
test('the board counts the reason behind every list', () => { const h = W.board(C); assert.ok(h.includes('320 lists') && h.includes('Dollars are getting scarce')); });
test('the sentence is split into the answer and the reason', () => assert.deepEqual(W.split(d.deep.say), ['Futures see higher rates', 'Most likely because banks abroad outbid each other.']));
test('an engine page carries the same reason', () => {
  const w = { say: d.deep.say, mean: 'x', sure: true, n: 'Dollars are getting scarce', what: 'What.', for: 7, of: 8, yes: ['The dollar is climbing'], no: ['Company bond spreads are not widening'], next: 'N.', stocks: 'S.', credit: 'C.', dollar: 'D.', tone: -1, test: { at: .75, f, held: true }, else: [['Inflation is coming back', 'the Fed must fight prices', 3, 6]] };
  const h = E.why(w, { id: '1', list: 'EuroDollar' }); for (const x of ['7 of 8', 'EuroDollar', 'Against it: company bond', '82%', '3 of 6 signs']) assert.ok(h.includes(x), x); assert.equal(E.why(null), '');
});
test('the page loads it before its own script', () => assert.ok(html.indexOf('/jh-watch-why.js?v=') > 0 && html.indexOf('/jh-watch-why.js') < html.indexOf('/jh-barometers.js')));
