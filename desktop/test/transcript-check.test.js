'use strict';
// Khalid, 2026-12-27: "Same for youtube transcript make sure its accurate . Accuracy is very very important there."
const test = require('node:test'), assert = require('node:assert/strict');
const T = require('../src/shared/transcript-check.js'), { quickCheck, fullCheck, unchecked } = require('../src/main/videos');
const said = (s) => T.sounds(s).map((w) => w.w).join(' ');
test('one thing said in two ways of writing is the same thing', () => {
  for (const [a, b] of [['$2.5 million', 'two point five million dollars'], ['25%', 'twenty five percent'], ['1996', 'nineteen ninety six'], ['in 2022', 'in twenty twenty two'], ['the S&P 500', 'the S and P five hundred'], ['EBITDA', 'E B I T D A'], ['Q3', 'Q 3'], ['13,555', 'thirteen thousand five hundred fifty five'], ['$600K', 'six hundred thousand dollars'], ['$4.53', 'four dollars and fifty three cents'], ['1,897,000', 'one million eight hundred ninety seven thousand'], ['U.S. CPI', 'US CPI'], ['We’re long', 'we are long'], ['um, gold', 'gold'], ['3.50%', '3.5 percent']]) assert.equal(said(a), said(b), a);
  for (const [a, b] of [['40 billion', '14 billion'], ['4.13%', '4.30%'], ['2.5 million', '2.5 billion'], ['10-K', '$10K'], ['SPY', 'SPX']]) assert.notEqual(said(a), said(b), a);
});
test('a word knows where it stands in the text, whatever the letters around it', () => { const s = 'He said “$2.9 billion” — twice.'; for (const w of T.sounds(s)) assert.ok(s.slice(w.from, w.to).length > 0); const n = T.sounds(s).find((w) => w.num); assert.equal(s.slice(n.from, n.to), '$2.9'); });
const L = [[0, 'Hello everyone. The Fed bought 40 billion of bills this month and Wickoff said SPY would not fall. In March 2020 it fell 34%.'], [20000, 'The yield is 4.13 percent and Jerome Powell spoke in Jackson Hole about the economy.']];
const R = [[0, 20000, 'hello everyone. The Fed bought fourteen billion dollars of bills this month and Wyckoff said SPY would fall. In March twenty twenty it fell 34 percent.'], [20000, 9000, 'The yield is 4.13% and Jerome Powell spoke in Jackson Hole about the economy']];
test('a number, a turning word: marked with its time and what was heard, and the text is not touched', () => {
  const before = JSON.stringify(L), c = T.compare(L, R, { seconds: 30 });
  assert.deepEqual(c.doubts.map((d) => [d.said, d.kind]), [['40 billion', 'number'], ['would not fall', 'words']]); assert.equal(c.doubts[1].maybe, 'would fall'); assert.match(c.doubts[0].maybe, /^fourteen billion/);
  for (const d of c.doubts) { assert.equal(L[d.line][1].slice(d.from, d.to), d.said); assert.ok(d.at >= 0 && d.at < 20000); }
  assert.ok(c.agree > 0.85 && c.agree < 1); assert.equal(JSON.stringify(L), before);
  assert.equal(T.agreed(L, c.doubts, R).length, 2); assert.equal(T.agreed(L, c.doubts, L.map((l) => [l[0], 0, l[1]])).length, 0);
  assert.equal(T.compare(L, L).doubts.length, 0); assert.equal(T.compare(L, L).agree, 1);
});
test('terms with a known spelling get it beside them', () => { const t = T.terms(L); assert.deepEqual(t.map((d) => [d.said, d.maybe]), [['Wickoff', 'Wyckoff']]); assert.equal(T.terms([[0, 'Wyckoff, Pozsar, SOFR, Ethereum and contango are written right, and Griffin is a name.']]).length, 0); });
test('a hole, an early end and words that stand twice are told', () => {
  const line = 'The curve is steeper today than it was a week ago and credit is calm.', s = Array.from({ length: 20 }, (_, i) => [i * 5000, 5000, line.replace('today', 'on day ' + i)]);
  const ok = T.cover(s, 100); assert.equal(ok.gaps.length, 0); assert.equal(ok.share, 1); assert.equal(ok.twice.length, 0); assert.ok(ok.pace > 100);
  const cut = T.cover(s, 400, [[200000, 5000, 'more words are said here']]); assert.equal(cut.gaps.length, 1); assert.equal(cut.gaps[0].heard, 5); assert.ok(cut.share < 0.3);
  const hole = T.cover([...s, ...s.map((x) => [x[0] + 200000, x[1], x[2]])], 300); assert.deepEqual(hole.gaps, [{ from: 100000, to: 200000 }]);
  assert.equal(T.cover([[0, 4000, line], [4000, 4000, line]], 9).twice.length, 1);
});
test('numbers said in words are written in figures, and nothing else changes', () => { assert.equal(T.figures('It rose fifty percent, to one hundred and forty million dollars, in twenty twenty two. One of them fell.'), 'It rose 50 percent, to 140 million dollars, in 2022. One of them fell.'); assert.equal(T.figures('The first two came at 9:30.'), 'The first two came at 9:30.'); });
test('the sentence that holds a doubtful place is copied letter by letter, at most 300 long', () => {
  const l = L[0][1]; assert.equal(T.passage(l, 31, 41, 300), 'The Fed bought 40 billion of bills this month and Wickoff said SPY would not fall.');
  const long = Array.from({ length: 200 }, (_, i) => 'word' + i).join(' '), at = long.indexOf('word100'), p = T.passage(long, at, at + 7, 300); assert.ok(p.length <= 300 && p.includes('word100') && long.includes(p));
});
test('a person’s captions are marked only where two listeners agree; other text wherever the better one heard something else', () => {
  const doc = { video: { id: 'abcdefghi_1', seconds: 30, how: 'captions', auto: false }, lines: L }, own = L.map((l) => [l[0], 0, l[1]]);
  const a = fullCheck(doc, { segs: R, second: own }); assert.deepEqual(a.doubts.map((d) => d.said), ['Wickoff']);
  const b = fullCheck(doc, { segs: R, second: R }); assert.deepEqual(b.doubts.filter((d) => d.sure === 2).map((d) => d.said), ['40 billion', 'would not fall']);
  const c = fullCheck({ ...doc, video: { ...doc.video, auto: true } }, { segs: R, second: own }); assert.deepEqual(c.doubts.filter((d) => d.sure === 1).map((d) => d.said), ['40 billion', 'would not fall']);
  const d = fullCheck({ ...doc, video: { ...doc.video, how: 'listened', auto: true } }, { segs: own, second: R }); assert.equal(d.second, 'Whisper base'); assert.ok(d.doubts.length >= 2, 'its own words are held against the other model');
  for (const x of b.doubts) assert.ok(L[x.line][1].includes(x.passage) && x.passage.includes(x.said));
  assert.equal(quickCheck(doc).second, undefined);
});
test('which videos are listened to again: not the checked ones, not other languages, three tries hours apart', () => {
  const now = 1e12, v = (id, o) => ({ id: id.padEnd(11, '0'), lang: 'en-US', ...o });
  assert.deepEqual(unchecked([v('a'), v('b', { check: { level: 1, tries: 0, at: now } }), v('c', { check: { level: 2, at: 1 } }), v('d', { check: { level: 1, tries: 1, at: now - 1000 } }), v('e', { check: { level: 1, tries: 3, at: 1 } }), v('f', { lang: 'fr' }), v('g', { check: { level: 1, tries: 2, at: 1 } })], now).map((x) => x.id[0]), ['a', 'b', 'g']);
});

// his yes to the larger model (2026-12-28 "Yes, download it"): the models take turns with the coding practice and the assistant
const { VideoQueue } = require('../src/main/videos');
const line = (o = {}) => {
  const sent = [], heavy = [], V = { better: false, claimed: false, room: () => o.room || '', bringLarge: async (f) => { if (f) f({ got: 5, size: 9 }); if (o.broken) throw new Error('line'); }, claim(x) { heavy.push(x); }, read: async (id, w, on) => { assert.equal(w.listen, 'only'); assert.equal(heavy.at(-1), true, 'the others let go first'); on({ stage: 'listening', heard: 5, length: 30 }); on({ stage: 'held', why: 'assistant' }); return { stage: 'done', by: 'parakeet', lang: 'en', segs: R, second: R }; } };
  const q = new VideoQueue({ videos: V, log: () => {}, exec: () => null, settleMs: 1, freeGb: () => (o.free === undefined ? 9 : o.free), away: () => !!o.away, ...(o.disk === undefined ? {} : { diskGb: () => o.disk }) });
  q.call = async (m, b, query) => { if (m === 'PUT') { sent.push(b); return { ok: true }; } return { ok: true, doc: /[?&]id=/.test(query) ? { video: { id: 'abcdefghi_1', seconds: 30, how: 'captions', auto: false }, lines: L } : { queue: [], better: o.better !== false, work: o.work || null, videos: [{ id: 'abcdefghi_1', lang: 'en-US', check: { level: 1, tries: 0, at: 1 } }] } }; };
  return { q, sent, heavy };
};
test('the check fetches the model, takes the memory for itself, tells where it is and gives the memory back', async () => {
  const x = line(); await x.q.look(); assert.deepEqual(x.heavy, [true, false]);
  assert.deepEqual(x.sent.map((b) => (b.at ? b.at.stage + (b.at.why ? ':' + b.at.why : '') : Object.keys(b)[0])), ['fetching', 'listening', 'waiting:assistant', 'check']); assert.equal(x.sent.at(-1).check.second, 'Parakeet and Whisper base');
});
test('without his yes, without memory, while the assistant answers or another computer is at it, nothing is listened to', async () => {
  const y = line({ free: 1.3, away: true }); await y.q.look(); assert.ok(y.sent.some((b) => b.check), 'while he is away less has to be free');
  for (const [o, why] of [[{ better: false }, null], [{ free: 1.3 }, 'memory'], [{ free: 1, away: true }, 'memory'], [{ free: 1 }, 'memory'], [{ room: 'assistant' }, 'assistant'], [{ disk: 1 }, 'disk'], [{ broken: true }, 'download'], [{ work: { pc: 'other', stage: 'listening', at: Date.now() } }, null]]) {
    const x = line(o); await x.q.look(); assert.ok(!x.sent.some((b) => b.check), JSON.stringify(o)); assert.equal((x.sent.filter((b) => b.at && b.at.stage === 'waiting').at(-1) || { at: {} }).at.why || null, why); assert.notEqual(x.heavy.at(-1), true);
  }
});
