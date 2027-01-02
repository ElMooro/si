'use strict';
// This computer, known without a sign-in (Khalid, 2026-12-25: "The desktop app shouldnt have no sign in").
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const { Link, putSession, WAIT_MS, QUIET_MS, RENEW_MS } = require('../src/main/link');
const read = (f) => fs.readFileSync(path.join(__dirname, '../src', f), 'utf8');

function make(answers) {
  const asked = [], waits = [], got = { shown: 0, states: [], sessions: [], linked: 0 };
  const l = new Link({ name: 'PC', post: async (p, b) => { asked.push([p, b]); const a = answers.length > 1 ? answers.shift() : answers[0]; if (a instanceof Error) throw a; return { status: 200, body: a }; },
    show: () => { got.shown++; }, state: (s) => got.states.push({ ...s }), session: async (s) => got.sessions.push(s), linked: () => got.linked++, later: (_f, ms) => { waits.push(ms); return 0; }, cancel: () => {} });
  return { l, asked, waits, got };
}
test('not allowed yet: the number is shown once and asked about again soon; allowed: the window goes and nothing is asked for half a day', async () => {
  const { l, asked, waits, got } = make([{ linked: false, number: '123456' }, { linked: false, number: '123456' }, { linked: true, session: { access_token: 'a' } }]);
  await l.start(); assert.equal(got.shown, 1); assert.equal(got.states[0].number, '123456'); assert.equal(waits.at(-1), WAIT_MS);
  l.pageWithout();                                                      // a page came up with no sign-in while it waits
  await l.look(); assert.equal(got.shown, 1, 'the window is not opened again by itself');
  await l.look();
  assert.deepEqual(asked.map((a) => a[1].session), [false, true, true]); assert.equal(asked[0][0], '/_door/link/open'); assert.equal(asked[0][1].name, 'PC');
  assert.equal(got.linked, 1); assert.equal(got.sessions[0].access_token, 'a'); assert.equal(waits.at(-1), RENEW_MS); assert.equal(got.states.at(-1).linked, true);
});
test('"Later" leaves him alone; a page that needs the owner brings the number back', async () => {
  const { l, waits, got } = make([{ linked: false, number: '1' }]);
  await l.start(); l.closed(); await l.look(); assert.equal(waits.at(-1), QUIET_MS); assert.equal(got.shown, 1);
  await l.ask(); assert.equal(got.shown, 2); assert.equal(waits.at(-1), WAIT_MS);
});
test('allowed long ago: no window, and one sign-in for a page that has none, not one per page', async () => {
  const { l, asked, got } = make([{ linked: true }, { linked: true, session: { access_token: 'b' } }]);
  await l.start(); assert.equal(got.shown, 0); assert.equal(got.linked, 0, 'no notice on every start');
  await l.pageWithout(); assert.equal(got.sessions.length, 1); assert.equal(l.pageWithout(), null); assert.equal(asked.length, 2);
});
test('no answer is not a refusal: nothing is shown and it asks again', async () => {
  const { l, got, waits } = make([new Error('offline'), { linked: true }]);
  await l.start(); assert.equal(got.shown, 0); assert.ok(waits.at(-1) <= 60000); await l.look(); assert.equal(got.shown, 0);
});
test('a sign-in the page already holds is left alone', () => {
  const m = new Map(), localStorage = { getItem: (k) => (m.has(k) ? m.get(k) : null), setItem: (k, v) => m.set(k, v) }, run = (c) => new Function('localStorage', 'return ' + c)(localStorage);
  assert.equal(run(putSession('k', { access_token: 'a"</script>', n: 1 })), true); assert.equal(JSON.parse(m.get('k')).access_token, 'a"</script>');
  assert.equal(run(putSession('k', { access_token: 'b' })), false); assert.equal(JSON.parse(m.get('k')).access_token, 'a"</script>');
});
test('the bridge gives pages no key and no sign-in, and test runs never start it by themselves', () => {
  const page = read('preload/page.js'), main = read('main/main.js');
  assert.match(page, /link: \(\) => ipcRenderer\.send\('page:link'\)/); assert.doesNotMatch(page, /X-JH-App|access_token|sendSync/);
  assert.match(main, /JH_E2E !== '1' \|\| process\.env\.JH_E2E_LINK === '1'\) startLink\(\)/); assert.doesNotMatch(read('renderer/link.html'), /src="http|script-src [^;"]*unsafe/);
});
test('a page that lost its sign-in on an allowed computer gets a new one, also when the first try brings none', async () => {
  const { l, asked, waits, got } = make([{ linked: true }, { linked: true, session: null }, { linked: true, session: { access_token: 'c' } }]);
  await l.start(); await l.ask(); assert.equal(got.shown, 0, 'no number is shown again'); assert.equal(got.sessions.length, 0); assert.equal(waits.at(-1), WAIT_MS, 'soon again, by itself');
  await l.look(); assert.equal(got.sessions[0].access_token, 'c'); assert.deepEqual(asked.map((a) => a[1].session), [false, true, true]); assert.equal(waits.at(-1), RENEW_MS);
});
test('an old sign-in that has run out is replaced', () => {
  const m = new Map([['k', JSON.stringify({ access_token: 'old', expires_at: 5 })]]), localStorage = { getItem: (k) => m.get(k) || null, setItem: (k, v) => m.set(k, v) };
  assert.equal(new Function('localStorage', 'return ' + putSession('k', { access_token: 'new' }))(localStorage), true); assert.equal(JSON.parse(m.get('k')).access_token, 'new');
});
test('the window says Connected, and a new version starts without old kept copies of the pages', () => {
  assert.match(read('renderer/link.js'), /'Connected'/); assert.match(read('main/main.js'), /cleanFor[\s\S]{0,200}serviceworkers/); assert.match(read('main/main.js'), /onSignIn: \(\) => \{ if \(link\) link\.ask\(\); \}/);
});
