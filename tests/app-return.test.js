'use strict';
// The page that ends the phone app's sign-in: one line, one button, and nothing else of the site.
const test = require('node:test'), assert = require('node:assert'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm'), crypto = require('node:crypto');
const html = fs.readFileSync(path.join(__dirname, '..', 'app-return.html'), 'utf8'), js = /<script>([\s\S]*?)<\/script>/.exec(html)[1];

function visit(url, { touch = 5, state = null } = {}) {
  const u = new URL(url), go = { href: '#' }, w = { textContent: 'One tap finishes your sign-in.' }, seen = {};
  const location = { search: u.search, hash: u.hash, pathname: u.pathname, set href(v) { seen.jump = v; } };
  const history = { state, replaceState(s, _, p) { this.state = s; seen.shown = p; } };
  vm.runInNewContext(js, { URLSearchParams, location, history, navigator: { maxTouchPoints: touch, userAgent: 'Mozilla/5.0 (X11; Linux x86_64) Chrome/140' }, document: { getElementById: (i) => (i === 'go' ? go : w) } });
  return { go: go.href, say: w.textContent, ...seen, state: history.state };
}
const PAGE = 'https://justhodl.ai/app-return.html';

test('only this page\'s own script may run on it', () => {
  const h = crypto.createHash('sha256').update(js).digest('base64');
  assert.ok(html.includes(`script-src 'sha256-${h}'`), `the script changed: its fingerprint is now sha256-${h}`);
  assert.ok(html.includes("default-src 'none'"));
  assert.ok(html.indexOf('Content-Security-Policy') < html.indexOf('<title>') && !/<script[^>]+src=/.test(html) && !/<link/.test(html));
});
test('a phone that says it is a computer still gets the button with the code, and the app is tried at once', () => {
  const r = visit(PAGE + '?code=abc-123');
  assert.equal(r.go, 'intent://signin?code=abc-123#Intent;scheme=ai.justhodl.app;package=ai.justhodl.app;end');
  assert.equal(r.jump, r.go);
  assert.equal(r.shown, '/app-return.html', 'the code leaves the address bar');
  assert.equal(visit(PAGE, { state: r.state }).go, r.go, 'and is still there when the page is loaded again');
});
test('the button is there in every other case too', () => {
  const none = visit(PAGE), bad = visit(PAGE + '#error=access_denied&error_description=No'), pc = visit(PAGE + '?code=x', { touch: 0 });
  for (const r of [none, bad, pc]) { assert.ok(r.go.startsWith('intent://signin')); assert.equal(r.jump, undefined); }
  assert.match(none.say, /press Sign in/); assert.match(bad.say, /try again/); assert.match(pc.say, /on the phone/);
  assert.ok(bad.go.includes('error=access_denied'));
});
test('his yes to YouTube goes back to the app that asked: the phone, or the Windows app', () => {
  const ph = visit(PAGE + '?for=youtube&code=abc-123'); assert.equal(ph.go, 'intent://signin?for=youtube&code=abc-123#Intent;scheme=ai.justhodl.app;package=ai.justhodl.app;end'); assert.equal(ph.jump, ph.go); assert.equal(visit(PAGE, { state: ph.state }).go, ph.go);
  const pc = visit(PAGE + '?for=youtube-pc&code=abc-123', { touch: 0 }); assert.equal(pc.go, 'justhodl://youtube?code=abc-123'); assert.equal(pc.jump, pc.go); assert.equal(pc.shown, '/app-return.html'); assert.match(pc.say, /connected/);
  assert.match(visit(PAGE + '?for=youtube-pc#error=access_denied', { touch: 0 }).say, /Nothing was connected/);
});
