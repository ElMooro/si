// jh-earnings-calls.js: the "Earnings calls: listen live" section on earnings.html and earnings-season.html
// (Khalid, 2026-12-16: "Do we have a way to listening to earnings call live? If we do add to the engine earnings").
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const ROOT = path.join(__dirname, '..');
const SRC = fs.readFileSync(path.join(ROOT, 'jh-earnings-calls.js'), 'utf8');

function run(doc) {
  const attrs = {};
  const host = { innerHTML: '', setAttribute: (k, v) => { attrs[k] = v; }, getAttribute: k => attrs[k], addEventListener(_, f) { host.click = f; } };
  const ctx = {
    document: { getElementById: id => (id === 'ecl' ? host : null), head: { appendChild() {} }, createElement: () => ({}) },
    fetch: () => Promise.resolve({ ok: true, json: () => Promise.resolve(doc) }),
    setInterval() {}, Intl, Date, Math, String, encodeURIComponent, Promise, JSON,
  };
  ctx.window = ctx;
  vm.createContext(ctx);
  vm.runInContext(SRC, ctx);
  return new Promise(r => setTimeout(() => r({ host, attrs, ctx }), 20));
}

const iso = ms => new Date(Date.now() + ms).toISOString().replace(/\.\d+Z$/, 'Z');
const day = ms => new Date(Date.now() + ms).toLocaleDateString('en-CA', { timeZone: 'America/Chicago' });
const H = 3600e3;
const DOC = {
  generated_at: iso(-H), live_minutes: 75,
  calls: [
    { t: 'BIG', name: 'Big Co', sp500: false, mcap_b: 900, date: day(2 * H), session: 'amc', start_utc: iso(2 * H), basis: 'release', webcast_url: 'https://investors.big.com' },
    { t: 'MU', name: 'Micron', sp500: true, mcap_b: 875, date: day(0), session: 'amc', start_utc: iso(-20 * 60e3), basis: 'release', webcast_url: 'https://investors.micron.com', sec_url: 'https://www.sec.gov/Archives/x.htm' },
    { t: 'ACN', name: 'Accenture', sp500: true, mcap_b: 150, date: day(3 * H), session: 'bmo', start_utc: iso(3 * H), basis: 'last_quarter', webcast_url: 'javascript:alert(1)' },
    { t: 'OLD', name: 'Old', sp500: true, mcap_b: 50, date: day(-2 * 24 * H), session: 'bmo', start_utc: iso(-2 * 24 * H), basis: 'release', webcast_url: 'https://ir.old.com', transcript_url: 'https://www.fool.com/earnings/call-transcripts/x/' },
  ],
};

test('pages mount the section and load the module', () => {
  for (const f of ['earnings.html', 'earnings-season.html']) {
    const h = fs.readFileSync(path.join(ROOT, f), 'utf8');
    assert.match(h, /<div id="ecl" data-jh-own-order><\/div>/, f);
    assert.match(h, /<script src="\/jh-earnings-calls\.js\?v=\d+"><\/script>/, f);
  }
});

test('a live call comes first with a Listen live button; S&P 500 before others; bad links dropped', async () => {
  const { host, attrs } = await run(DOC);
  assert.strictEqual(attrs['data-ecl-ready'], '1');
  // the "Next 2 weeks" view, so the test does not depend on the hour it runs at
  host.click({ target: { closest: () => ({ getAttribute: k => (k === 'data-ecl-view' ? 'all' : null) }) } });
  const order = [...host.innerHTML.matchAll(/data-ecl-t="([A-Z]+)" data-ecl-status="(\w+)"/g)].map(m => m[1] + ':' + m[2]);
  assert.deepStrictEqual(order.slice(0, 3), ['MU:live', 'ACN:up', 'BIG:up'], order.join(' '));
  assert.match(host.innerHTML, /data-ecl-live="MU"/);
  assert.match(host.innerHTML, /class="ecl-btn live"[^>]*href="https:\/\/investors\.micron\.com"/);
  assert.ok(!/javascript:/.test(host.innerHTML), 'unsafe link kept');
  assert.match(host.innerHTML, /expected, from last quarter/);
  assert.match(host.innerHTML, / CT</);
});

test('status follows the clock', async () => {
  const { ctx } = await run(DOC);
  const s = ctx.jhEarningsCalls.status;
  const now = new Date();
  assert.strictEqual(s({ start_utc: iso(-10 * 60e3) }, now).k, 'live');
  assert.strictEqual(s({ start_utc: iso(-80 * 60e3) }, now).k, 'ended');
  assert.strictEqual(s({ start_utc: iso(30 * 60e3) }, now).k, 'soon');
  assert.strictEqual(s({ start_utc: iso(5 * H) }, now).k, 'up');
  assert.strictEqual(s({ start_utc: null, date: day(24 * H) }, now).k, 'unk');
});
