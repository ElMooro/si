'use strict';
// 00s.co, the second address of the site (Khalid, 2026-12-25: "Yes, use 00s.co").
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const DIR = path.join(__dirname, '../cloudflare/workers/justhodl-second-address'), ROOT = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(DIR, f), 'utf8');
const asData = (s) => 'data:text/javascript;base64,' + Buffer.from(s).toString('base64');
const load = () => import(asData(read('src/index.js').replace("'./shim.js'", `'${asData(read('src/shim.js'))}'`)));
const HERE = 'https://00s.co', HOME = 'https://justhodl.ai';

// Enough of Cloudflare's rewriter for these tests: tells which selector got which attribute change.
globalThis.HTMLRewriter = class {
  constructor() { this.h = []; }
  on(sel, handler) { this.h.push([sel, handler]); return this; }
  transform(r) {
    const run = async () => {
      let html = await r.text();
      for (const [sel, handler] of this.h) for (const one of sel.split(',')) {
        const m = /^\s*(\w+)(?:\[(\w+)\])?\s*$/.exec(one);
        html = html.replace(new RegExp(`<${m[1]}(\\s[^>]*)?>`, 'g'), (tag, attrs = '') => {
          if (m[2] && !new RegExp(`\\s${m[2]}="`).test(attrs)) return tag;
          let put = '';
          handler.element({ prepend: (t) => { put = t; }, getAttribute: (n) => (new RegExp(`\\s${n}="([^"]*)"`).exec(attrs) || [])[1] ?? null, setAttribute: (n, v) => { attrs = attrs.replace(new RegExp(`(\\s${n}=")[^"]*`), '$1' + v); } });
          return `<${m[1]}${attrs}>${put}`;
        });
      }
      return html;
    };
    return new Response(new ReadableStream({ async start(c) { c.enqueue(new TextEncoder().encode(await run())); c.close(); } }), r);
  }
};
function world(t, answer) {
  const asked = [], real = globalThis.fetch;
  globalThis.fetch = async (request, init) => { asked.push({ request, init }); return answer(request); };
  t.after(() => { globalThis.fetch = real; });
  return asked;
}
const PAGE = '<html><head><title>x</title><link rel="canonical" href="https://justhodl.ai/a.html"></head><body><a href="https://justhodl.ai/b.html?x=1#k">b</a><a href="https://justhodl.ai">h</a><a href="https://api.justhodl.ai/x">api</a><a href="https://justhodl.ai.evil.example/">e</a><script src="https://justhodl.ai/c.js"></script></body></html>';
const html = () => new Response(PAGE, { headers: { 'Content-Type': 'text/html; charset=utf-8', ETag: 'W/"abc"', 'Last-Modified': 'x' } });
const nav = (p, h) => new Request(HERE + p, { headers: { Accept: 'text/html', ...h } });

test('a page is the first address\'s page, with the script in front and its links kept here', async (t) => {
  const asked = world(t, html), w = (await load()).default, r = await w.fetch(nav('/a.html?s=SPY')), body = await r.text();
  assert.equal(asked[0].request.url, HOME + '/a.html?s=SPY'); assert.equal(asked[0].init.cache, 'no-store', 'nothing is kept on this side');
  assert.match(body, /<head><script src="\/_two\/shim\.js"><\/script><title>/);
  assert.ok(body.includes('<a href="/b.html?x=1#k">') && body.includes('<a href="/">') && body.includes('<script src="/c.js">'));
  assert.ok(body.includes('href="https://justhodl.ai.evil.example/"'), 'another site with a like name is left alone');
  assert.ok(body.includes('<link rel="canonical" href="https://justhodl.ai/a.html">'), 'the first address stays the main one');
  assert.match(r.headers.get('X-Robots-Tag'), /noindex/); assert.equal(r.headers.get('ETag'), 'W/"abc-two1"'); assert.equal(r.headers.get('Last-Modified'), null);
});

test('a kept copy is confirmed only when it carries the script', async (t) => {
  const asked = world(t, () => new Response(null, { status: 304, headers: { ETag: 'W/"abc"' } })), w = (await load()).default;
  const r = await w.fetch(nav('/a.html', { 'If-None-Match': 'W/"abc-two1"' }));
  assert.equal(r.status, 304); assert.equal(asked[0].request.headers.get('If-None-Match'), 'W/"abc"'); assert.equal(r.headers.get('ETag'), 'W/"abc-two1"');
  await w.fetch(nav('/a.html', { 'If-None-Match': 'W/"abc"', 'If-Modified-Since': 'x' }));
  assert.equal(asked[1].request.headers.get('If-None-Match'), null); assert.equal(asked[1].request.headers.get('If-Modified-Since'), null);
});

test('data goes through as it is, both ways', async (t) => {
  const asked = world(t, async (q) => new Response('[' + q.method + ',' + (q.body ? await q.text() : '') + ']', { headers: { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': HOME } })), w = (await load()).default;
  const r = await w.fetch(new Request(HERE + '/data/x.json?t=1', { method: 'POST', body: '{"a":1}', headers: { Origin: HERE, Referer: HERE + '/p.html', Authorization: 'Bearer z', Range: 'bytes=0-9' } }));
  assert.equal(await r.text(), '[POST,{"a":1}]'); const h = asked[0].request.headers;
  assert.equal(h.get('Origin'), HOME); assert.equal(h.get('Referer'), HOME + '/p.html'); assert.equal(h.get('Authorization'), 'Bearer z'); assert.equal(h.get('Range'), 'bytes=0-9');
  assert.equal(r.headers.get('Access-Control-Allow-Origin'), HERE);
  await w.fetch(new Request(HERE + '/data/x.json', { headers: { Origin: 'https://evil.example' } }));
  assert.equal(asked[1].request.headers.get('Origin'), 'https://evil.example', 'another site is never said to be ours');
  await w.fetch(new Request(HERE + '/_two/a/agent/chart-data', { headers: { 'Sec-Fetch-Site': 'same-origin' } })); assert.equal(asked[2].request.headers.get('Origin'), HOME, 'our own page reading the API');
  await w.fetch(new Request(HERE + '/_two/a/agent/chart-data')); assert.equal(asked[3].request.headers.get('Origin'), null);
});

test('it is no way round the sign-in lock: it holds nothing and adds nothing', async (t) => {
  const asked = world(t, () => new Response(null, { status: 401 })), w = (await load()).default;
  for (const p of ['/', '/data/x.json', '/_door/p/data/x.json', '/_two/a/research', '/_two/e/zsgb72zf4ayw6ajw7phbyq6wzq0haobh/']) {
    const r = await w.fetch(new Request(HERE + p, { headers: { Accept: 'application/json', Cookie: 'c=1' } }), { ADMIN_TOKEN: 'must-not-be-used' });
    assert.equal(r.status, 401, p); const h = asked.at(-1).request.headers;
    for (const k of ['X-JH-Door', 'X-JH-Pass', 'X-JH-Service-Token', 'X-JH-App']) assert.equal(h.get(k), null, p + ' ' + k);
    assert.equal(h.get('Cookie'), 'c=1');
  }
  assert.doesNotMatch(read('src/index.js') + read('wrangler.toml'), /env\.|kv_namespaces|services\]\]|ADMIN_TOKEN|DOOR_/);
});

test('only our own API and the named engines are reached, never any other address', async (t) => {
  const asked = world(t, () => new Response('ok')), m = await load(), w = m.default;
  await w.fetch(new Request(HERE + '/_two/a/research?ticker=A')); assert.equal(asked[0].request.url, 'https://api.justhodl.ai/research?ticker=A');
  await w.fetch(new Request(HERE + '/_two/e/' + m.ENGINES[0] + '/x?y=1')); assert.equal(asked[1].request.url, `https://${m.ENGINES[0]}.lambda-url.us-east-1.on.aws/x?y=1`);
  for (const p of ['/_two/e/' + 'a'.repeat(32) + '/', '/_two/e/evil.example/', '/_two/x/', '/_two/']) assert.equal((await w.fetch(new Request(HERE + p))).status, 404, p);
  assert.equal(asked.length, 2);
  const at = (f) => m.target(new URL(HERE + '/api/warehouse?file=' + encodeURIComponent(f)));
  assert.equal(at('warm/a_b-c/US__SPY.json.gz'), HOME + '/data/warm/a_b-c/US__SPY.json.gz');
  for (const f of ['../auth.js', 'a/../../x', '//evil.example', '']) assert.ok(at(f).startsWith(HOME + '/api/warehouse?file='), f);
  const door = fs.readFileSync(path.join(DIR, '../justhodl-door/src/door-pass.js'), 'utf8');
  for (const e of m.ENGINES) assert.ok(door.includes(e), 'an engine the lock knows');
});

test('www, plain http and moves lead to 00s.co; search engines are kept away', async (t) => {
  world(t, () => new Response(null, { status: 301, headers: { Location: 'https://justhodl.ai/crypto/' } })); const w = (await load()).default;
  for (const u of ['https://www.00s.co/a?b=1', 'http://00s.co/a?b=1']) { const r = await w.fetch(new Request(u)); assert.equal(r.status, 301); assert.equal(r.headers.get('Location'), HERE + '/a?b=1'); }
  assert.equal((await w.fetch(nav('/crypto'))).headers.get('Location'), '/crypto/');
  assert.match(await (await w.fetch(new Request(HERE + '/robots.txt'))).text(), /Disallow: \/\n/);
});

async function shim() {
  const s = await (await (await load()).default.fetch(new Request(HERE + '/_two/shim.js'))).text(), calls = [];
  const win = { location: { origin: HERE, href: HERE + '/chart.html?s=SPY#x' }, fetch: async (u) => { calls.push(u); }, open: (u) => { calls.push(u); }, URL, Request: class {}, navigator: {}, document: { addEventListener() {} }, encodeURIComponent };
  win.window = win; vm.runInNewContext(s, win); return { win, calls };
}
test('the script sends the pages\' own calls through here and leaves other sites alone', async () => {
  const { win, calls } = await shim(), to = win.__jhSecond.to;
  assert.equal(to('https://justhodl.ai/data/a.json?t=1'), HERE + '/data/a.json?t=1'); assert.equal(to('https://www.justhodl.ai'), HERE + '/');
  assert.equal(to('//api.justhodl.ai/research?x=1'), HERE + '/_two/a/research?x=1');
  assert.equal(to('https://zsgb72zf4ayw6ajw7phbyq6wzq0haobh.lambda-url.us-east-1.on.aws/?a=1'), HERE + '/_two/e/zsgb72zf4ayw6ajw7phbyq6wzq0haobh/?a=1');
  for (const u of ['/data/a.json', 'https://justhodl.ai.evil.example/x', 'https://justhodl-data-proxy.raafouis.workers.dev/data/a.json', 'https://x.com/a?u=https://justhodl.ai/', '']) assert.equal(to(u), null, u);
  await win.fetch('https://justhodl.ai/data/a.json'); await win.fetch('/data/b.json'); assert.deepEqual(calls, [HERE + '/data/a.json', '/data/b.json']);
  assert.equal(win.JUSTHODL_WSS_FORCE, true);
});

test('a sign-in started here comes back here through the one address the sign-in service knows', async () => {
  const { win } = await shim(), back = win.__jhSecond.back();
  assert.equal(back, HOME + '/address-return.html?to=' + encodeURIComponent('/chart.html?s=SPY'));
  const page = fs.readFileSync(path.join(ROOT, 'address-return.html'), 'utf8'), js = /<script>([\s\S]*)<\/script>/.exec(page)[1];
  const land = (search, hash) => { let went; vm.runInNewContext(js, { location: { search, hash, pathname: '/address-return.html', replace: (u) => { went = u; } }, history: { replaceState() {} }, document: { getElementById: () => ({}) }, URL, URLSearchParams }); return went; };
  assert.equal(land(new URL(back).search, '#access_token=t&refresh_token=r'), HERE + '/chart.html?s=SPY#access_token=t&refresh_token=r');
  assert.equal(land('?to=%2F&code=abc', ''), HERE + '/?code=abc');
  for (const bad of ['//evil.example/', '/\\evil.example', 'https://evil.example/', '@evil.example', '/\t/evil.example', 'javascript:alert(1)']) assert.ok(land('?to=' + encodeURIComponent(bad), '#access_token=t').startsWith(HERE + '/'), bad);
  for (const f of ['auth.js', 'jh-landing.js']) { const s = fs.readFileSync(path.join(ROOT, f), 'utf8'); assert.match(s, /__jhSecond\.back\(/); assert.doesNotMatch(s, /[rR]edirectTo: window\.location|redirect_to=" \+ encodeURIComponent\(home\(\)\)/); }
});
