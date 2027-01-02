// data.html lists every outside data provider, and the list completes itself (2026-12-25).
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('fs'), path = require('path'), os = require('os'), { execFileSync } = require('child_process');
const ROOT = path.join(__dirname, '..'), api = require('../jh-data-providers.js');
const site = fs.mkdtempSync(path.join(os.tmpdir(), 'jdp-'));
execFileSync('python3', [path.join(ROOT, 'scripts/data_providers/build.py'), site]);
const doc = JSON.parse(fs.readFileSync(path.join(site, 'data-providers.json'), 'utf8')), ids = new Set(doc.providers.map((p) => p.id));

test('the build lists banks, statistics offices, direct publishers and paid plans', () => {
  assert.ok(doc.total > 300); assert.equal(ids.size, doc.total);
  for (const id of ['fred', 'fed-board', 'bls', 'ecb', 'fmp', 'sharadar', 'nasdaq', 'finviz', 'sec', 'ns-norway', 'ns-japan', 'indeed', 'coinbase', 'blackrock']) assert.ok(ids.has(id), id);
  const shelves = new Set(doc.providers.flatMap((p) => p.shelves));
  for (const p of JSON.parse(fs.readFileSync(path.join(ROOT, 'aws/lambdas/justhodl-national-stats/source/ns_plans.json'), 'utf8')).publishers) assert.ok(shelves.has(p.slug), p.slug);
  assert.ok(doc.providers.find((p) => p.id === 'bls').direct > 250);
  assert.equal(doc.groups.reduce((a, g) => a + g.count, 0), doc.total);
});
test('names only: no figures, rows or keys of a provider', () => {
  for (const p of doc.providers) assert.deepEqual(Object.keys(p).sort(), ['access', 'direct', 'engines', 'gives', 'group', 'id', 'name', 'shelves', 'site']);
});
test('an address no line names is listed by itself', () => {
  const out = execFileSync('python3', ['-c', `
import sys, json, pathlib
sys.path.insert(0, ${JSON.stringify(path.join(ROOT, 'scripts/data_providers'))})
import build as b
real = b.addresses
def more(root=b.ROOT):
    d = real(root); d[("api.brand-new-source.org", "/v1")] = {"justhodl-x"}; d[("justhodl.ai", "/data")] = {"justhodl-x"}; return d
b.addresses = more
print(json.dumps([[r["id"], r["group"], r["engines"]] for r in b.build()["providers"] if r["group"] == "new"]))`]).toString();
  assert.ok(JSON.parse(out).some((r) => r[0] === 'site-brand-new-source-org' && r[2] === 1)); assert.ok(!/justhodl-ai/.test(out));
});
test('the page adds a store nobody described, keeps our own out, and finds by kind of data', () => {
  const list = { groups: [{ id: 'us', name: 'US', count: 1 }], own_shelves: ['risk'], providers: [{ id: 'bls', name: 'BLS', group: 'us', gives: 'Jobs', access: 'free', site: 'bls.gov', engines: 3, direct: 303, shelves: ['bls'] }] };
  const m = api.merge(list, { providers: [{ slug: 'bls', freshest_h: 5 }, { slug: 'risk' }, { slug: 'fresh-store', name: 'Fresh <b>' }] });
  assert.equal(m.total, 2); assert.equal(m.rows[0].age, 5); assert.equal(m.groups[1].id, 'new');
  assert.equal(api.find(m.rows, 'jobs')[0].id, 'bls'); assert.match(api.row(m.rows[0]), /3 engines · 303 FRED numbers straight from here · new data today/);
  assert.match(api.row(m.rows[1]), /Fresh &lt;b&gt;/); assert.equal(api.merge(list, null).total, 1);
});
test('data.html and the site build carry it', () => {
  const html = fs.readFileSync(path.join(ROOT, 'data.html'), 'utf8');
  assert.match(html, /<section id="jh-data-providers"/); assert.match(html, /jh-data-providers\.js/);
  assert.match(fs.readFileSync(path.join(ROOT, '.github/workflows/pages.yml'), 'utf8'), /python3 scripts\/data_providers\/build\.py _site/);
});
