'use strict';
// Pages folded into Institutional money: their files stay, their addresses, links and list entries lead to the new place.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('fs'), os = require('os'), path = require('path');
const { execFileSync } = require('node:child_process');
const ROOT = path.join(__dirname, '..'), read = f => fs.readFileSync(path.join(ROOT, f), 'utf8');
const { pages, home } = JSON.parse(read('config/folded-pages.json'));
const desk = read('jh-institutional-money.js') + read('jh-institutional-money-more.js') + read('jh-institutional-money-fold.js');

test('every folded page still has its file and leads to a tab that exists', () => {
  assert.ok(Object.keys(pages).length >= 20);
  for (const [old, to] of Object.entries(pages)) {
    assert.ok(fs.existsSync(path.join(ROOT, old)), old + ' keeps its file');
    const [page, tab] = to.split('?tab=');
    assert.equal(page, home);
    assert.ok(desk.includes('id: "' + tab + '"') || desk.includes('["' + tab + '", "'), old + ' -> ' + tab);
  }
});

test('the build step forwards, relinks and unlists, and leaves everything else as it was', () => {
  const site = fs.mkdtempSync(path.join(os.tmpdir(), 'fold-'));
  try {
    for (const old of [...Object.keys(pages), 'institutional-money.html', 'sidebar.js', 'directory.html', 'site-catalog.json', 'brief.html', '13f.html', 'jh-chart-tvrail.js']) {
      fs.mkdirSync(path.dirname(path.join(site, old)), { recursive: true });
      fs.copyFileSync(path.join(ROOT, old), path.join(site, old));
    }
    fs.writeFileSync(path.join(site, 'x.js'), 'var a="<a href=\\"/whales.html\\">w</a>",k={"/whales.html":1},b=\'<a href="insider/index.html">\',c=\'<a href="/insider/">\',d=\'<a href="/ici-flows.html">\';');
    execFileSync('python3', [path.join(ROOT, 'scripts/fold_pages.py'), site]);
    const out = f => fs.readFileSync(path.join(site, f), 'utf8');
    assert.equal(out('x.js'), 'var a="<a href=\\"/institutional-money.html?tab=whales\\">w</a>",k={"/whales.html":1},b=\'<a href="insider/index.html">\',c=\'<a href="/institutional-money.html?tab=insiders">\',d=\'<a href="/ici-flows.html">\';');
    for (const [old, to] of Object.entries(pages)) {
      const page = out(old), script = page.match(/<script>([\s\S]*?)<\/script>/)[1];
      const go = (search, hash) => { let went; new Function('location', 'URLSearchParams', script)({ search, hash, replace: u => { went = u; } }, URLSearchParams); return went; };
      assert.equal(go('', ''), to);
      assert.equal(go('?ticker=nvda', ''), to + '&t=NVDA');
      assert.equal(go('', '#t=AAPL'), to + '&t=AAPL');
      assert.equal(go('?t=%22%3E%3Cscript', '#buys'), to, 'only a ticker is carried over');
      assert.ok(page.includes('content="noindex"') && page.length < 1500, old);
    }
    const side = out('sidebar.js'), book = out('directory.html'), cat = JSON.parse(out('site-catalog.json')).map(r => r.u);
    for (const old of Object.keys(pages)) {
      assert.ok(!side.includes('"' + old + '"'), 'side bar: ' + old);
      assert.ok(!book.includes('href="/' + old + '"'), 'directory: ' + old);
      assert.ok(!cat.includes('/' + old), 'catalogue: ' + old);
    }
    assert.ok(side.includes('"institutional-money.html"') && book.includes('href="' + home + '"') && cat.includes(home));
    assert.ok(out('jh-chart-tvrail.js').includes('dark: ["Dark pool / ATS", "/institutional-money.html?tab=dark"]'), 'the chart\'s buttons open the new place');
    assert.doesNotThrow(() => new Function(side));
    for (const f of ['brief.html', '13f.html']) assert.ok(!Object.keys(pages).some(old => new RegExp('href="/?' + old.replace('.', '\\.') + '"').test(out(f))), f);
  } finally { fs.rmSync(site, { recursive: true, force: true }); }
});

test('the drawer list leaves folded pages out and keeps their names for stars', () => {
  const gen = read('scripts/gen_nav_manifest.py'), drawer = read('jh-nav-drawer.js');
  assert.ok(gen.includes('folded-pages.json') && gen.includes('"folded": folded'));
  assert.ok(drawer.includes('(m.folded || []).forEach(function (p) { titleByHref[p.href] = p.title; });'));
  const flow = read('.github/workflows/pages.yml');
  assert.ok(flow.indexOf('fold_pages.py _site') > flow.indexOf('Assemble lean site artifact') && flow.indexOf('fold_pages.py _site') < flow.indexOf('build_workspaces.py _site'));
});
