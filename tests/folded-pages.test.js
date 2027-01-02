'use strict';
// Pages folded into a stronger page: their files stay, their addresses, links and list entries lead to the new place.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('fs'), os = require('os'), path = require('path');
const { execFileSync } = require('node:child_process');
const ROOT = path.join(__dirname, '..'), read = f => fs.readFileSync(path.join(ROOT, f), 'utf8');
const { pages, home } = JSON.parse(read('config/folded-pages.json')), book = JSON.parse(read('config/folded-parts.json'));
const E = require('../jh-engine-view.js');
const desk = read('jh-institutional-money.js') + read('jh-institutional-money-more.js') + read('jh-institutional-money-fold.js');

test('every folded page still has its file and leads to a tab that exists', () => {
  assert.ok(Object.keys(pages).length >= 20);
  for (const [old, to] of Object.entries(pages)) {
    assert.ok(fs.existsSync(path.join(ROOT, old)), old + ' keeps its file');
    const [page, tab] = to.split('?tab=');
    if (page !== home) {
      const [there, part] = to.split('?part=');
      assert.ok(fs.existsSync(path.join(ROOT, there)) && !pages[there.slice(1)], old + ' -> ' + there);
      if (part) assert.equal(part, part === 'more' ? book.more[there.slice(1)].id : book.parts[old].id, old);
      else assert.ok(!book.parts[old], old + ' has a part but leads to the top of the page');
      continue;
    }
    assert.ok(desk.includes('id: "' + tab + '"') || desk.includes('["' + tab + '", "'), old + ' -> ' + tab);
  }
});

test('every part says what it answers, has its picture, and names documents of its own', () => {
  assert.ok(Object.keys(book.parts).length >= 1);
  for (const [old, p] of Object.entries(book.parts)) {
    assert.ok(pages[old] && pages[old].endsWith('?part=' + p.id), old);
    assert.match(p.id, /^[a-z0-9-]+$/); assert.ok(p.name.length <= 40 && !/[\u2013\u2014_]/.test(p.name + p.asks), old + ': ' + p.name);
    assert.match(p.asks, /\?$/, old); assert.ok(E.PAGES[old], old + ' has a picture');
  }
  for (const p of [...Object.values(book.parts), ...Object.values(book.more), ...Object.values(book.new)]) for (const d of p.docs) assert.match(d[0], /^[a-zA-Z0-9_][\w./-]+\.json$/);
  for (const [home, p] of Object.entries(book.new)) { assert.ok(fs.existsSync(path.join(ROOT, home)) && E.PAGES[p.from], home); assert.match(p.asks, /\?$/); }
  for (const p of ['khalid.html', 'khalidrisk.html', 'index.html', 'chart.html']) assert.ok(!pages[p] && !Object.values(pages).some(t => t.split('?')[0] === '/' + p), p);
});

test('the build step forwards, relinks and unlists, and leaves everything else as it was', () => {
  const site = fs.mkdtempSync(path.join(os.tmpdir(), 'fold-'));
  try {
    for (const old of [...new Set([...Object.keys(pages), ...Object.values(pages).map(t => t.split('?')[0].slice(1))]), 'sidebar.js', 'directory.html', 'site-catalog.json', 'brief.html', '13f.html', 'jh-chart-tvrail.js', 'jh-chart-bbgo.js', 'jh-moved-pages.js', 'cmdk.js']) {
      fs.mkdirSync(path.dirname(path.join(site, old)), { recursive: true });
      fs.copyFileSync(path.join(ROOT, old), path.join(site, old));
    }
    fs.writeFileSync(path.join(site, 'x.js'), 'var a="<a href=\\"/whales.html\\">w</a>",k={"/whales.html":1},b=\'<a href="insider/index.html">\',c=\'<a href="/insider/">\',d=\'<a href="/13f.html">\';');
    execFileSync('python3', [path.join(ROOT, 'scripts/fold_pages.py'), site]);
    const out = f => fs.readFileSync(path.join(site, f), 'utf8');
    assert.equal(out('x.js'), 'var a="<a href=\\"/institutional-money.html?tab=whales\\">w</a>",k={"/whales.html":1},b=\'<a href="insider/index.html">\',c=\'<a href="/institutional-money.html?tab=insiders">\',d=\'<a href="/13f.html">\';');
    for (const [old, to] of Object.entries(pages)) {
      const page = out(old), script = page.match(/<script>([\s\S]*?)<\/script>/)[1];
      const go = (search, hash) => { let went; new Function('location', 'URLSearchParams', script)({ search, hash, replace: u => { went = u; } }, URLSearchParams); return went; };
      assert.equal(go('', ''), to);
      const and = to.includes('?') ? '&' : '?';
      assert.equal(go('?ticker=nvda', ''), to + and + 't=NVDA');
      assert.equal(go('', '#t=AAPL'), to + and + 't=AAPL');
      assert.equal(go('?t=%22%3E%3Cscript', '#buys'), to, 'only a ticker is carried over');
      assert.ok(page.includes('content="noindex"') && page.length < 1500, old);
    }
    const side = out('sidebar.js'), dir = out('directory.html'), cat = JSON.parse(out('site-catalog.json')).map(r => r.u);
    for (const old of Object.keys(pages)) {
      assert.ok(!side.includes('"' + old + '",') && !side.includes('"' + old + '"]'), 'side bar: ' + old);
      assert.ok(!dir.includes('href="/' + old + '"'), 'directory: ' + old);
      assert.ok(!cat.includes('/' + old), 'catalogue: ' + old);
    }
    assert.ok(side.includes('"institutional-money.html"') && dir.includes('href="' + home + '"') && cat.includes(home));
    assert.ok(out('jh-chart-tvrail.js').includes('dark: ["Dark pool / ATS", "/institutional-money.html?tab=dark"]'), 'the chart\'s buttons open the new place');
    assert.doesNotThrow(() => new Function(side));
    for (const f of ['jh-chart-bbgo.js', 'jh-chart-tvrail.js', 'cmdk.js', 'jh-moved-pages.js']) {
      const text = out(f); assert.doesNotThrow(() => new Function(text), f);
      for (const old of Object.keys(pages)) assert.ok(!new RegExp('["\']/' + old.replace('.', '\\.') + '["\'](?!\\s*[:+])').test(text), f + ' still opens ' + old);
    }
    execFileSync('python3', [path.join(ROOT, 'scripts/fold_pages.py'), site, '--parts']);
    execFileSync('python3', [path.join(ROOT, 'scripts/fold_pages.py'), site, '--parts']);
    let n = 0;
    for (const to of new Set(Object.values(pages).map(t => t.split('?')[0].slice(1)))) {
      const page = out(to), tags = page.match(/<script type="application\/json" id="jh-folds">([\s\S]*?)<\/script>\n<script src="\/jh-fold.js" defer><\/script>/g) || [];
      const want = Object.keys(pages).filter(o => book.parts[o] && pages[o].startsWith('/' + to + '?')).length + (book.more[to] ? 1 : 0) + (book.new[to] ? 1 : 0);
      assert.equal(tags.length, want ? 1 : 0, to);
      if (want) { const d = JSON.parse(/id="jh-folds">([\s\S]*?)<\/script>/.exec(tags[0])[1]); assert.equal(d.parts.length, want, to); assert.equal(d.home, to); n += want; }
    }
    assert.equal(n, Object.keys(book.parts).length + Object.keys(book.more).length + Object.keys(book.new).length);
    for (const f of ['brief.html', '13f.html']) assert.ok(!Object.keys(pages).some(old => new RegExp('href="/?' + old.replace('.', '\\.') + '"').test(out(f))), f);
  } finally { fs.rmSync(site, { recursive: true, force: true }); }
});

test('the drawer list leaves folded pages out and keeps their names for stars', () => {
  const gen = read('scripts/gen_nav_manifest.py'), drawer = read('jh-nav-drawer.js');
  assert.ok(gen.includes('folded-pages.json') && gen.includes('"folded": folded'));
  assert.ok(drawer.includes('(m.folded || []).forEach(function (p) { titleByHref[p.href] = p.title; });'));
  const flow = read('.github/workflows/pages.yml');
  assert.ok(flow.indexOf('fold_pages.py _site --parts') > flow.indexOf('build_workspaces.py _site') && flow.indexOf('fold_pages.py _site --parts') < flow.indexOf('stamp_assets.py _site'), 'parts go on after the pages are built and before the files are stamped');
  assert.ok(flow.indexOf('fold_pages.py _site') > flow.indexOf('Assemble lean site artifact') && flow.indexOf('fold_pages.py _site') < flow.indexOf('build_workspaces.py _site'));
});
