import test from 'node:test';
import assert from 'node:assert';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { buildIndex, parseDeskMeta, parseDeskButtons } from '../scripts/build-index.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, '..', '..');
const read = (f) => fs.readFileSync(path.join(root, f), 'utf8');

function realIndex() {
  return buildIndex({
    registry: JSON.parse(read('desktop/registry.json')),
    tvrailSrc: read('jh-chart-tvrail.js'),
    chartEngineSrc: read('jh-chart-engine.js'),
    navManifest: JSON.parse(read('nav-manifest.json')),
    engineManifest: JSON.parse(read('engine-manifest.json')),
    wiring: JSON.parse(read('data/engine-wiring.json')),
    pageExists: (href) => fs.existsSync(path.join(root, href.replace(/^\//, '').split('?')[0])),
    now: '2026-12-10T00:00:00.000Z',
    commit: 'test',
  });
}

test('the real repo builds a clean index', () => {
  const ix = realIndex();
  const errors = ix.problems.filter(p => p.level === 'error');
  assert.deepEqual(errors, []);
  assert.ok(ix.desks.length >= 70, 'chart desks: ' + ix.desks.length);
  assert.ok(ix.pages.length >= 500, 'pages: ' + ix.pages.length);
  assert.ok(ix.engines.length >= 900, 'engines: ' + ix.engines.length);
  assert.equal(ix.home.href, '/chart.html');
});

test('every chart desk is reachable from the menu', () => {
  const ix = realIndex();
  const inMenu = new Set();
  for (const s of ix.sections) for (const it of s.items) if (it.type === 'desk') inMenu.add(it.key);
  for (const d of ix.desks) assert.ok(inMenu.has(d.key), 'desk not in menu: ' + d.key);
});

test('a new chart desk shows up by itself under More chart desks', () => {
  const tv = read('jh-chart-tvrail.js').replace('var meta = {', 'var meta = {\n  brandnew:["Brand New Desk","/brand-new.html"],');
  const ix = buildIndex({
    registry: JSON.parse(read('desktop/registry.json')), tvrailSrc: tv, chartEngineSrc: read('jh-chart-engine.js'),
    navManifest: JSON.parse(read('nav-manifest.json')), engineManifest: { engines: [] }, wiring: {},
    pageExists: () => true, now: '2026-12-10T00:00:00.000Z', commit: 't',
  });
  const more = ix.sections.find(s => s.auto);
  assert.ok(more && more.items.some(i => i.key === 'brandnew'), 'auto section missing new desk');
});

test('desk parsing handles quoted keys and buttons', () => {
  const meta = parseDeskMeta('window.jhOpenWorkspace = function(kind){ var meta = {\n macro:["Macro · Economic","/m.html"], \n "13f":["13F","/13f.html"] };\n var pair = 1; }');
  assert.equal(meta.find(d => d.key === '13f').href, '/13f.html');
  assert.equal(meta.find(d => d.key === 'macro').title, 'Macro');
  assert.equal(meta.find(d => d.key === 'macro').subtitle, 'Economic');
  const b = parseDeskButtons(`<button class='wsico wsdesk' id=btn-rsch title='Research'><span class=g>R</span><span class=l>Research</span></button>
  var brsch=document.getElementById("btn-rsch"); if(brsch) brsch.onclick=function(){ window.jhDeskSymbol=active; if(window.jhOpenWorkspace) window.jhOpenWorkspace("research"); };`);
  assert.equal(b.get('research').button, 'btn-rsch');
});
