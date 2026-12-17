'use strict';
// Khalid, 2026-12-11: "you should add all heatmaps to the left bar".
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');

const ROOT = path.join(__dirname, '..', '..');
const reg = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'registry.json'), 'utf8'));

test('the menu has a Heatmaps section with every heatmap page', () => {
  const s = reg.sections.find((x) => x.id === 'heatmaps');
  assert.ok(s && s.icon === 'heat');
  for (const it of ['desk:heat|Universe heatmap', 'page:/market-map.html|S&P 500 market map', 'page:/heatmap.html|Industry heatmap', 'desk:globalmacro|Global macro heatmap', 'desk:riskmap|Risk map', 'desk:corr|Correlation heatmap'])
    assert.ok(s.items.includes(it), it);
  // Khalid, 2026-12-16: smart money heat maps (crowding, risk on/off, buying, selling, accumulating) on the ETF holdings desk.
  assert.ok(s.items.includes('page:/etf-holdings-desk.html|Smart money heat maps: crowding, risk on/off, buying and selling'));
  // Khalid, 2026-12-17: his own heat map of picks sits first in the group.
  assert.strictEqual(s.items[0], 'page:/my-heatmap.html|My heat map: your picks, strongest first');
  for (const it of s.items.filter((x) => x.startsWith('page:'))) {
    const f = it.slice(6).split('|')[0].replace(/^\//, '');
    assert.ok(fs.existsSync(path.join(ROOT, f.endsWith('/') ? f + 'index.html' : f)), f);
  }
});

// Khalid, 2026-12-15: chart-pro as a second chart, "almost like a tool"; chart.html stays the main chart (home).
test('Chart tools has the second chart, and the main chart is still chart.html', () => {
  const s = reg.sections.find((x) => x.id === 'tools');
  assert.ok(s && s.items.includes('page:/chart-pro.html|Second chart (chart-pro)'));
  assert.ok(fs.existsSync(path.join(ROOT, 'chart-pro.html')));
  assert.strictEqual(reg.home, '/chart.html');
});
