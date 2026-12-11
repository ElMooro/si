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
  for (const it of s.items.filter((x) => x.startsWith('page:'))) {
    const f = it.slice(6).split('|')[0].replace(/^\//, '');
    assert.ok(fs.existsSync(path.join(ROOT, f.endsWith('/') ? f + 'index.html' : f)), f);
  }
});
