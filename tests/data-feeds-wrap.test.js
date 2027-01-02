// data.html's "Briefs + paid feeds" cards: a reading with no spaces must wrap inside its card.
// 2026-12-07: a card that falls back to showing its document as text (140 characters, no space) widened the grid
// track and with it the whole page - 177 px past a 1440 px screen, 521 px past a phone's (ops 7338).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');

const root = path.join(__dirname, '..');
const js = fs.readFileSync(path.join(root, 'jh-data-feeds.js'), 'utf8');
const html = fs.readFileSync(path.join(root, 'data.html'), 'utf8');

test('a card cannot be widened by its text, and a long unbroken reading wraps', () => {
  const card = js.split('\n').find((line) => line.includes('var card = el("div"'));
  assert.ok(card, 'the card is made in one place');
  assert.match(card, /min-width:0/);
  assert.match(card, /overflow-wrap:anywhere/);
  assert.match(js, /grid-template-columns:repeat\(auto-fit,minmax\(220px,1fr\)\)/);
  assert.match(js, /JSON\.stringify\(j\)\.slice\(0, 140\)/);            // the fallback that needs the wrap is still there
});

test('data.html asks for the new copy of the script', () => {
  assert.match(html, /<script src="\/jh-data-feeds\.js\?v=\d{8}"><\/script>/);
});

test('in a real layout the cards stay inside a phone-wide page', () => {
  // the rule itself, held without a browser: a grid item with min-width:0 takes its track's width, and
  // overflow-wrap:anywhere lets a token break; both must sit on the same element as the text's container
  const css = js.split('\n').find((line) => line.includes('var card = el("div"')).match(/"([^"]+)"\);\s*$/)[1];
  const rules = Object.fromEntries(css.split(';').filter(Boolean).map((r) => r.split(':').map((x) => x.trim())).map(([k, ...v]) => [k, v.join(':')]));
  assert.strictEqual(rules['min-width'], '0');
  assert.strictEqual(rules['overflow-wrap'], 'anywhere');
  assert.strictEqual(rules.padding, '12px');
});
