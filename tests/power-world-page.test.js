'use strict';
// World electricity and electric cars (jh-power-world.js on power-world.html), from justhodl-power-world (Ember, CC BY 4.0).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const P = require(path.join(R, 'jh-power-world.js'));
const PAGE = fs.readFileSync(path.join(R, 'power-world.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const DOC = {
  countries: [['World', '', '', '2026-10', 31926.4, 31926.4, 3.2, 44.0, 32.3, 20.9, 8.7, 19.4, 2.0, -1.0, 464, 0],
              ['United States', 'USA', 'North America', '2026-11', 4633.4, 4644.4, 2.9, 44.2, 14.9, 40.3, 17.0, 20.4, 1.7, -1.4, 373, 1]],
  ev: [['World', '', '2026-11', 33.9, 21991822, 27.3, 2.3, 4.8, 71.1, 80574984, -4.1, 94845973, 550674.7],
       ['China', 'CHN', '2026-11', 72.6, 11450795, 60.4, 7.4, -10.4, 67.1, 18959139, -21.4, 54151950, 319276.5]],
};

test('tiles: world electricity, demand, clean and coal shares, US demand and the electric car share', () => {
  const t = P.tiles(DOC);
  assert.match(t, /World electricity, 12 months to 2026-10/); assert.match(t, /31,926/); assert.match(t, /\+3\.2%/); assert.match(t, /44\.0%/);
  assert.match(t, /-1\.0 pts/); assert.match(t, /\+2\.9%/); assert.match(t, /27\.3%/);
});

test('country table: world first as the benchmark, a press opens the country; coal up reads red', () => {
  const h = P.countriesHtml(DOC);
  assert.ok(h.indexOf("data-pw-a='World' class='bench'") < h.indexOf("data-pw-a='United States'"));
  assert.match(h, /<span class='up'>-1\.4 pts<\/span>/);      // less coal is good
  assert.equal(P.slug('Taiwan (China)'), 'taiwan-china');
});

test('car table: tracked total first, millions and thousands written short', () => {
  const h = P.evHtml(DOC);
  assert.ok(h.indexOf('All tracked countries') < h.indexOf('China'));
  assert.match(h, /21\.99M/); assert.match(h, /<span class='up'>\+7\.4 pts<\/span>/);
});

test('fuel bars, year table with the change on a year, and lines', () => {
  const s = P.mixSvg([[2000, 5000, 3000], [2001, 5100, 3100]], ['Coal', 'Gas']);
  assert.equal((s.match(/data-pw-y=/g) || []).length, 4);
  const y = P.yearsHtml([[2000, 100, 100, 40, 20, 10, 10, 5, 5, 30, 500, 1, 2, 30], [2001, 110, 110, 38, 20, 10, 10, 6, 7, 33, 480, 2, 3, 29]], 'x');
  assert.ok(y.indexOf('>2001<') < y.indexOf('>2000<'));
  assert.match(y, /\+10\.0%/); assert.match(y, /<span class='up'>-2\.0<\/span>/);
  assert.match(P.lines([['2020-01', 10, 20], ['2020-02', 11, 21]], [[1, 'A', '#fff'], [2, 'B', '#000']], 500, 200, '%'), /data-pw-line='A'/);
  assert.match(P.lines([['2020-01', null]], [[1, 'A', '#fff']], 500, 200, '%'), /Too few/);
});

test('the page and GO commands are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-power-world">/);
  for (const id of ['s-world', 's-countries', 's-country', 's-cars', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /CC BY 4\.0/);
  assert.ok(PAGE.indexOf('jh-power-world.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(GO, /id: "POWW"[^\n]*href: "\/power-world\.html"/);
  assert.match(GO, /id: "EVS"[^\n]*href: "\/power-world\.html#s-cars"/);
});
