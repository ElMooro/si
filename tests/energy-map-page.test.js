'use strict';
// Energy map (jh-energy-map.js on energy-map.html), from justhodl-energy-map (EIA-860M generators, Census state outline).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const E = require(path.join(R, 'jh-energy-map.js'));
const PAGE = fs.readFileSync(path.join(R, 'energy-map.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const FUELS = ['gas', 'coal', 'nuclear', 'wind', 'solar', 'hydro', 'battery', 'oil', 'biomass', 'geothermal', 'other'];
const COLORS = Object.fromEntries(FUELS.map((f, i) => [f, '#' + String(i).repeat(6)]));
const DOC = { period: '2026-10', generated_at: '2026-12-30T15:00:00+00:00', total_mw: 1300000, fuels: FUELS, colors: COLORS,
  by_fuel: { gas: 560000, coal: 170000, nuclear: 97000, wind: 160000, solar: 180000, battery: 40000 },
  added_12m: { solar: 30000, battery: 12000, gas: 4000 }, retiring_24m: { coal: 15000 }, planned_24m: { solar: 60000, wind: 8000 },
  outline: { w: 960, h: 600, paths: { TX: 'M1,1L50,1L50,50Z', WV: 'M600,200L620,200L620,220Z' } },
  points: [[300, 400, 5000, 'nuclear', 'South Texas', 'TX', '6251'], [610, 210, 800, 'coal', 'Old Coal', 'WV', '2'], [320, 420, 100, 'solar', 'Sunny', 'TX', '9']],
  history: [['2007-12', 990000, 400000, 330000, 100000, 20000, 1000, 78000, 0, 60000, 10000, 2000, 0], ['2008-12', 1000000, 400000, 330000, 100000, 25000, 1000, 78000, 0, 60000, 10000, 2000, 0], ['2025-12', 1280000, 560000, 175000, 97000, 155000, 160000, 80000, 35000, 30000, 15000, 4000, 0]],
  states: [['TX', 1200, 160000, { gas: 50, wind: 25, solar: 15, coal: 10 }, 'gas'], ['CA', 1700, 85000, { gas: 40, solar: 35, hydro: 15, battery: 10 }, 'gas']],
  top: [['Grand Coulee', 'WA', 'hydro', 6809, 33, null]], coverage: { plants: 12000, mapped: 9000 } };

test('tiles show capacity, gas share, what started and what retires', () => {
  const t = E.tiles(DOC);
  assert.match(t, /1300 GW/); assert.match(t, /43%/); assert.match(t, /46\.0 GW/); assert.match(t, /15\.0 GW/); assert.match(t, /68\.0 GW/);
  assert.doesNotMatch(E.tiles(Object.assign({}, DOC, { planned_24m: {} })), /Being built/);
});

test('the map draws every state and plant, and a fuel filter keeps only that fuel', () => {
  const s = E.mapSvg(DOC);
  assert.equal((s.match(/data-em-state=/g) || []).length, 2);
  assert.equal((s.match(/data-em-p=/g) || []).length, 3);
  const c = E.mapSvg(DOC, 'coal');
  assert.equal((c.match(/data-em-p=/g) || []).length, 1);
  assert.match(E.keysHtml(DOC, 'coal'), /class='em-btn on' data-em-fuel='coal'/);
});

test('history stacks fuels a year; years, flows, states and top plants', () => {
  const h = E.historySvg(DOC, 1000);
  assert.ok((h.match(/data-em-y='2025-12'/g) || []).length >= 6);
  const y = E.yearsHtml(DOC);
  assert.ok(y.indexOf('2025-12') < y.indexOf('2008-12'));
  assert.match(y, /\+280\.0 GW/);
  const f = E.flowsHtml(DOC);
  assert.ok(f.indexOf('>solar<') < f.indexOf('>coal<'));
  assert.ok(E.statesHtml(DOC).indexOf("data-em-st='TX'") < E.statesHtml(DOC).indexOf("data-em-st='CA'"));
  assert.match(E.topHtml(DOC), /none planned/);
});

test('the page and GO commands are wired', () => {
  for (const id of ['s-map', 's-history', 's-flows', 's-states', 's-top', 'em-tip', 'em-keys']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /jh-primary-engine" content="justhodl-energy-map"/);
  for (const id of ['BMAP', 'PWR']) assert.ok(GO.includes('id: "' + id + '"'), id);
});

const RF = { year: 2026, count: 3, total_bpd: 1035000, operating_bpd: 1000000, idle_bpd: 35000,
  points: [[400, 450, 600000, 'Motiva Enterprises', 'Port Arthur', 'TX', ''], [410, 455, 435000, 'Valero Refining Texas', 'Port Arthur', 'TX', 'VLO']],
  by_company: [['Motiva Enterprises', '', 1, 600000], ['Valero', 'VLO', 1, 435000]],
  list: [['Motiva Enterprises', '', 'Port Arthur', 'TX', '3', 600000, 600000, 0], ['Valero Refining Texas', 'VLO', 'Port Arthur', 'TX', '3', 435000, 400000, 35000]],
  history: [[1994, 179, 15000000, 14000000, null], [2025, 132, 18400000, 18200000, 100000], [2026, 129, 18100000, 18000000, -300000]],
  changes: { closed: [['PHILLIPS 66 CO', 'CA', 'LOS ANGELES', 139000]], opened: [], changed: [] } };

test('refineries: a layer on the map, tiles, years, owners, changes and the list', () => {
  const doc = Object.assign({}, DOC, { refineries: RF });
  const m = E.mapSvg(doc, '', 'ref');
  assert.equal((m.match(/data-em-r=/g) || []).length, 2);
  assert.equal((m.match(/data-em-p=/g) || []).length, 0);
  const k = E.keysHtml(doc, '', 'ref');
  assert.match(k, /data-em-layer='ref'>.*Oil refineries 1\.03 mb\/d/);
  assert.doesNotMatch(k, /data-em-fuel=/);
  assert.match(E.keysHtml(doc, ''), /data-em-fuel='gas'/);
  assert.doesNotMatch(E.keysHtml(DOC, ''), /data-em-layer/);
  const t = E.refTiles(RF);
  assert.match(t, /January 2026/); assert.match(t, /-300k b\/d/); assert.match(t, /Refineries in 1994/); assert.match(t, />179</);
  assert.ok((E.refHistSvg(RF, 900).match(/data-em-ry=/g) || []).length === 3);
  const y = E.refYearsHtml(RF);
  assert.ok(y.indexOf('>2026<') < y.indexOf('>1994<'));
  assert.match(E.refCompaniesHtml(RF), /class='bench'><td class='l'>Valero<\/td><td class='l'>VLO/);
  assert.match(E.refChangesHtml(RF), /Closed<\/td><td class='l'>Los Angeles/);
  assert.match(E.refListHtml(RF), /Port Arthur.*35k b\/d/);
  assert.ok(PAGE.includes('id="s-ref"') && PAGE.includes('data-jh-own-order="1" hidden'));
});

const GS = { operating_bcfd: 18.4, building_bcfd: 9.1, read: 'US plants can liquefy 18.4 billion cubic feet of gas a day for export.',
  plants: [{ project: 'Sabine Pass', state: 'LA', trains: 6, operating_bcfd: 4.5, building_bcfd: 0, first: '2016-02' }, { project: 'Golden Pass', state: 'TX', trains: 3, operating_bcfd: 0, building_bcfd: 2.4, first: '2026-03' }],
  points: [[700, 450, 4.5, 'Sabine Pass', 'LA', 4.5, 0], [690, 455, 2.4, 'Golden Pass', 'TX', 0, 2.4]],
  capacity_years: [[2016, 1.2, 1.2, 0], [2025, 15.0, 2.0, 0], [2027, 18.4, 0, 3.0]],
  exports_months: Array.from({ length: 26 }, (_, i) => ['20' + (24 + Math.floor(i / 12)) + '-' + String(i % 12 + 1).padStart(2, '0'), 300 + i * 5]),
  exports_countries: [['NETHERLANDS', 900], ['JAPAN', 400]],
  pipe_years: [[1990, 150000, 400, null], [2024, 260000, 600, 4000]],
  pipe_links: [[100, 100, 200, 200, 15000, 'TX', 'LA'], [300, 300, 400, 300, 5000, 'PA', 'NY']],
  state_flows: [['TX', 20000, 60000, -40000], ['LA', 50000, 30000, 20000]] };

test('gas: export plants and pipelines on the map, capacity, exports, countries and pipelines since 1990', () => {
  const doc = Object.assign({}, DOC, { gas: GS });
  const m = E.mapSvg(doc, '', 'gas');
  assert.equal((m.match(/data-em-g=/g) || []).length, 2);
  assert.equal((m.match(/data-em-l=/g) || []).length, 2);
  assert.equal((m.match(/data-em-p=/g) || []).length, 0);
  assert.match(E.keysHtml(doc, '', 'gas'), /data-em-layer='gas'>.*Gas exports and pipelines 18\.4 Bcf\/d/);
  const t = E.gasTiles(GS);
  assert.match(t, /18\.4 Bcf\/d/); assert.match(t, /9\.1 Bcf\/d/); assert.match(t, /2024/);
  assert.equal((E.gasCapSvg(GS, 900).match(/data-em-gy=/g) || []).length, 3);
  assert.equal((E.gasExportsSvg(GS, 900).match(/data-em-gm=/g) || []).length, 26);
  assert.match(E.gasPlantsHtml(GS), /Sabine Pass<\/td><td class='l'>LA/);
  assert.match(E.gasCountriesHtml(GS), /NETHERLANDS/);
  const p = E.gasPipesHtml(GS);
  assert.ok(p.indexOf('>2024<') < p.indexOf('>1990<'));
  assert.match(E.gasFlowsHtml(GS), /TX<\/td><td>20,000/);
  assert.ok(PAGE.includes('id="s-gas"'));
});
