'use strict';
// jh-chart-modes 1.2.0 (2026-12-17, Khalid: "Add percent change from a year ago to all charts in my system"):
// a fourth view, YoY chg, gives the change from the same date a year earlier in the chart's own units, and YoY %
// on a series with a value at or below zero switches itself to it (a percent of a zero or negative base misleads).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const R = path.join(__dirname, '..');

function boot() {
  const ctx = { console, Math, Date, JSON, Array, Object, isFinite, Number, String, RegExp, Map };
  ctx.window = ctx; ctx.globalThis = ctx;
  ctx.location = { pathname: '/some-desk.html' };
  ctx.setTimeout = () => 0; ctx.clearTimeout = () => {}; ctx.setInterval = () => 0;
  ctx.addEventListener = () => {};
  ctx.document = { readyState: 'complete', hidden: false, head: { appendChild() {} }, documentElement: { appendChild() {} },
    getElementById: () => null, querySelector: () => null, createElement: () => ({ setAttribute() {}, addEventListener() {} }) };
  vm.createContext(ctx);
  vm.runInContext(fs.readFileSync(path.join(R, 'jh-chart-transforms.js'), 'utf8'), ctx);
  vm.runInContext(fs.readFileSync(path.join(R, 'jh-chart-modes.js'), 'utf8'), ctx);
  return ctx;
}
const months = [];
for (let y = 2019; y <= 2022; y++) for (let m = 1; m <= 12; m++) months.push(y + '-' + String(m).padStart(2, '0') + '-01');

function drive(series, mode) {
  const ctx = boot();
  const seen = [];
  const el = { isConnected: false };
  ctx.JHChartModes.register(el, { x: months, series: [series], draw: (ys, m, f) => seen.push({ ys, m, f }) });
  assert.ok(el.__jhcm, 'switch made');
  el.__jhcm.set(mode);
  return { entry: el.__jhcm, last: seen[seen.length - 1], ctx };
}

test('the switch offers YoY chg next to YoY %', () => {
  const src = fs.readFileSync(path.join(R, 'jh-chart-modes.js'), 'utf8');
  assert.match(src, /\["yoyd", "YoY chg", /);
  assert.match(src, /version: "1\.2\.0"/);
});

test('YoY chg: the change from a year ago in the chart\'s own units, no percent sign', () => {
  const rate = months.map((_, i) => 1 + i * 0.05);   // a rate, 1.00 rising 0.05 a month
  const { entry, last } = drive(rate, 'yoyd');
  assert.equal(entry.mode, 'yoyd');
  assert.equal(last.m, 'yoyd');
  const y = last.ys[0];
  assert.equal(y[11], null, 'no base for the first year');
  assert.ok(Math.abs(y[12] - 0.6) < 1e-9, y[12]);
  assert.equal(last.f.pct(0.6), '+0.60');
  assert.equal(last.f.axis(2500000), '2.5M');
  assert.equal(last.f.unit, '');
});

test('YoY % stays a percent on a series above zero', () => {
  const lvl = months.map((_, i) => 100 + i);
  const { entry, last } = drive(lvl, 'yoy');
  assert.equal(entry.mode, 'yoy');
  assert.ok(Math.abs(last.ys[0][12] - 12) < 1e-9);
  assert.equal(last.f.pct(12), '+12.0%');
});

test('YoY % on a series that crosses zero switches itself to YoY chg and says why', () => {
  const spread = months.map((_, i) => -1 + i * 0.1);   // a curve spread going from inverted to positive
  const { entry, last } = drive(spread, 'yoy');
  assert.equal(entry.mode, 'yoyd');
  assert.equal(last.m, 'yoyd');
  assert.ok(Math.abs(last.ys[0][12] - 1.2) < 1e-9);
  assert.match(entry.note, /at or below zero/);
});
