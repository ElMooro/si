#!/usr/bin/env node
/* Compares jh-fred-units.js with FRED's own transformed output (ops 8114). Input: JSON file path (cases); prints JSON results. */
"use strict";
var fs = require("fs"), path = require("path");
var FU = require(path.join(__dirname, "..", "jh-fred-units.js"));
var data = JSON.parse(fs.readFileSync(process.argv[2], "utf8"));
function decimals(s) { var m = /\.(\d+)/.exec(s); return m ? m[1].length : 0; }
var results = [];
data.cases.forEach(function (c) {
  var native = (data.series[c.series] || []).map(function (r) { return { time: r[0], value: +r[1] }; });
  var sel = { unit: c.unit, freq: c.freq || "", method: c.method || "avg", partial: c.partial, anchor: c.anchor };
  var res = FU.compute(native, sel), mine = {}, fred = {};
  res.points.forEach(function (p) { mine[p.time] = p.value; });
  (c.fred || []).forEach(function (r) { fred[r[0]] = r[1]; });
  var from = c.compare_from || "0000", both = 0, ok = 0, worst = null, onlyF = [], onlyM = [], bad = [];
  Object.keys(fred).forEach(function (d) {
    if (d < from) return;
    if (!(d in mine)) { onlyF.push(d); return; }
    both++;
    var fv = +fred[d], mv = mine[d], tol = 0.5 * Math.pow(10, -decimals(fred[d])) + 1e-9 * Math.max(1, Math.abs(fv)) + 1e-12;
    var diff = Math.abs(fv - mv);
    if (diff <= tol * 1.0001) ok++; else { bad.push([d, fred[d], +mv.toPrecision(10)]); }
    if (!worst || diff - tol > worst[3]) worst = [d, fred[d], +mv.toPrecision(10), diff - tol];
  });
  Object.keys(mine).forEach(function (d) { if (d >= from && !(d in fred)) onlyM.push(d); });
  results.push({ id: c.id, n: res.n, freq: res.freqLabel, native: res.native.label, dropped: res.dropped, both: both, ok: ok,
    fred_only: onlyF.length, mine_only: onlyM.length, fred_only_s: onlyF.slice(0, 3).concat(onlyF.slice(-3)),
    mine_only_s: onlyM.slice(0, 3).concat(onlyM.slice(-3)), bad: bad.slice(0, 4), last_fred: Object.keys(fred).sort().pop(),
    last_mine: Object.keys(mine).sort().pop(), sample: Object.keys(fred).sort().slice(-3).map(function (d) { return [d, fred[d], d in mine ? +mine[d].toPrecision(10) : null]; }) });
});
process.stdout.write(JSON.stringify(results));
