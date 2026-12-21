'use strict';
// Khalid, 2026-12-16 03:51 UTC: "Check rsline and do deep research and see if you can improve it even further. If done correctly it should
// pick every market top perfectly bcs you should start to.roll over as the price going sideways. Make sure you create it real dontnjust
// fake it. Just enhance it. You might leave tbe old RS live vs spy rollover and just create a new one call it RS Line"
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const LAYER = require('./fixtures/chart-rs-line/pairs.json');
const TURNS = require('./fixtures/chart-turns/pairs.json');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ENGINE = read('jh-chart-engine.js');

function core() {
  const s = ENGINE.indexOf('  var RSL_BASKET='), e = ENGINE.indexOf('  function loadRslMkt(');
  assert.ok(s > 0 && e > s);
  return new Function(ENGINE.slice(s, e) + '\nreturn {rslBuild, rslDay, RSL_BASKET};')();
}
const day = (k) => Date.parse(k + 'T00:00:00Z') / 1000;
function series(n, f) { const out = []; let t = day('2020-01-01'); for (let i = 0; i < n; i++) { out.push({ time: t + i * 86400, close: f(i) }); } return out; }

test('RS Line is a new indicator next to the old one, which stays as it was', () => {
  assert.ok(ENGINE.includes('{id:"rsline",n:"RS line vs SPY (rollover)",on:0,cat:"Stats",p:63},\n    {id:"rsl",n:"RS Line",on:0,cat:"Stats",p:63},'));
  assert.ok(ENGINE.includes('row("rsline","RS line rollover (vs SPY)")+\n      row("rsl","RS Line (market top warning)")+'));
  assert.ok(ENGINE.includes('else if(o.id==="rsline"){ addO(rsLine(d, spyBars), "#2962ff");'), 'old branch untouched');
  assert.ok(read('chart.html').includes('&flc=20261216&trn=20261216b&rsl=20261216b&'));
});

test('day keys: warehouse midnight UTC stamps keep their date, New York stamps keep the session date', () => {
  const { rslDay } = core();
  assert.equal(rslDay(day('2026-12-15')), '2026-12-15');
  assert.equal(rslDay(day('2026-12-15') + 5 * 3600), '2026-12-15');      // NY midnight
  assert.equal(rslDay(day('2026-12-15') + 14.5 * 3600), '2026-12-15');   // open stamp
  assert.equal(rslDay(day('2026-12-16') + 3600), '2026-12-15');          // 20:00 ET close stamp
});

test('amber when the broad market lags 3% over 63 days near the high; red only once the S&P 500 goes sideways', () => {
  const { rslBuild, RSL_BASKET } = core();
  // S&P 500 rises 0.1% a day for 400 days, then goes flat; the basket keeps pace, then lags from day 420.
  const spx = series(520, (i) => 100 * Math.pow(1.001, Math.min(i, 400)));
  const comp = series(520, (i) => spx[i].close * (i < 420 ? 1 : Math.pow(0.999, i - 420)));
  const M = rslBuild(spx, RSL_BASKET.map(() => comp));
  assert.deepEqual(M.missing, []);
  assert.equal(M.keys.length, 520);
  const firstA = M.amber.indexOf(true), firstR = M.red.indexOf(true);
  assert.ok(firstA > 420 && firstA < 460, 'amber after about 30 days of a 0.1% daily lag: ' + firstA);
  assert.equal(firstR, firstA, 'index already flat, so red with it');
  // while the index is still climbing fast the same lag is amber only
  const spx2 = series(520, (i) => 100 * Math.pow(1.001, i));
  const M2 = rslBuild(spx2, RSL_BASKET.map(() => series(520, (i) => spx2[i].close * (i < 420 ? 1 : Math.pow(0.999, i - 420)))));
  assert.ok(M2.amber.includes(true));
  assert.ok(!M2.red.includes(true), 'S&P 500 up 2.1% over 21 days is not sideways');
});

test('missing series are named, never filled in; under three series there is no market warning', () => {
  const { rslBuild, RSL_BASKET } = core();
  const spx = series(400, (i) => 100 + i);
  const M = rslBuild(spx, [spx, spx, [], [], []]);
  assert.deepEqual(M.missing, RSL_BASKET.slice(2));
  assert.equal(M.keys.length, 0);
  assert.equal(M.last, null);
});

test('the ledger takes this layer off onto the Top / Bottom / Reversal layer', () => {
  for (const f of ['jh-chart-engine.js', 'chart.html']) {
    const raw = ledger.peelTurnsMenu(read(f), f); /* the short Top / Bottom / Reversal menus layer sits on this one */
    assert.equal(sha(raw), LAYER[f].after, f);
    assert.equal(sha(ledger.peelRsLine(read(f), f)), LAYER[f].before, f);
    assert.equal(LAYER[f].before, TURNS[f].after, f + ' sits on the Top / Bottom / Reversal layer');
  }
});

test('Khalid, Dec 16: no "RS Line top" / "RS rolling" words on the indicator; marks keep their colours, and the ledger takes the layer off', () => {
  assert.ok(!ENGINE.includes('text:"RS rolling"') && !ENGINE.includes('text:"RS Line top"'), 'marks carry no words');
  assert.ok(ENGINE.includes('color:"#ffab00",shape:"circle",text:""}') && ENGINE.includes('color:"#ff1744",shape:"arrowDown",text:""}'));
  assert.ok(!ENGINE.includes('" · TOP WARNING"') && !ENGINE.includes('" · RS rolling"'), 'readout carries no words');
  const OFF = require('./fixtures/chart-rs-labels-off/pairs.json');
  for (const f of ['jh-chart-engine.js', 'chart.html']) {
    const under = ledger.peelMainTools(read(f), f);   // Dec 17 main chart tools layer sits on top (tests/chart-main-tools.test.js)
    assert.equal(sha(under), OFF[f].after, f);
    assert.equal(sha(ledger.peelRsLabelsOff(read(f), f)), OFF[f].before, f);
  }
});

test('one market read that is never answered no longer stops the pane: it draws with the others, and an empty read is tried again', async () => {
  const s = ENGINE.indexOf('  var RSL_BASKET='), e = ENGINE.indexOf('  function rslLine(');
  const run = async (answer) => {
    const timers = [], calls = [];
    const api = new Function('klines', 'loadSpxDaily', 'lastBars', 'paint', 'setTimeout', ENGINE.slice(s, e) + '\nreturn {load: loadRslMkt, get: () => rslMkt};')(
      (sym) => { calls.push(sym); return answer(sym, calls.length); }, () => { calls.push('SPX'); return answer('SPX', calls.length); }, [1], () => {}, (f, ms) => timers.push([f, ms]));
    api.load();
    for (let i = 0; i < 40; i++) { await new Promise((r) => setImmediate(r)); if (api.get() !== 'pending' && !timers.some((x) => x[1] === 5000)) break; timers.splice(0).forEach((x) => x[0]()); }
    return { m: api.get(), calls };
  };
  const bars = series(520, (i) => 100 + i * 0.1), never = new Promise(() => {});
  const one = await run((sym) => (sym === '^BKX' ? never : Promise.resolve(bars)));
  assert.ok(one.m.last && one.m.missing.includes('^BKX') && one.m.used.length === 4);
  const later = await run((sym, n) => (n <= 6 ? never : Promise.resolve(bars)));
  assert.ok(later.m.last && later.m.used.length === 5, 'the second try fills it');
  const dead = await run(() => Promise.reject(new Error('down')));
  assert.equal(dead.m.last, null); assert.equal(dead.calls.length, 24, 'four reads of six, then it stops');
});
