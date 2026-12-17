'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const AL = require('../src/main/alarms');
const { Watcher } = require('../src/main/watch');

const doc = {
  as_of: '2026-12-12', generated_at: '2026-12-13T14:30:00Z', headline: '2 of 4 alarm blocks flashing: Stress STRESSED, Liquidity WATCH.',
  blocks: [
    { id: 'stress', title: 'Stress', band: 'STRESSED', level: 3, score: 96, flagged: 2, parts: 3, like_name: 'gilt crisis 2022', href: '/alarm-board.html#stress',
      why: ['2 of 3 parts flag stress.', 'BTP-Bund spread 210 bp: higher than 97% of readings since 1996.'],
      measures: [
        { id: 'ig_oas', name: 'Investment grade spread', value: 0.9, unit: '%', places: 2, band: 'CALM', level: 0, rank: 20 },
        { id: 'btp_bund', name: 'BTP-Bund spread', value: 210.4, unit: 'bp', places: 0, band: 'STRESSED', level: 3, rank: 97.2, why: 'BTP-Bund 210 bp' },
        { id: 'fails_deliver', name: 'Fails to deliver', value: 163.65, unit: '$bn', places: 1, band: 'WATCH', level: 1, rank: 88 },
      ] },
    { id: 'auctions', title: 'Treasury auctions', band: 'CALM', level: 0, why: ['None of the 2 parts flags stress.'], measures: [{ id: 'a', name: 'Coupon auction demand', value: -0.09, unit: '', places: 2, band: 'CALM', level: 0, rank: 52 }] },
    { id: 'liquidity', title: 'Liquidity', band: 'WATCH', level: 1, why: ['1 of 1 parts flags stress.'], measures: [{ id: 'f', name: 'Fed balance sheet', value: -7.2, unit: '%chg', places: 1, band: 'WATCH', level: 1, rank: 86 }] },
    { id: 'black_swan', title: 'Black swan', band: 'CALM', level: 0, why: ['0 of 9 signs on.'], measures: [] },
  ],
};

test('alarm blocks come in a fixed order, each flashing at its band, parts flagged first', () => {
  const a = AL.alarmsFrom(doc);
  assert.deepStrictEqual(a.blocks.map(b => b.id), ['auctions', 'liquidity', 'black_swan', 'stress']);
  assert.strictEqual(a.flashing, 2);
  const s = a.blocks.find(b => b.id === 'stress');
  assert.strictEqual(s.flash, 3);
  assert.deepStrictEqual(s.top.map(p => p.id), ['btp_bund', 'fails_deliver', 'ig_oas']);
  assert.deepStrictEqual(s.top.map(p => p.value), ['210 bp', '$163.7bn', '0.90%']);
  assert.strictEqual(a.blocks.find(b => b.id === 'liquidity').top[0].value, '-7.2%');
  assert.strictEqual(a.blocks.find(b => b.id === 'auctions').flash, 0);
  assert.strictEqual(AL.alarmsFrom(null), null);
  assert.strictEqual(AL.alarmsFrom({ blocks: [] }), null);
});

test('a toast when a block band rises, none when it eases or on the first read', async () => {
  const store = new Map();
  const st = { get: (k) => store.get(k), set: (k, v) => store.set(k, v) };
  const toasts = [];
  let cur = doc;
  const w = new Watcher({ fetchDoc: async (p) => (p === AL.ALARM_DOC ? cur : null), store: st, notify: (n) => toasts.push(n) });
  await w.refreshAlarms();
  assert.strictEqual(toasts.length, 0);
  cur = JSON.parse(JSON.stringify(doc));
  cur.blocks[2].band = 'ELEVATED'; cur.blocks[2].level = 2;   // liquidity up
  cur.blocks[0].band = 'ELEVATED'; cur.blocks[0].level = 2;   // stress down
  await w.refreshAlarms();
  assert.strictEqual(toasts.length, 1);
  assert.match(toasts[0].title, /Liquidity alarm: ELEVATED/);
  assert.strictEqual(toasts[0].href, '/alarm-board.html#liquidity');
  assert.strictEqual(store.get('watchLog').length, 2);
  assert.strictEqual(w.watch.alarms.blocks.length, 4);
});

test('the side bar draws Alarms under Watch, flashing blocks open their part of the alarm page', () => {
  const src = fs.readFileSync(path.join(__dirname, '..', 'src', 'renderer', 'shell.js'), 'utf8').replace(/\r\n/g, '\n');
  assert.ok(src.indexOf("h += menuPart(() => watchSectionHtml(), 'watchSectionHtml');\n  h += menuPart(() => alarmsSectionHtml(), 'alarmsSectionHtml');") > 0);
  assert.ok(/b\.level \? ' wflash wf' \+ b\.level : ''/.test(src));
  assert.ok(/closest\('\.al\[data-href\]/.test(src));
});
