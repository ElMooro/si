'use strict';
// The crisis alarm in the bottom bar (Khalid, 2027-01-02: "never suggest buying a stock or etf whdn Dxy rising in Coppock ... sofr repo rate starting
// to spike overnight is your final straw to flash red crisis"). Everything comes from data/crisis-alarm.json (engine justhodl-crisis-alarm, every
// morning). Only level 3 flashes. A missing or old reading is grey and never red. It says; it never trades and sends no notification.
const CRISIS_DOC = 'data/crisis-alarm.json';
const FRESH_H = 52;
const WORD = ['Calm', 'Warning', 'Major warning', 'RED CRISIS: CASH'];
const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
const day = (d) => (/^\d{4}-\d\d-\d\d/.test(String(d)) ? `${MON[+d.slice(5, 7) - 1]} ${+d.slice(8, 10)}, ${d.slice(0, 4)}` : '');
function crisisFrom(doc, now = Date.now()) {
  const made = doc && Date.parse(doc.generated_at), L = doc && doc.level;
  const old = !made || !isFinite(made) || (now - made) / 36e5 > FRESH_H;
  if (!doc || !Array.isArray(doc.readings) || old || ![0, 1, 2, 3].includes(L)) {
    return { level: null, word: 'No fresh reading', flash: false, since: '', href: '/crisis-alarm.html', tip: 'The crisis alarm has no fresh reading. Stock and ETF buys stay closed until it is back. Missing data never counts as a crisis.' };
  }
  const since = day(doc.since);
  return { level: L, word: WORD[L], flash: L === 3, since, href: '/crisis-alarm.html',
    tip: [`${L ? `Level ${L} of 3` : 'Calm'}${since ? ' since ' + since : ''}. ${String(doc.say || '')}`, ...doc.readings.map(r => `${r.name}: ${r.words}`), L === 3 ? String(doc.cash || '') : ''].filter(Boolean).join('\n') };
}
module.exports = { crisisFrom, CRISIS_DOC };
