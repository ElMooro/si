'use strict';
// Numbers and dates in a sentence, and whether the facts behind an answer really say them. A small model makes figures up; nothing it
// writes is shown before every figure in it was found in a fact, in his question, or worked out from two facts of the same sentence.
const MONTHS = ['january', 'february', 'march', 'april', 'may', 'june', 'july', 'august', 'september', 'october', 'november', 'december'];
const SCALE = { thousand: 1e3, k: 1e3, million: 1e6, mn: 1e6, m: 1e6, billion: 1e9, bn: 1e9, b: 1e9, trillion: 1e12, tn: 1e12, t: 1e12 };
const p2 = (n) => String(n).padStart(2, '0');
const tidy = (s) => String(s || '').replace(/[\u2212\u2012\u2013](?=\s?[$€£]?\d)/g, '-').replace(/[\u00a0\u202f]/g, ' ');

// names that hold a digit but state no figure
const NAMES = [/\[\d+(?:\s*,\s*\d+)*\]/g, /\bS&P\s?\d{3,4}\b/gi, /\b(?:Nasdaq|Russell|Nikkei|Dow|DAX|FTSE|CAC|Euro Stoxx|STOXX|Hang Seng|MSCI|Topix|CSI|KOSPI)[\s-]?\d{2,4}\b/gi, /\b13[FDG]\b/gi, /\b(?:10|8)-[KQ]\b/gi, /\bForm \d+\b/gi, /\bCovid-?19\b/gi, /\b(?:G|M|Q|H|FY|CQ|FQ)\s?\d{1,2}\b/g, /\b\d+[xX]\s(?=(?:bull|bear|fund|lever|money|ETF))/g, /\b(?:401\(?k\)?|2FA|3D|24\/7|24 hours a day)\b/gi,
  /\b(?:one|two|three|\d+(?:\.\d+)?)(?:[- ](?:to|and|or)[- ]\d+)?[- ](?:year|yr|month|mo|week|wk|day|session|hour|minute|quarter)s?[- ](?=(?:Treasur|yield|note|bond|bill|rate|average|moving|high|low|curve|swap|future|line|maturit|minus|over|spread|T-bill|real|breakeven|forward|MA\b))/gi,
  /\b\d{1,3}(?:Y|M|W|D)\d{1,3}(?:Y|M|W|D)\b/g, /\b\d{1,3}(?:Y|yr)\b/g, /\bUS\d{1,2}Y\b/g];

function dates(text) {
  const t = tidy(text), out = []; let rest = t;
  const take = (re, f) => { rest = rest.replace(re, (...m) => { const d = f(m); if (!d) return m[0]; out.push(d); return ' '.repeat(m[0].length); }); };
  const mon = `(${MONTHS.join('|')}|jan|feb|mar|apr|jun|jul|aug|sept|sep|oct|nov|dec)\\.?`, mi = (s) => MONTHS.findIndex((x) => x.startsWith(s.toLowerCase().slice(0, 3))) + 1;
  take(/\b((?:19|20)\d\d)-(\d\d)-(\d\d)(?:T[\d:.]+(?:Z|[+-]\d\d:?\d\d)?)?/g, (m) => ({ y: +m[1], m: +m[2], d: +m[3] }));
  take(/\b(\d{1,2})\/(\d{1,2})\/((?:19|20)\d\d)\b/g, (m) => ({ y: +m[3], m: +m[1], d: +m[2] }));
  take(new RegExp(`\\b${mon}\\s+(\\d{1,2})(?:st|nd|rd|th)?(?!\\d|[.,]\\d)(?:,?\\s+((?:19|20)\\d\\d))?`, 'gi'), (m) => ({ y: +m[3] || 0, m: mi(m[1]), d: +m[2] }));
  take(new RegExp(`\\b(\\d{1,2})(?:st|nd|rd|th)?\\s+${mon}(?:,?\\s+((?:19|20)\\d\\d))?\\b`, 'gi'), (m) => ({ y: +m[3] || 0, m: mi(m[2]), d: +m[1] }));
  take(new RegExp(`\\b${mon},?\\s+((?:19|20)\\d\\d)\\b`, 'gi'), (m) => ({ y: +m[2], m: mi(m[1]), d: 0 }));
  take(/\b((?:19|20)\d\d)-(\d\d)\b(?!-?\d)/g, (m) => (+m[2] >= 1 && +m[2] <= 12 ? { y: +m[1], m: +m[2], d: 0 } : null));
  take(/(?<![\d.,$€£-])((?:19|20)\d\d)(?:s\b)?(?![\d%]|[.,]\d|\s?(?:%|percent|points|million|billion|trillion|dollars|companies|stocks))/g, (m) => ({ y: +m[1], m: 0, d: 0 }));
  return { list: out, rest };
}
const sameDate = (a, b) => (!a.y || !b.y || a.y === b.y) && (!a.m || a.m === b.m) && (!a.d || !b.d || a.d === b.d) && !!(a.y || a.m) && (!a.m || !!b.m);

// -> [{v: absolute value, dec, pct, sign, raw}]
function numbers(text) {
  let t = dates(text).rest; for (const re of NAMES) t = t.replace(re, (m) => ' '.repeat(m.length));
  t = t.replace(/\b\d{1,2}:\d\d(?::\d\d)?(?:\s?[ap]\.?m\.?)?/gi, (m) => ' '.repeat(m.length)).replace(/\b[A-Z]+\d+[A-Z0-9]*\b/g, (m) => ' '.repeat(m.length));
  const out = [], re = /([-+±~])?\s?([$€£¥])?\s?([-+])?(\d{1,3}(?:,\d{3})+|\d+)(\.\d+)?\s?(%|percentage points?|percent|per cent|pct|pp|bps?|basis points?|points?|trillion|billion|million|thousand|tn|bn|mn|[TBMK]\b)?/gi;
  for (let m; (m = re.exec(t));) {
    const raw = m[0].trim(); let v = +(m[4].replace(/,/g, '') + (m[5] || '')); const u = (m[6] || '').toLowerCase(), dec = m[5] ? m[5].length - 1 : 0;
    const prev = t[m.index - 1] || ' '; let sg = (m[1] === '-' && !/[\w)%]/.test(prev)) || m[3] === '-' ? -1 : (m[1] === '+' || m[3] === '+') ? 1 : 0;
    const scale = u && SCALE[u] ? SCALE[u] : 1; v *= scale;
    out.push({ v, dec, step: scale * Math.pow(10, -dec), pct: /%|percent|per cent|pct|^pp$/.test(u), bp: /^bp|basis/.test(u), money: !!m[2], sign: sg, raw, at: m.index });
  }
  return out;
}

const NEAR = 1e-9;
// x as written (with its rounding) against a figure of the facts
function fits(x, f) {
  const half = x.step / 2 * 1.0001 + NEAR * Math.max(1, f.v);
  if (Math.abs(x.v - f.v) <= half) return true;
  if (x.pct && f.frac && Math.abs(x.v - f.v * 100) <= half) return true;
  if (x.bp && f.pct && Math.abs(x.v - f.v * 100) <= half) return true;
  if (x.pct && f.bp && Math.abs(x.v - f.v / 100) <= half) return true;
  return false;
}
const DOWN = /\b(fell|fall(?:s|en|ing)?|drop(?:s|ped|ping)?|declin\w+|down|lost|los(?:es|s|ing)|lower|slid|sank|shr[aiu]nk|shrinking|decreas\w+|negative|below|under|minus|dumping|weak\w*|worse|cut|sold|trail\w+|behind|contract\w+)\b/i;
const UP = /\b(rose|ris(?:e|es|en|ing)|gain\w*|up|climb\w*|grew|grow(?:s|n|ing)|higher|increas\w+|jump\w*|positive|rall\w+|advanced|surged?|added|ahead|beat)\b/i;

// A sentence of the answer against its facts. facts: [string]. also: figures he gave himself (his question).
function checkSentence(sentence, facts, also = '') {
  const F = facts.flatMap((f) => numbers(f)), D = facts.flatMap((f) => dates(f).list), Q = numbers(also), QD = dates(also).list, bad = [], xs = numbers(sentence);
  const text = tidy(sentence);
  for (const x of xs) {
    const hits = F.filter((f) => fits(x, f));
    if (hits.length) {
      // the direction: a fall told as a rise
      if (hits.every((h) => h.sign < 0) && x.sign >= 0) { const near = text.slice(Math.max(0, x.at - 34), x.at) + ' ' + text.slice(x.at + x.raw.length, x.at + x.raw.length + 14); if (UP.test(near) && !DOWN.test(near)) bad.push({ raw: x.raw, why: 'direction' }); }
      if (hits.every((h) => h.sign > 0) && (x.sign < 0 || (x.sign === 0 && (() => { const near = text.slice(Math.max(0, x.at - 24), x.at); return DOWN.test(near) && !UP.test(near); })()))) bad.push({ raw: x.raw, why: 'direction' });
      continue;
    }
    if (Q.some((q) => fits(x, q))) continue;
    if (x.v <= 12 && Number.isInteger(x.v) && !x.pct && !x.money && !x.bp) continue;                      // "2 of the 5", counted from the facts
    const o = xs.filter((z) => z !== x && F.some((f) => fits(z, f)));                                      // the gap between two figures of the same sentence
    if (o.some((a, i) => o.some((b, j) => j > i && (Math.abs(Math.abs(a.v - b.v) - x.v) <= x.step / 2 + a.step / 2 + b.step / 2 + NEAR || Math.abs(a.v + b.v - x.v) <= x.step / 2 + NEAR)))) continue;
    if (x.bp && o.some((a, i) => o.some((b, j) => j > i && Math.abs(Math.abs(a.v - b.v) * 100 - x.v) <= x.step))) continue;
    bad.push({ raw: x.raw, why: 'not found' });
  }
  for (const d of dates(sentence).list) if (!D.some((f) => sameDate(d, f)) && !QD.some((f) => sameDate(d, f))) bad.push({ raw: [d.y || '', d.m ? MONTHS[d.m - 1] : '', d.d || ''].filter(Boolean).join(' '), why: 'date' });
  return bad;
}
const iso = (d) => `${d.y}-${p2(d.m || 1)}-${p2(d.d || 1)}`;
module.exports = { numbers, dates, fits, checkSentence, sameDate, tidy, iso, MONTHS };
