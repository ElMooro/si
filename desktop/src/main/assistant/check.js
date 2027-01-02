'use strict';
// Khalid, 2026-12-27: "search the web correctly and test the info on justhodl vast system ... test against justhodl charts to make sure
// its learning the right stuff ... Accuracy is very very important". One sentence from the web against the same prices and official
// figures the charts draw. Every sentence ends as
//   confirmed     JustHodl's own data say the same for that day or span
//   contradicted  they say something else (what they say stands beside it)
//   unchecked     nothing here can settle it: an opinion, a forecast, a figure JustHodl doesn't hold, or no clear day
const { named, at, show, chartId } = require('./series');
const N_ = require('./numbers');
const iso = N_.iso, dates = (t) => N_.dates(t).list.filter((d) => d.m && d.y);
const numbers = (t) => N_.numbers(t).map((x) => ({ money: x.money, v: (x.sign < 0 ? -1 : 1) * x.v, step: x.step, big: x.step > 1 || /illion|[TBM]N?$/i.test(x.raw), unit: x.pct && !/point|pp$/i.test(x.raw) ? '%' : x.bp ? 'bp' : /point|pp$/i.test(x.raw) ? 'pp' : '', at: x.at, end: x.at + x.raw.length + 1, small: x.v <= 12 && Number.isInteger(x.v) && !x.pct && !x.money && !x.bp }));
const DAY = 86400000, day = (t) => new Date(t).toISOString().slice(0, 10), utc = Date.UTC;
const GUESS = /\b(?:will|would|could|should|might|may (?!\d)|expects?|expected|forecasts?|predicts?|predicted|target(?:s|ed)?|projected|estimates?|likely|if|unless|outlook|sees|bets?|possible|potential|aims?|plans?|optimistic|hop(?:e|es|ing)|call(?:s|ing) for|eyes|path to|way to|heading (?:to|for|toward)|when(?:ever)?)\b/i;
const DOWN = /\b(?:fell|falls?|fallen|falling|drop(?:s|ped|ping)?|slid|slides?|sliding|slump(?:s|ed)?|declin(?:e|es|ed|ing)|los(?:t|es|ing)|loss|down|tumbl(?:e|es|ed|ing)|plung(?:e|es|ed|ing)|sank|sinks?|shed|crash(?:es|ed)?|retreat(?:s|ed)?|eas(?:ed|es)|decreas\w+|lower)\b/i, UP = /\b(?:rose|rises?|risen|rising|gain(?:s|ed|ing)?|climb(?:s|ed|ing)?|jump(?:s|ed|ing)?|surg(?:e|es|ed|ing)|rall(?:y|ies|ied)|up|advanc(?:e|es|ed)|added|adds|soar(?:s|ed|ing)?|increas\w+|higher|grew|grows?|growth)\b/i;
const LEVEL = /\b(?:at|to|near|around|about|above|below|of|is|was|are|were|stood|stands|hit|reached|closed|trading|traded|settled|ended|touched)\s+(?:a |an |just |roughly |about |around |nearly |almost |as (?:high|low) as )*$/i;
const EXTREME = /\b(highest|lowest|strongest|weakest)\b[^.;]{0,45}?\b(?:since\s+(?:(?:early|late|mid)[- ]?)?(?:([A-Z][a-z]{2,8})\.?\s+)?((?:19|20)\d\d)|in\s+(?:more than |over |about |nearly |almost )?(\d+|a|two|three|four|five|six|seven|eight|nine|ten|twelve|eighteen)\s+(week|month|year|decade)s?)\b/i;
const NUMW = { a: 1, two: 2, three: 3, four: 4, five: 5, six: 6, seven: 7, eight: 8, nine: 9, ten: 10, twelve: 12, eighteen: 18 };
const DOW = ['sunday', 'monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday'];

// "gold imports", "oil output", "UK inflation", "a trillion dollar company": the word is there, the price or the US figure isn't
const OTHER = /^\W{0,3}(?:'s |’s )?(?:\w+\s){0,1}?(?:imports?|exports?|demand|miners?|mining|mines|etfs?|funds?|reserves?|production|output|holdings?|sales|stocks?|shares|purchases?|buying|consumption|inventor(?:y|ies)|stockpiles?|jewel\w+|positions?|volumes?|options|weekly rsi|rsi|bars|coins|compan(?:y|ies)|giants?|majors?|producers?|refiner\w*|tankers?|supply|supplies|rigs|expectations?|swaps?|loans?|bills?|bets|futures (?:open|volume)|medal|treasur(?:y|ies) (?:holdings|company))\b/i;
const ABROAD = /\b(?:uk|u\.k\.|britain|british|euro ?-?(?:zone|area)|european?|german|germany|france|french|italian|italy|spain|spanish|japan|japanese|china|chinese|india|indian|canada|canadian|australian?|turkish|turkey|brazil\w*|mexic\w+|korean?|swiss|russian?|argentin\w+|global|world|tokyo|shanghai|food|energy|wage|services|shelter|youth|california|texas|new york)\W+(?:\w+\W+){0,3}?$/i;
const STATES = /\b(?:alabama|alaska|arizona|arkansas|california|colorado|connecticut|delaware|florida|georgia|hawai.?i|idaho|illinois|indiana|iowa|kansas|kentucky|louisiana|maine|maryland|massachusetts|michigan|minnesota|mississippi|missouri|montana|nebraska|nevada|new hampshire|new jersey|new mexico|new york|carolina|dakota|ohio|oklahoma|oregon|pennsylvania|rhode island|tennessee|texas|utah|vermont|virginia|washington|wisconsin|wyoming|county|metro|city|statewide|state'?s?)\b/i;
const LOCAL = /\b(?:egypt\w*|indian?|pakistan\w*|dubai|uae|emirat\w+|vietnam\w*|thai\w*|turk\w+|saudi|qatar\w*|nepal\w*|local|22k|24k|18k|karat|carat|paper|physical|shfe|mcx)\W+(?:\w+\W+)?$/i;
const aside = (s, text) => { const m = s.re.exec(text); if (!m) return false; const pre = text.slice(0, m.index), post = text.slice(m.index + m[0].length); if (s.src === 'y' && (OTHER.test(post) || /^(?:GC|SI|CL|BZ|NG|HG|PL)=F$/.test(s.id) && LOCAL.test(pre.slice(-30)))) return true; if (s.src === 'f' && ['UNRATE', 'PAYEMS', 'ICSA', 'CPIAUCSL', 'HOUST', 'CSUSHPISA'].includes(s.id) && STATES.test(text)) return true; if (s.src === 'f' && (ABROAD.test(pre.slice(-45)) || /^\W{0,2}(?:in|across|of) (?:the )?(?:uk|euro|germany|france|italy|spain|japan|china|india|canada|australia|turkey|brazil|mexico|korea|tokyo)/i.test(post) || /^\W{0,2}(?:expect|adjusted|protected|linked|swap)/i.test(post))) return true; if (s.id === 'CPIAUCSL' && /personal consumption|\bpce\b/i.test(text)) return true; return s.id === 'DX-Y.NYB' && /(?:[mbtr]illion|hundred|thousand|\d)[- ]$|\b(?:australian|canadian|hong kong|singapore|new zealand|taiwan|top|the|per) $/i.test(pre) && !/\b(?:us|u\.s\.|the) $/i.test(pre); };

// "wrong" is a hard word: it is said only of a plain statement about a named or present day. Questions, habits, averages and looks back at
// other years may well be right about something else, so JustHodl's figure is shown beside them and nothing is called wrong.
const VAGUE = /\?|\b(?:on average|averag\w+|historical(?:ly)?|typical(?:ly)?|usual(?:ly)?|median|every time|each time|years? ago|back (?:in|then|when)|at one point|once|earlier this|previous(?:ly)?|at (?:its|the|their) (?:peak|height|low)|for example|refers? to|defined?|compared (?:to|with)|than last year|since last year|per share|past (?:crash|cris|bear|bull|cycle)\w*|first time|seasonal\w*|inflation-adjusted|in real terms|in (?:euros?|pounds?|yen|rupees|yuan|dirhams?)|futures curve|per (?:gram|kilo\w*|tola))\b/i;
// the days a sentence speaks of. seen: the day it was written. -> {a, b, how, exact} (exact: named in the sentence itself)
function span(s, seen) {
  const D = dates(s); if (D.length) { const d = D[0], a = Date.parse(iso(d)), b = d.d ? a : utc(d.y, d.m, 0); return { a, b, exact: true, how: d.d ? 'day' : 'month' }; }
  let m = /\b(?:in|during|for|of|since)\s+((?:19|20)\d\d)\b/i.exec(s); if (m && !/since/i.test(m[0])) return { a: utc(+m[1], 0, 1), b: utc(+m[1], 11, 31), exact: true, how: 'year' };
  m = new RegExp(`\\b(?:last |on |this )?(${DOW.join('|')})\\b`, 'i').exec(s); if (m) { const k = DOW.indexOf(m[1].toLowerCase()); let t = Date.parse(day(seen)); for (let i = 0; i < 7; i++, t -= DAY) if (new Date(t).getUTCDay() === k) return { a: t, b: t, exact: true, how: 'day' }; }
  if (/\byesterday\b/i.test(s)) { const t = Date.parse(day(seen)) - DAY; return { a: t, b: t, exact: true, how: 'day' }; }
  return { a: Date.parse(day(seen)) - 3 * DAY, b: Date.parse(day(seen)), exact: false, how: 'now' };
}
// over what stretch a move is meant -> {days|ytd|year|sinceT, w}
function stretch(s, sp) {
  let m;
  if ((m = /\bsince\s+(?:the (?:start|beginning) of\s+)?((?:19|20)\d\d)\b/i.exec(s))) return { from: utc(+m[1], 0, 1), w: 'since ' + m[1] };
  if (/\b(?:since the (?:start|beginning|end|turn) of (?:this|the|last) month|month[- ]to[- ]date|so far (?:this month|in (?:january|february|march|april|may|june|july|august|september|october|november|december)))\b/i.test(s)) return { mtd: true, w: 'since the start of the month' };
  if (/\bsince the (?:start|beginning) of (?:this|the) year\b/i.test(s)) return { ytd: true, w: 'this year' };
  if (/\b(?:this year|so far (?:this|in) (?:year|20\d\d)|year[- ]to[- ]date|ytd|since january|on the year(?! earlier))\b/i.test(s)) return { ytd: true, w: 'this year' };
  if (/\b(?:from a year (?:earlier|ago)|year[- ]over[- ]year|year[- ]on[- ]year|yoy|annual(?:ly)?|over (?:the )?(?:past|last) (?:year|12 months|twelve months)|in (?:the )?(?:past|last) (?:year|12 months)|from (?:the )?(?:same|previous|prior) (?:month|period|quarter)? ?(?:last|a|of the previous)? ?year)\b/i.test(s)) return { months: 12, w: 'over a year' };
  if ((m = /\b(?:over|in|during|for) (?:the )?(?:past|last) (\d+|two|three|four|five|six|nine|ten) (day|week|month|year)s?\b/i.exec(s))) { const n = NUMW[m[1].toLowerCase()] || +m[1]; return m[2] === 'day' ? { days: n, w: `over ${n} days` } : m[2] === 'week' ? { days: 7 * n, w: `over ${n} weeks` } : { months: m[2] === 'year' ? 12 * n : n, w: `over ${n} ${m[2]}s` }; }
  if (/\b(?:this|the|last|past|for the|on the|a) quarter\b/i.test(s)) return { months: 3, w: 'over the quarter' };
  if (/\b(?:this|last|past|for the|on the|over the|a) month\b|\bmonthly\b/i.test(s)) return { months: 1, w: 'over the month', also: /\bthis month\b/i.test(s) ? { mtd: true, w: 'since the start of the month' } : null };
  if (/\b(?:this|last|past|for the|on the|over the|a) week\b|\bweekly\b/i.test(s)) return { days: 7, w: 'over the week', also: /\bthis week\b/i.test(s) ? { wtd: true, w: 'since the last week\'s close' } : null };
  if (sp.how === 'year') return { year: new Date(sp.a).getUTCFullYear(), w: 'in ' + new Date(sp.a).getUTCFullYear() };
  if (sp.how === 'month') return { months: 1, w: 'in the month' };
  if (sp.how === 'day' || /\b(?:today|on the day|session|overnight|intraday|settled|closed)\b/i.test(s)) return { one: true, w: 'on the day' };
  return null;
}
const isRate = (s) => s.unit === '%' || s.unit === 'z', isYoy = (s) => s.unit === 'yoy' || s.unit === 'b$yoy';
const SCALE = { m$: 1e6, b$: 1e9, 'b$yoy': 1e9, k: 1e3, n: 1 };
const sameKind = (s, x) => (s.unit === '$' || s.unit === 'pts' || s.unit === 'fx' ? !x.big && x.unit !== '%' && x.unit !== 'pp' && x.unit !== 'bp' : s.unit === '%' || isYoy(s) || s.unit === 'pc' ? x.unit === '%' : !x.unit);
const yoy = (P, x) => { const d = new Date(x[0]); d.setUTCFullYear(d.getUTCFullYear() - 1); const a = at(P, d.getTime() + 3 * DAY); return a && x[0] - a[0] > 330 * DAY ? (x[1] / a[1] - 1) * 100 : null; };
const fix = (v, d = 1) => (Math.round(v * 10 ** d) / 10 ** d).toLocaleString('en-US', { maximumFractionDigits: d }), pct = (v) => `${v < 0 ? '-' : '+'}${fix(Math.abs(v))}%`;

// s: sentence, seen: the day it was written (ms), get(series) -> [[time, value]], extra: more series (a stock he asked about)
// Is this figure surely said of this price? Named just before it, nothing else in between, in the right unit.
function sure(text, s, x) {
  const m = s.re.exec(text); if (!m || m.index > x.at) return false; const gap = text.slice(m.index + m[0].length, x.at) + ' ', post = text.slice(x.end);
  if (gap.length > 60 || /[,;:|()\u2013\u2014]|\b(?:and|while|as|but|with|when|if|that|which|than|or)\b/i.test(gap)) return false;
  if (s.unit === '$') return x.unit === '%' || x.money || /\$\s?$/.test(gap) || /^\s*(?:dollars|an ounce|a barrel|per (?:ounce|barrel))/i.test(post);
  if (s.unit === 'pts') return x.unit === '%' || /^\s*(?:points?\b|on\b|in\b|by\b|after\b|at\b|last\b|yesterday|today|[.,;]|$)/i.test(post) && LEVEL.test(gap.replace(/\$\s?$/, ''));
  if (isYoy(s)) return x.v >= 1 && !/\b(?:month|monthly|core)\b/i.test(gap + post.slice(0, 40));
  return true;
}
async function check(text, o = {}) {
  const r = await test_(text, o); if (r.v === 'contradicted' && VAGUE.test(text)) return { ...r, v: 'unchecked', why: /already/.test(r.why) ? r.why + ', so this may be an older article' : "it may speak of another time or measure than JustHodl's figure" }; return r;
}
async function test_(text, o) {
  const { seen = Date.now(), get, extra = [], now = Date.now() } = o;
  const out = (v, why, own = '', series = null) => ({ v, why, own, series: series ? { n: series.n, id: series.id, chart: chartId(series) } : null });
  const A = [...extra.filter((e) => e.re.test(text)), ...named(text)], S = A.filter((x) => !aside(x, text)), N = numbers(text).filter((x) => !x.small || x.unit === '%');
  const ext = EXTREME.exec(text);
  if (!S.length) return out('unchecked', A.length ? `it isn't about ${A[0].n} itself` : "JustHodl's price and official series hold no figure for this");
  if (S.length > 1 && !ext && N.length > 1) { const parts = text.split(/;|, (?:while|but|and|as)\b|\bwhile\b|\bwhereas\b/i); if (parts.length > 1) { const R = []; for (const p of parts) if (numbers(p).length && named(p).length <= 1) R.push(await check(p, { seen, get, extra, now })); const bad = R.find((r) => r.v === 'contradicted'), good = R.filter((r) => r.v === 'confirmed'); if (bad) return bad; if (good.length && good.length === R.length) return { ...good[0], own: good.map((g) => g.own).join(' ') }; if (good.length) return out('unchecked', `only part of it could be checked: ${good.map((g) => g.own).join(' ')}`, good.map((g) => g.own).join(' '), S[0]); } }
  const s = S[0]; if (!N.length && !ext) { const after = text.slice(s.re.exec(text).index).replace(s.re, '').slice(0, 45), mv = DOWN.test(after) !== UP.test(after); if (!mv || GUESS.test(text) || s.re.exec(text).index > 45 || text.length > 140) return out('unchecked', 'it gives no figure to check'); }
  const guess = (x) => GUESS.test(text.slice(0, x.at)) || /^\W{0,2}(?:\w+ ){0,2}(?:target|forecast|by (?:20(?:2[7-9]|[3-9]\d)|year-?end|next))/i.test(text.slice(x.end)), F = N.filter((x) => !guess(x)); if (N.length && !F.length || !N.length && GUESS.test(text)) return out('unchecked', 'it is a forecast or an opinion');
  if (dates(text).some((d) => utc(d.y, d.m - 1, d.d || 1) > now) || new RegExp(`\\bin (?:${new Date(now).getUTCFullYear() + 1}|20[3-9]\\d)\\b`).test(text)) return out('unchecked', 'it speaks of a day still to come');
  let P; try { P = await get(s); } catch (e) { P = null; } if (!P || P.length < 3) return out('unchecked', `${s.n} couldn't be read just now`);
  P = P.filter((x) => x[0] <= now + DAY); const sp = span(text, seen), last = P[P.length - 1], gap = Math.max(1, (last[0] - P[Math.max(0, P.length - 6)][0]) / 5 / DAY), slow = gap > 5;
  if (sp.a > last[0] + (slow ? 70 : 6) * DAY) return out('unchecked', `JustHodl's ${s.n} ends on ${day(last[0])}, before the day it speaks of`);
  if (sp.b < P[0][0]) return out('unchecked', `JustHodl's ${s.n} starts on ${day(P[0][0])}, after the day it speaks of`);
  // "the highest since 2008"
  if (ext) {
    const hi = /high|strong/i.test(ext[1]), end = at(P, sp.b + DAY - 1) || last; let from;
    if (ext[3]) { const mo = ext[2] ? dates(`${ext[2]} ${ext[3]}`)[0] : null; from = mo ? utc(mo.y, mo.m, 1) : utc(+ext[3] + 1, 0, 1); } else { const n = NUMW[String(ext[4]).toLowerCase()] || +ext[4], d = new Date(end[0]); if (/week/i.test(ext[5])) from = end[0] - n * 7 * DAY; else { d.setUTCMonth(d.getUTCMonth() - n * (/year/i.test(ext[5]) ? 12 : /decade/i.test(ext[5]) ? 120 : 1)); from = d.getTime(); } }
    if (from < P[0][0] - 40 * DAY) return out('unchecked', `JustHodl's ${s.n} only starts on ${day(P[0][0])}`);
    const V = (x) => (isYoy(s) ? yoy(P, x) : x[1]), I = P.filter((x) => x[0] >= from && x[0] <= end[0]).map((x) => [x[0], V(x)]).filter((x) => x[1] !== null); if (I.length < 3) return out('unchecked', 'too few readings in that span');
    const top = I.reduce((a, c) => ((hi ? c[1] > a[1] : c[1] < a[1]) ? c : a)), near = I.filter((x) => x[0] >= end[0] - (slow ? 45 : 8) * DAY), mine = near.reduce((a, c) => ((hi ? c[1] > a[1] : c[1] < a[1]) ? c : a)), ok = Math.abs(mine[1] - top[1]) <= Math.abs(top[1]) * .003 + (isRate(s) ? .02 : 0), sh = (v) => (isYoy(s) ? pct(v) : show(s, v));
    if (!ok && (o.timeless && !sp.exact || /[,;:]/.test(text.slice(0, ext.index)) || s.re.exec(text).index > ext.index)) return out('unchecked', 'JustHodl has another reading in between, but it may speak of something else', `${s.n} was ${sh(top[1])} on ${day(top[0])}.`, s);
    return ok ? out('confirmed', `the ${hi ? 'highest' : 'lowest'} in JustHodl's data since ${day(from)}`, `${s.n}: ${sh(mine[1])} on ${day(mine[0])}, the ${hi ? 'highest' : 'lowest'} since ${day(from)}.`, s) : out('contradicted', `JustHodl has a ${hi ? 'higher' : 'lower'} reading in between`, `${s.n} was ${sh(top[1])} on ${day(top[0])}, against ${sh(mine[1])} on ${day(mine[0])}.`, s);
  }
  // levels and moves: each figure that can belong to this series
  const lo = text.toLowerCase(); let best = null, good = 0; const rank = { contradicted: 3, confirmed: 2, unchecked: 1 };
  for (const x of F) {
    const before = text.slice(Math.max(0, x.at - 40), x.at), moveish = /^(?:%|bp|pp)$/.test(x.unit) && ((DOWN.test(before) || UP.test(before)) && !/\bto\s+(?:a |about |around |just |nearly )?\$?$/i.test(before) || /^\s*(?:lower|higher|gain|drop|decline|rise|fall|increase|decrease|loss|jump|slide)\b/i.test(text.slice(x.end)));
    let r = null;
    if (moveish && !isYoy(s) && (x.unit === '%' && !isRate(s) && s.unit !== 'pc' || (x.unit === 'bp' || x.unit === 'pp') && (isRate(s) || s.unit === 'pc'))) r = movedBy(s, P, x, before, text.slice(x.end, x.end + 40), stretchOf(text, x, sp), sp, slow, out);
    else if (sameKind(s, x) && (LEVEL.test(before) || !moveish || isYoy(s))) r = stoodAt(s, P, x, sp, slow, out, text);
    if (r && r.v === 'contradicted' && (o.timeless && !sp.exact || !sure(text, s, x))) r = { ...r, v: 'unchecked', why: "it may speak of another time or measure than JustHodl's figure" };
    if (r && r.v === 'confirmed') good++; if (r && (!best || rank[r.v] > rank[best.v])) best = r;
  }
  if (!best && !N.length) { const st = stretch(text, sp); if (st) { const c = changed(s, P, st, sp); if (c) { const dn = DOWN.test(text.slice(s.re.exec(text).index).replace(s.re, '').slice(0, 45)), ok = dn ? c.v < 0 : c.v > 0, flat = Math.abs(c.v) < (isRate(s) ? .02 : .15); if (!flat) return out(ok ? 'confirmed' : 'unchecked', ok ? 'the same direction' : "JustHodl's figure went the other way, maybe over other days", c.text, s); } } }
  if (best && best.v === 'confirmed' && good < F.length) return { ...best, v: 'unchecked', part: true, why: 'only part of it could be checked, and that part is the same in JustHodl' };
  return best || out('unchecked', 'no figure in it matches one JustHodl holds');
}
function stoodAt(s, P, x, sp, slow, out, text) {
  const V = (p) => (isYoy(s) ? yoy(P, p) : p[1]), pad = (sp.exact ? 0 : 3) * DAY, k = SCALE[s.unit]; let v = x.v; if (k) v /= k;
  let I = sp.how === 'day' && !slow ? [at(P, sp.b + DAY - 1)].filter((p) => p && sp.b - p[0] < 5 * DAY) : P.filter((p) => p[0] >= sp.a - pad && p[0] <= sp.b + pad + DAY - 1); if (!I.length || slow && !sp.exact) { const e = at(P, sp.b + DAY); I = slow ? P.filter((p) => p[0] <= sp.b).slice(-2) : e && sp.b - e[0] < 7 * DAY ? [e] : []; }
  const L = I.map((p) => [p[0], V(p)]).filter((p) => p[1] !== null); if (!L.length) return out('unchecked', `no ${s.n} reading near that day`);
  const lo = L.reduce((a, c) => (c[1] < a[1] ? c : a)), hi = L.reduce((a, c) => (c[1] > a[1] ? c : a)), sh = (n) => (isYoy(s) ? `${pct(n)} from a year earlier` : show(s, n)), step = x.step / (k || 1) / 2;
  const tol = isRate(s) || isYoy(s) || s.unit === 'pc' ? Math.max(step, slow || s.unit !== '%' ? .13 : .06) : Math.max(step, Math.abs(v) * .006), jumpy = (s.id === '^VIX' ? 5 : 1) * (/\b(?:hit|touch|intraday|as (?:high|low) as|peak|spike)/i.test(text) ? 1.7 : 1), far = (isRate(s) || isYoy(s) || s.unit === 'pc' ? .3 : Math.abs(v) * .03) * jumpy, off = v < lo[1] ? lo[1] - v : v > hi[1] ? v - hi[1] : 0;
  const own = L.length === 1 || lo[1] === hi[1] ? `${s.n}: ${sh(L[L.length - 1][1])} on ${day(L[L.length - 1][0])}.` : `${s.n}: between ${sh(lo[1])} (${day(lo[0])}) and ${sh(hi[1])} (${day(hi[0])}) at the close.`;
  if (/\b(?:above|over|more than|topp\w+|at least|exceed\w*)\s+\$?$/i.test(text.slice(0, x.at)) ) return hi[1] >= v - tol ? out('confirmed', 'the same in JustHodl', own, s) : out(hi[1] < v - far ? 'contradicted' : 'unchecked', 'JustHodl shows less', own, s);
  if (/\b(?:fall|fell|drop|slip|slid|sink|sank|dip|break|broke|crash|tumbl|plung)\w*\s+(?:back )?(?:below|under)\s+\$?$/i.test(text.slice(0, x.at)) && hi[1] < v - far) return out('contradicted', 'JustHodl had it below that already', own, s);
  if (/\b(?:below|under|less than)\s+\$?$/i.test(text.slice(0, x.at))) return lo[1] <= v + tol ? out('confirmed', 'the same in JustHodl', own, s) : out(lo[1] > v + far ? 'contradicted' : 'unchecked', 'JustHodl shows more', own, s);
  if (off <= tol) return out('confirmed', 'the same in JustHodl', own, s);
  if (off > Math.max(far, tol * 2)) return (isPlausible(s, v, lo[1], hi[1]) ? out('contradicted', 'JustHodl shows another figure', own, s) : out('unchecked', "the figure doesn't look like this price or rate", own, s));
  return out('unchecked', "close to JustHodl's figure, but not the same (a different contract, hour or source can do that)", own, s);
}
// a figure ten times away is about something else (an amount, a count), not a wrong price
const isPlausible = (s, v, lo, hi) => (isRate(s) || isYoy(s) || s.unit === 'pc' ? Math.abs(v) < 25 : v > lo / 2.5 && v < hi * 2.5);
function changed(s, P, st, sp) {
  const end = at(P, sp.how === 'year' && !st.from ? sp.b + DAY - 1 : sp.b + DAY - 1); if (!end || sp.b - end[0] > 8 * DAY && end !== P[P.length - 1]) return null; let a;
  const d = new Date(end[0]);
  if (st.one) a = P[P.indexOf(end) - 1]; else if (st.mtd) a = at(P, utc(d.getUTCFullYear(), d.getUTCMonth(), 1) - 1); else if (st.wtd) a = at(P, Date.parse(day(end[0])) - (new Date(end[0]).getUTCDay() || 7) * DAY); else if (st.ytd) a = at(P, utc(d.getUTCFullYear(), 0, 1) - 1); else if (st.year) a = at(P, utc(st.year, 0, 1) - 1); else if (st.from) a = P.find((p) => p[0] >= st.from); else if (st.days) a = at(P, end[0] - st.days * DAY); else { const e = new Date(end[0]); e.setUTCMonth(e.getUTCMonth() - st.months); a = at(P, e.getTime()); }
  if (!a || a === end) return null; const v = isRate(s) || s.unit === 'pc' ? end[1] - a[1] : (end[1] / a[1] - 1) * 100;
  return { v, a, end, text: `${s.n} went from ${show(s, a[1])} (${day(a[0])}) to ${show(s, end[1])} (${day(end[0])}), ${isRate(s) || s.unit === 'pc' ? `${v < 0 ? '-' : '+'}${fix(Math.abs(v), 2)} points` : pct(v)}.` };
}
// "rose 0.3% on Thursday ... its best month": the words next to the figure say over what time, the rest of the sentence only when they don't
function stretchOf(text, x, sp) { const cut = text.slice(Math.max(0, x.at - 45), x.end + 45).replace(/^\S*\s/, ''), own = span(cut, sp.b), st = stretch(cut, own.exact ? own : { how: '' }); return st || (stretch(text, sp) ? { ...stretch(text, sp), far: true } : null); }
function movedBy(s, P, x, pre, post, st, sp, slow, out) {
  if (st && st.also) { const [a, b] = [st, st.also].map((t) => movedBy(s, P, x, pre, post, { ...t, also: null }, sp, slow, out)); return a.v === 'confirmed' ? a : b.v === 'confirmed' ? b : a.v === b.v ? a : a.v === 'contradicted' ? b : a; }
  if (!st) return out('unchecked', "it doesn't say over what time");
  if (st.one && slow) return out('unchecked', `${s.n} isn't a daily figure`);
  const c = changed(s, P, st, sp); if (!c) return out('unchecked', `no ${s.n} readings for that span`);
  const near = DOWN.test(pre) !== UP.test(pre) ? pre : pre + post, dn = DOWN.test(near) && !UP.test(near), up = UP.test(near) && !DOWN.test(near), size = Math.abs(x.unit === 'bp' ? x.v / 100 : x.v), want = dn ? -size : up ? size : x.v, rate_ = isRate(s) || s.unit === 'pc';
  const tol = rate_ ? Math.max(.04, size * .15) : Math.max(st.one ? .35 : st.days ? 1 : 1.6, size * .12), off = Math.abs(c.v - want), far = Math.max(rate_ ? .15 : st.one ? 1 : 3, size * .45), other = Math.sign(c.v) !== Math.sign(want) && Math.abs(c.v) > (rate_ ? .05 : .5);
  if (off <= tol) return out('confirmed', `the same ${st.w}`, c.text, s);
  if (/\b(?:more than|over|at least|above)\s+\$?$/i.test(pre) && Math.sign(c.v) === Math.sign(want) && Math.abs(c.v) >= size) return out(Math.abs(c.v) < size * 1.6 + 1 ? 'confirmed' : 'unchecked', `the same ${st.w}`, c.text, s);
  if (st.far || !(dn || up)) return out('unchecked', "it doesn't say clearly over what time or which way", c.text, s);
  if (off > far || other && off > tol * 1.5) return out('contradicted', `JustHodl shows another move ${st.w}`, c.text, s);
  return out('unchecked', `near JustHodl's move ${st.w}, but not the same (it may count from another hour or day)`, c.text, s);
}
module.exports = { check, span, stretch, stretchOf, GUESS, VAGUE };
