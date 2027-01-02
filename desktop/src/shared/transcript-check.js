/* transcript-check: is a written-out video right? (Khalid, 2026-12-27: "same for youtube transcript make sure its accurate. Accuracy
   is very very important there".) Two readings of the same video are laid side by side; where they differ on a number, a name or a
   ticker the place is marked with its time and what the other reading heard. The words themselves are never changed here: a mark
   says "this may have been written down wrong", never "the speaker is wrong". It also tells whether the words reach over the whole
   video. Pure arithmetic: no page, no app, no network. Used by the Windows app, its tests and desktop/measure. */
(function (root, make) { if (typeof module === 'object' && module.exports) module.exports = make(); else root.JHTranscriptCheck = make(); })(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var ONES = { zero: 0, oh: 0, one: 1, two: 2, three: 3, four: 4, five: 5, six: 6, seven: 7, eight: 8, nine: 9, ten: 10, eleven: 11, twelve: 12, thirteen: 13, fourteen: 14, fifteen: 15, sixteen: 16, seventeen: 17, eighteen: 18, nineteen: 19 };
  var TENS = { twenty: 20, thirty: 30, forty: 40, fourty: 40, fifty: 50, sixty: 60, seventy: 70, eighty: 80, ninety: 90 };
  var BIG = { thousand: 1e3, million: 1e6, billion: 1e9, trillion: 1e12 }, SHORT = { k: 'thousand', m: 'million', mm: 'million', mn: 'million', b: 'billion', bn: 'billion', t: 'trillion', tn: 'trillion' };
  var ORD = { first: 1, second: 2, third: 3, fourth: 4, fifth: 5, sixth: 6, seventh: 7, eighth: 8, ninth: 9, tenth: 10, eleventh: 11, twelfth: 12, thirteenth: 13, fourteenth: 14, fifteenth: 15, sixteenth: 16, seventeenth: 17, eighteenth: 18, nineteenth: 19, twentieth: 20, thirtieth: 30 };
  var MONEY = { $: 'dollar', '€': 'euro', '£': 'pound', '¥': 'yen' };
  var UNIT = { percent: 'percent', per_cent: 'percent', dollar: 'dollar', dollars: 'dollar', bucks: 'dollar', buck: 'dollar', euro: 'euro', euros: 'euro', pound: 'pound', pounds: 'pound', yen: 'yen', cent: 'cent', cents: 'cent', basis: 'basis', thousand: 'thousand', thousands: 'thousand', million: 'million', millions: 'million', billion: 'billion', billions: 'billion', trillion: 'trillion', trillions: 'trillion', times: 'x', x: 'x' };
  var OPEN = { gonna: 'going to', wanna: 'want to', gotta: 'got to', kinda: 'kind of', cannot: 'can not', okay: 'ok', alright: 'all right', yeah: 'yes', yep: 'yes', vs: 'versus', mr: 'mister', dr: 'doctor', etc: 'et cetera', '&': 'and' };
  var FILL = /^(?:uh+|um+|uhm|erm?|hm+|mm+|mhm|ah)$/;

  // text -> [{w, from, to, num, up}]: w is how the word sounds, whatever way it is written ("$2.5 million" and "two point five million dollars" are the same)
  function sounds(text) {
    var raw = [], re = /[$€£¥]?\d+(?:[,.]\d+)*(?:st|nd|rd|th)?|(?:\p{Lu}\.){2,}\p{Lu}?|\p{Lu}&\p{Lu}(?:\p{Lu})?|[\p{L}]+(?:['’][\p{L}]+)*|[%&$€£¥]/gu, m, s = String(text || '');
    while ((m = re.exec(s))) raw.push({ t: m[0], from: m.index, to: m.index + m[0].length });
    var out = [], i = 0, put = function (w, a, b, num, up) { out.push({ w: w, from: a.from, to: b.to, num: !!num, up: !!up }); };
    var low = function (k) { return raw[k] ? raw[k].t.toLowerCase().replace(/’/g, "'") : ''; }, near = function (k) { return raw[k + 1] && raw[k + 1].from - raw[k].to <= 1; };
    var digits = function (k) { var x = raw[k] && /^([$€£¥]?)(\d[\d,.]*?)(st|nd|rd|th)?$/.exec(raw[k].t); return x ? { money: x[1], v: x[2].replace(/,(?=\d{3}(?:\D|$))/g, ''), ord: !!x[3] } : null; };
    // a number said in words from raw[k]: {v, end}
    function spoken(k) {
      var a = low(k), at = k, v = null;
      if (!(a in ONES) && !(a in TENS) && !(a === 'a' && /^(?:hundred|thousand|million|billion|trillion)$/.test(low(k + 1)))) return null;
      if (a === 'oh' || (a === 'a' && low(k + 1) !== 'hundred')) return null;
      var two = function (p) { var t = low(p); if (t in TENS) { var o = ONES[low(p + 1)]; return o > 0 && o < 10 && near(p) ? [TENS[t] + o, p + 2] : [TENS[t], p + 1]; } if (t in ONES && t !== 'oh') return [ONES[t], p + 1]; return null; };
      var g = a === 'a' ? [1, k + 1] : two(k); if (!g) return null;
      v = g[0]; at = g[1];
      if ((v === 19 || v === 20) && (two(at) || [0])[0] >= 10 && near(at - 1)) { var y = two(at); return { v: String(v * 100 + y[0]), end: y[1] }; }           // nineteen ninety six, twenty twenty
      if (low(at) === 'hundred') { v *= 100; at++; var r = low(at) === 'and' ? two(at + 1) : two(at); if (r) { v += r[0]; at = r[1]; } }
      if (low(at) === 'point' && (low(at + 1) in ONES || low(at + 1) in TENS || /^\d+$/.test(low(at + 1)))) {
        var d = ''; at++;
        while (low(at) in ONES || low(at) in TENS || (!d && /^\d+$/.test(low(at)))) { if (low(at) in TENS) { var q = two(at); d += q[0]; at = q[1]; } else { d += low(at) in ONES ? ONES[low(at)] : low(at); at++; } if (d.length > 4) break; }
        return { v: String(v) + '.' + d, end: at };
      }
      return { v: String(v), end: at };
    }
    while (i < raw.length) {
      var r = raw[i], w = low(i), D = digits(i), S = D ? null : spoken(i), start = i;
      if (D || S) {
        var v = D ? D.v.replace(/\.$/, '') : S.v, cur = D && D.money ? MONEY[D.money] : '', end = D ? i + 1 : S.end;
        if (/\./.test(v) && (v.match(/\./g) || []).length === 1) v = v.replace(/0+$/, '').replace(/\.$/, '');
        if (D && low(end) === 'point' && /^\d+$/.test(low(end + 1))) { v += '.' + low(end + 1); end += 2; }
        if (low(end) === 'and' && low(end + 1) === 'a' && low(end + 2) === 'half' && /^\d+$/.test(v)) { v += '.5'; end += 3; }
        // "six hundred thousand", "$600,000" and "$600K" are one number; so are "four dollars and fifty three cents" and "$4.53"
        var th = low(end) === 'thousand' || (raw[end] && raw[end].from === raw[end - 1].to && low(end) === 'k' && !/^-/.test(s.slice(raw[end].from - 1)) && (cur || +v >= 5) && !/^(?:filings?|reports?|forms?)$/.test(low(end + 1)));
        if (th) {
          v = String(+(+v * 1000).toFixed(6)); end++;
          var rest = low(end) === 'and' ? spoken(end + 1) : spoken(end) || (digits(end) && !digits(end).money ? { v: digits(end).v, end: end + 1 } : null);
          if (rest && +rest.v < 1000 && !(low(rest.end) in BIG) && +v % 1000 === 0 && /^\d+$/.test(rest.v)) { v = String(+v + +rest.v); end = rest.end; }
        }
        var paid = /^dollars?$/.test(low(end)) && !cur, c1 = paid && /^\d+$/.test(v) ? (low(end + 1) === 'and' ? end + 2 : end + 1) : 0, ct = c1 ? spoken(c1) || (digits(c1) ? { v: digits(c1).v, end: c1 + 1 } : null) : null;
        if (ct && +ct.v > 0 && +ct.v < 100 && /^cents?$/.test(low(ct.end))) { v = String(+(+v + ct.v / 100).toFixed(2)); cur = 'dollar'; end = ct.end + 1; }
        put(v, raw[start], raw[end - 1], true); i = end;
        // what it counts: million, percent, dollars
        var nx = low(i), tight = raw[i] && raw[i].from === raw[i - 1].to;
        if (S && nx === 'million' && spoken(i + 1)) {                                         // one million eight hundred ninety seven thousand
          var m2 = spoken(i + 1), e2 = low(m2.end) === 'thousand' ? m2.end + 1 : 0, m3 = e2 ? spoken(e2) : null;
          if (e2) { if (m3 && +m3.v < 1000) e2 = m3.end; out[out.length - 1] = { w: String(+v * 1e6 + m2.v * 1000 + (m3 && +m3.v < 1000 ? +m3.v : 0)), from: raw[start].from, to: raw[e2 - 1].to, num: true, up: false }; i = e2; nx = low(i); }
        }
        if (nx in BIG) { put(nx, raw[i], raw[i], false); i++; } else if (tight && (cur || /^(?:mm|mn|bn|tn|b|k)$/.test(nx)) && nx in SHORT) { put(SHORT[nx], raw[i], raw[i], false); i++; }
        if (cur) put(cur, raw[start], raw[start], false);
        continue;
      }
      if (w === '%') { put('percent', r, r); i++; continue; }
      if (w in ORD && w !== 'second') { put(String(ORD[w]), r, r, true); i++; continue; }
      if (w === 'second') { put('2', r, r, false); i++; continue; }
      if (w === 'per' && low(i + 1) === 'cent') { put('percent', r, raw[i + 1]); i += 2; continue; }
      if (w in UNIT) { put(UNIT[w], r, r); i++; continue; }
      if (w in MONEY) { put(MONEY[w], r, r); i++; continue; }
      if (FILL.test(w)) { i++; continue; }
      if (/^(?:\p{Lu}\.){2,}\p{Lu}?$/u.test(r.t) || /^\p{Lu}&\p{Lu}/u.test(r.t)) { put(w.replace(/[.&]/g, ''), r, r, false, true); i++; continue; }
      // letters said one by one: E B I T D A, S and P
      if (/^\p{L}$/u.test(r.t) && raw[i + 1]) {
        var j = i, l = '';
        while (raw[j] && (/^\p{Lu}$/u.test(raw[j].t) || (j === i && /^\p{L}$/u.test(raw[j].t)) || (l && /^(?:and|&)$/.test(low(j)) && raw[j + 1] && /^\p{Lu}$/u.test(raw[j + 1].t))) && (j === i || raw[j].from - raw[j - 1].to <= 2)) { if (/^\p{L}$/u.test(raw[j].t)) l += raw[j].t.toLowerCase(); j++; }
        if (l.length > 1 && l !== 'ia') {
          put(l, r, raw[j - 1], false, true); i = j; continue;
        }
        if (w === 'q' && digits(i + 1) && /^[1-4]$/.test(raw[i + 1].t) && raw[i + 1].from - r.to <= 1) { put('q' + raw[i + 1].t, r, raw[i + 1], true); i += 2; continue; }
      }
      var up = /^\p{Lu}{2,}s?$/u.test(r.t), cap = /^\p{Lu}/u.test(r.t);
      if (w in OPEN) { OPEN[w].split(' ').forEach(function (x) { put(x, r, r); }); i++; continue; }
      var c = /^(.+?)('re|'ve|'ll|'d|n't|'m)$/.exec(w);
      if (c) { put(w === "won't" ? 'will' : w === "can't" ? 'can' : c[1], r, r); put({ "'re": 'are', "'ve": 'have', "'ll": 'will', "'d": 'would', "n't": 'not', "'m": 'am' }[c[2]], r, r); i++; continue; }
      if (/^(?:it|that|what|there|here|he|she|who|where|let|how)'s$/.test(w)) { put(w.slice(0, -2), r, r); put(w === "let's" ? 'us' : 'is', r, r); i++; continue; }
      put(w.replace(/'/g, ''), r, r, false, up); if (cap) out[out.length - 1].cap = true;
      i++;
    }
    return out;
  }

  // two lists of words -> pairs of runs [[a0, a1, b0, b1, same]]: long lists are tied together at three-word runs that stand once in each
  function align(A, B) {
    var a = A.map(function (x) { return x.w; }), b = B.map(function (x) { return x.w; }), ties = [];
    var once = function (l) { var m = new Map(); for (var i = 0; i + 2 < l.length; i++) { var k = l[i] + ' ' + l[i + 1] + ' ' + l[i + 2]; m.set(k, m.has(k) ? -1 : i); } return m; };
    var ma = once(a), mb = once(b), cand = [];
    ma.forEach(function (i, k) { var j = mb.get(k); if (i >= 0 && j >= 0) cand.push([i, j]); });
    cand.sort(function (x, y) { return x[0] - y[0]; });
    var tails = [], prev = new Array(cand.length);                                             // the longest run of ties that keeps the order in both
    cand.forEach(function (c, n) { var lo = 0, hi = tails.length; while (lo < hi) { var mid = (lo + hi) >> 1; if (cand[tails[mid]][1] < c[1]) lo = mid + 1; else hi = mid; } prev[n] = lo ? tails[lo - 1] : -1; tails[lo] = n; });
    for (var n = tails.length ? tails[tails.length - 1] : -1; n >= 0; n = prev[n]) ties.push(cand[n]);
    ties.reverse();
    var ops = [], add = function (a0, a1, b0, b1, same) { var l = ops[ops.length - 1]; if (a0 === a1 && b0 === b1) return; if (l && l[4] === same) { l[1] = a1; l[3] = b1; } else ops.push([a0, a1, b0, b1, same]); };
    function fill(a0, a1, b0, b1) {
      while (a0 < a1 && b0 < b1 && a[a0] === b[b0]) { add(a0, a0 + 1, b0, b0 + 1, true); a0++; b0++; }
      var tail = 0; while (a0 < a1 && b0 < b1 && a[a1 - 1] === b[b1 - 1]) { a1--; b1--; tail++; }
      var p = a1 - a0, q = b1 - b0;
      if (p && q && p * q <= 9e6) {
        var W = q + 1, D = new Uint32Array((p + 1) * W), i, j;
        for (i = 0; i <= p; i++) D[i * W] = i * 3; for (j = 0; j <= q; j++) D[j] = j * 3;
        for (i = 1; i <= p; i++) for (j = 1; j <= q; j++) D[i * W + j] = Math.min(D[(i - 1) * W + j - 1] + (a[a0 + i - 1] === b[b0 + j - 1] ? 0 : 4), D[(i - 1) * W + j] + 3, D[i * W + j - 1] + 3);
        var path = []; i = p; j = q;
        while (i || j) {
          var here = D[i * W + j];
          if (i && j && here === D[(i - 1) * W + j - 1] + (a[a0 + i - 1] === b[b0 + j - 1] ? 0 : 4)) { path.push([i - 1, i, j - 1, j, a[a0 + i - 1] === b[b0 + j - 1]]); i--; j--; } else if (i && here === D[(i - 1) * W + j] + 3) { path.push([i - 1, i, j, j, false]); i--; } else { path.push([i, i, j - 1, j, false]); j--; }
        }
        path.reverse().forEach(function (o) { add(a0 + o[0], a0 + o[1], b0 + o[2], b0 + o[3], o[4]); });
      } else add(a0, a1, b0, b1, false);
      if (tail) add(a1, a1 + tail, b1, b1 + tail, true);
    }
    var ia = 0, ib = 0;
    ties.forEach(function (t) { if (t[0] < ia || t[1] < ib) return; fill(ia, t[0], ib, t[1]); add(t[0], t[0] + 1, t[1], t[1] + 1, true); ia = t[0] + 1; ib = t[1] + 1; });
    fill(ia, a.length, ib, b.length);
    // "health care" and "healthcare", "one fifty" and "150": written apart, said the same
    return ops.map(function (o) { return !o[4] && o[1] > o[0] && o[3] > o[2] && a.slice(o[0], o[1]).join('') === b.slice(o[2], o[3]).join('') ? [o[0], o[1], o[2], o[3], true] : o; });
  }

  // ---- where a reading may be wrong
  var UNITS = { percent: 1, dollar: 1, euro: 1, pound: 1, yen: 1, cent: 1, basis: 1, thousand: 1, million: 1, billion: 1, trillion: 1, x: 1 };
  // words that turn a market sentence round: heard differently, they matter as much as a number
  var TURN = /^(?:not|no|never|none|without|up|down|higher|lower|high|low|above|below|over|under|more|less|rise|rises|rising|rose|risen|fall|falls|falling|fell|fallen|increase|increased|decrease|decreased|buy|buying|sell|selling|long|short|bull|bullish|bear|bearish|inflow|inflows|outflow|outflows|gain|gains|loss|losses|widen|widened|widening|tighten|tightened|tightening|narrow|narrowed|steeper|flatter|inflation|deflation|before|after)$/;
  var SMALL = /^(?:a|an|the|of|to|in|on|at|for|and|or|but|is|are|was|were|be|it|its|that|this|so|you|we|i|they|he|she|with|as|by|just|like|know|ok|yes|well|now|have|has|had|do|does|did|not|will|would|can|there|here|what|when|if|then|than|from|our|your|their|my|me|us|them|him|her|all|one|kind|sort|going|got|get|right|mean|really|very|about|because|which|who|how|also|up|out)$/;
  // market names and terms that readings often write some other way. Left: what the wrong writings look like. Right: the right one.
  var TERMS = [
    [/\b(?:Wick(?:h)?off|Wycoff|Wykoff|Wyckov|Wyckhoff|Wikoff|Wickcoff|Weikoff|Whitecough|Wyk+off?|Wycough)\b/gi, 'Wyckoff'], [/\b(?:Pozar|Pozsar's|Posar|Pozzar|Poznar|Pozner)\b(?!')/g, 'Pozsar'], [/\bMinski(?:'s)?\b/gi, 'Minsky'],
    [/\b(?:Merling|Mehrlin|Marling|Merlin)\b(?= (?:calls|says|said|wrote|money))/g, 'Mehrling'], [/\bSO FOR\b|\bSo for rates?\b|\bsofer(?: rate)?\b|\bSOFA rate\b|\bsofa rate\b/gi, 'SOFR'], [/\bB\.?T\.?F\.?B\b/g, 'BTFP'],
    [/\b(?:Euro dollar|euro dollar)s? (?=futures?|system|market|curve)/g, 'eurodollar '], [/\b(?:repo|re-?po) ?(?:fas?ility)\b/gi, 'repo facility'], [/\b(?:Fibonacchi|Fibonnaci|Fibanacci|Fibonachi)\b/gi, 'Fibonacci'], [/\b(?:Bollenger|Bolinger|Ballinger|Bowlinger|Bollinger's) bands?\b/gi, 'Bollinger bands'],
    [/\b(?:contengo|cantango|con tango|contago)\b/gi, 'contango'], [/\b(?:backward ation|backwardization)\b/gi, 'backwardation'], [/\b(?:steep ener|steepner)\b/gi, 'steepener'], [/\b(?:non-?farm|non farm) pay ?rules?\b/gi, 'nonfarm payrolls'], [/\b(?:tee bills?|tea bills?)\b/gi, 'T-bills'],
    [/\b(?:bays(?:es|is)|bases) points?\b/gi, 'basis points'], [/\bquantitative (?:titan(?:ing)?|tight(?:ing|en))\b/gi, 'quantitative tightening'], [/\b(?:Jay|Jerome|J) (?:Powel|Pal|Pole)\b/g, 'Jerome Powell'], [/\b(?:Heico Seki|Ichi ?moku|Itchy moku)\b/gi, 'Ichimoku'], [/\b(?:stag inflation|stackflation|stagflotation)\b/gi, 'stagflation'],
    [/\b(?:Triffen|Triffin's|Tryphon|Griffin) dilemma\b/gi, 'Triffin dilemma'], [/\b(?:Canton|Cantillion|Cantilon) effect\b/gi, 'Cantillon effect'], [/\b(?:Dow|Dowel) theory\b/g, null], [/\bcovenant light\b/gi, 'covenant-lite'], [/\b(?:Ether(?:ium|eum)|Etherium)\b(?<!Ethereum)/gi, 'Ethereum'], [/\b(?:Pal ?antir|Palentir|Pallantir|Palanteer)\b(?<!Palantir)/gi, 'Palantir'], [/\bIn ?vidia\b/g, 'Nvidia'],
  ].filter(function (t) { return t[1]; });

  // lines [[ms, text]] -> their words with where they stand and about when they are said
  function placed(lines, seconds) {
    var out = [];
    (lines || []).forEach(function (l, n) {
      var next = lines[n + 1] ? lines[n + 1][0] : Math.max(l[0] + String(l[1]).length * 62, seconds ? Math.min(seconds * 1000, l[0] + String(l[1]).length * 90) : 0), long = Math.max(1, String(l[1]).length), span = Math.max(0, Math.min(next - l[0], long * 110));
      sounds(l[1]).forEach(function (w) { w.line = n; w.ms = Math.round(l[0] + span * w.from / long); out.push(w); });
    });
    return out;
  }
  var near1 = function (a, b) {                                                               // how many letters differ, as a share of the longer word
    var p = a.length, q = b.length, row = [], i, j; for (j = 0; j <= q; j++) row[j] = j;
    for (i = 1; i <= p; i++) { var d = row[0]; row[0] = i; for (j = 1; j <= q; j++) { var k = row[j]; row[j] = Math.min(row[j] + 1, row[j - 1] + 1, d + (a[i - 1] === b[j - 1] ? 0 : 1)); d = k; } }
    return row[q] / Math.max(1, p, q);
  };
  // how a name sounds, roughly: "Monro" and "Monroe", "SG&A" and "SGNA" are two ways to write one sound, so no doubt about what was said
  var ear = function (x) { return x.toLowerCase().replace(/(\p{L})&(\p{L})/gu, '$1n$2').replace(/[^a-z0-9]/g, '').replace(/ph/g, 'f').replace(/ght/g, 't').replace(/wh/g, 'w').replace(/c(?=[eiy])/g, 's').replace(/ck|qu|[cq]/g, 'k').replace(/x/g, 'ks').replace(/z/g, 's').replace(/y/g, 'i').replace(/e(?=s?$)/g, '').replace(/(.)\1+/g, '$1').replace(/[aeiou]+/g, 'a').replace(/s$/, ''); };
  var ROMAN = { i: 1, ii: 2, iii: 3, iv: 4, v: 5 };
  // lines as they are kept, and a second reading of the same sound as lines or caption pieces -> what to mark. Nothing is changed.
  // -> {doubts:[{line, from, to, at, said, maybe, kind, why}], agree: share of the words both wrote the same, compared: how many}
  function compare(lines, second, opt) {
    opt = opt || {};
    var A = placed(lines, opt.seconds), B = placed(second.map(function (s) { return s.length > 2 ? [s[0], s[2]] : s; }), opt.seconds), ops = align(A, B), doubts = [], marks = [], same = 0, all = 0;
    var text = function (list, src, i, j) { var o = [], l = -1; for (var k = i; k < j; k++) { if (list[k].line !== l) { o.push([list[k].line, list[k].from, list[k].to]); l = list[k].line; } else o[o.length - 1][2] = Math.max(o[o.length - 1][2], list[k].to); } return o.map(function (x) { return src(x[0]).slice(x[1], x[2]); }).join(' '); };
    var sa = function (n) { return String(lines[n][1]); }, sb = function (n) { var s = second[n]; return String(s.length > 2 ? s[2] : s[1]); };
    var starts = function (list, src, k) { var before = src(list[k].line).slice(0, list[k].from).trimEnd(); return !before || /[.!?:"“]$/.test(before); };
    var name = function (list, src, k) { return (list[k].cap && !starts(list, src, k) && !SMALL.test(list[k].w)) || false; };
    ops.forEach(function (o) {
      var a0 = o[0], a1 = o[1], b0 = o[2], b1 = o[3]; all += Math.max(a1 - a0, b1 - b0);
      if (o[4]) { same += a1 - a0; return; }
      if (a1 - a0 > 40 || b1 - b0 > 40) return;                                               // one of the two has nothing here: coverage tells of that, not a doubt
      // a word that only grew an "s", or a small word more or less, changes nothing
      var numA = A.slice(a0, a1).some(function (w) { return w.num || UNITS[w.w]; }), numB = B.slice(b0, b1).some(function (w) { return w.num || UNITS[w.w]; }), kind = '';
      var ai = [], bi = [], k; for (k = a0; k < a1; k++) ai.push(k); for (k = b0; k < b1; k++) bi.push(k);
      if (numA || numB) {
        var va = ai.filter(function (i) { return A[i].num || UNITS[A[i].w]; }).map(function (i) { return A[i].w; }).join(' '), vb = bi.filter(function (i) { return B[i].num || UNITS[B[i].w]; }).map(function (i) { return B[i].w; }).join(' ');
        // "a hundred" of dollars or of nothing: a unit left unsaid is no other number, and "one" may be no number at all
        var bare = function (x) { return x.replace(/\b(?:dollar|euro|pound|yen|cent)\b/g, '').trim(); };
        if (!numA && ai.length === 1 && String(ROMAN[A[a0].w]) === vb) return;
        if (va !== vb && bare(va) !== bare(vb) && !(/^1?$/.test(va) && /^1?$/.test(vb))) kind = 'number';
      }
      if (!kind && (ai.some(function (i) { return A[i].up; }) || bi.some(function (i) { return B[i].up; }))) kind = 'ticker';
      if (!kind && ai.some(function (i) { return name(A, sa, i); }) | bi.some(function (i) { return name(B, sb, i); })) {
        kind = near1(ai.map(function (i) { return A[i].w; }).join('').replace(/s$/, ''), bi.map(function (i) { return B[i].w; }).join('').replace(/s$/, '')) > 0.12 ? 'name' : '';
      }
      if (!kind && ai.concat().some(function (i) { return TURN.test(A[i].w); }) !== bi.some(function (i) { return TURN.test(B[i].w); })) kind = 'words';
      if (!kind && ai.length && bi.length) { var ta = ai.filter(function (i) { return TURN.test(A[i].w); }).map(function (i) { return A[i].w; }).join(' '), tb = bi.filter(function (i) { return TURN.test(B[i].w); }).map(function (i) { return B[i].w; }).join(' '); if (ta !== tb) kind = 'words'; }
      if ((kind === 'ticker' || kind === 'name') && ai.length && bi.length && ear(text(A, sa, a0, a1)) === ear(text(B, sb, b0, b1))) return;
      if (!kind) return;
      // take the whole number with what it counts, and never an empty place
      while (a0 > 0 && a0 < A.length && UNITS[A[a0].w] && A[a0 - 1].line === A[a0].line && (A[a0 - 1].num || UNITS[A[a0 - 1].w])) { a0--; if (b0 > 0) b0--; }
      while (a1 < A.length && a1 > 0 && UNITS[A[a1].w] && (A[a1 - 1].num || UNITS[A[a1 - 1].w]) && A[a1].line === A[a1 - 1].line) { a1++; if (b1 < B.length) b1++; }
      if (a0 === a1 || b0 === b1) { if (a0 > 0 && b0 > 0) { a0--; b0--; } if (a1 < A.length && b1 < B.length) { a1++; b1++; } }
      if (a0 >= a1 || b0 >= b1) return;
      var l = marks[marks.length - 1];                                                         // two marks that touch are one place
      if (l && a0 <= l[1] && A[a0].line === A[l[0]].line) { l[1] = Math.max(l[1], a1); l[3] = Math.max(l[3], b1); if (kind === 'number' || l[4] === 'words') l[4] = kind; } else marks.push([a0, a1, b0, b1, kind]);
    });
    marks.forEach(function (o) {
      var a0 = o[0], a1 = o[1], line = A[a0].line, k; while (a1 > a0 + 1 && A[a1 - 1].line !== line) a1--;
      var from = A[a0].from, to = 0; for (k = a0; k < a1; k++) { from = Math.min(from, A[k].from); to = Math.max(to, A[k].to); }
      doubts.push({ line: line, from: from, to: to, at: A[a0].ms, said: sa(line).slice(from, to), maybe: text(B, sb, o[2], o[3]).slice(0, 160), kind: o[4], why: 'heard differently' });
    });
    return { doubts: doubts, agree: all ? same / all : 0, compared: all };
  }
  // "fifty percent" -> "50 percent": a model that writes numbers in words is made to write figures, as captions do. Small numbers stay.
  function figures(text) {
    var s = String(text || ''), w = sounds(s), out = '', at = 0;
    w.forEach(function (x, i) {
      var src = s.slice(x.from, x.to), v = +x.w, next = w[i + 1];
      if (!x.num || !(v >= 0) || /\d/.test(src) || src.toLowerCase() in ORD || x.from < at || !(v >= 10 || /\./.test(x.w) || (next && UNITS[next.w] && !/^(?:x|cent)$/.test(next.w)))) return;
      out += s.slice(at, x.from) + (v >= 10000 ? v.toLocaleString('en-US', { maximumFractionDigits: 4 }) : x.w) + (/cents?$/i.test(src) ? ' dollars' : ''); at = x.to;
    });
    return out + s.slice(at);
  }
  // the marks a third reading agrees with: it, too, heard what the second one heard and not what is written
  function agreed(lines, doubts, third, opt) {
    var c = compare(lines, third, opt).doubts, key = function (x) { return sounds(x).map(function (w) { return w.w; }).join(''); };
    return doubts.filter(function (d) { return c.some(function (e) { return e.line === d.line && e.from < d.to && e.to > d.from && (key(e.maybe) === key(d.maybe) || ear(e.maybe) === ear(d.maybe)); }); });
  }
  // market terms that look written down wrong, with the usual spelling beside them
  function terms(lines) {
    var out = [];
    (lines || []).forEach(function (l, n) {
      TERMS.forEach(function (t) { t[0].lastIndex = 0; var m; while ((m = t[0].exec(l[1]))) { var said = m[0].trimEnd(), right = t[1].trimEnd(); if (said.toLowerCase() !== right.toLowerCase()) out.push({ line: n, from: m.index, to: m.index + said.length, at: Math.round(l[0] + m.index * 62), said: said, maybe: right, kind: 'name', why: 'usual spelling' }); } });
    });
    return out;
  }
  // do the words reach over the whole video? gaps: stretches without a word; heard: where the second reading did hear words there
  function cover(segs, seconds, second) {
    var s = (segs || []).filter(function (x) { return String(x.length > 2 ? x[2] : x[1]).trim(); }).map(function (x) { var t = String(x.length > 2 ? x[2] : x[1]); return [x[0], x.length > 2 && x[1] ? Math.min(x[1], t.length * 200 + 2000) : t.length * 75, t]; }).sort(function (a, b) { return a[0] - b[0]; });
    var gaps = [], end = 0, total = (seconds || 0) * 1000, words = 0, GAP = 45000;
    var add = function (a, b) { var g = { from: Math.round(a), to: Math.round(b) }; if (second) { var w = 0; second.forEach(function (x) { if (x[0] >= a && x[0] < b) w += String(x.length > 2 ? x[2] : x[1]).split(/\s+/).length; }); g.heard = w; } gaps.push(g); };
    s.forEach(function (x) { if (x[0] - end > GAP) add(end, x[0]); end = Math.max(end, x[0] + x[1]); words += x[2].trim().split(/\s+/).length; });
    if (total && total - end > GAP) add(end, total);
    var empty = gaps.reduce(function (n, g) { return n + g.to - g.from; }, 0);
    // the same eight words or more said twice in a row are a fault of the captions, not of the speaker
    var twice = [], w = placed(s.map(function (x) { return [x[0], x[2]]; }), seconds);
    for (var i = 0; i < w.length; i++) for (var n = 8; n <= 40 && i + 2 * n <= w.length; n++) { if (w[i].w !== w[i + n].w) continue; var k = 1; while (k < n && w[i + k].w === w[i + n + k].w) k++; if (k === n) { twice.push({ at: w[i + n].ms, words: n }); i += 2 * n - 1; break; } }
    return { share: total ? Math.max(0, Math.min(1, 1 - empty / total)) : null, gaps: gaps, twice: twice, pace: total ? Math.round(words / Math.max(1, (total - empty) / 60000)) : null };
  }
  // the whole line, or the sentence of it, that holds a doubtful place: at most `most` letters, copied letter by letter
  function passage(line, from, to, most) {
    most = most || 300; var a = 0, b = line.length, re = /[.!?]["”’)]?\s+/g, m;
    while ((m = re.exec(line))) { var e = m.index + m[0].length; if (e <= from) a = e; else if (m.index + 1 >= to) { b = m.index + m[0].trimEnd().length; break; } }
    if (b - a > most) { var room = Math.max(0, most - (to - from)) >> 1, x = Math.max(a, from - room), y = Math.min(b, x + most); if (x > a) { var sp = line.indexOf(' ', x); x = sp >= 0 && sp < from ? sp + 1 : x; } if (y < b) { var sq = line.lastIndexOf(' ', y); y = sq > to ? sq : y; } a = x; b = Math.min(y, a + most); }
    return line.slice(a, b);
  }
  return { sounds: sounds, align: align, compare: compare, agreed: agreed, figures: figures, terms: terms, cover: cover, passage: passage };
});
