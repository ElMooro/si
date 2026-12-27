/* jh-watch-crash.js 1.0.0 (2026-12-27) jh-reskin-skip - his lists held against the 2008 financial crisis and the Covid crash.
 * Khalid, 2026-12-27: "when i tested them it was against 08 financial crisis and covid crash and most if tickers if they are in a list its bcs
 * they beling there one way or another".
 * scripts/watch_barometers/crashes.py works everything out; this file draws it on a list's page, on the board and, in one line, on the pages of
 * the engines (jh-watch-edge.js). The falls that are not 2008 or Covid, and the times nothing followed, always stand beside it. */
(function (root) {
  'use strict';
  var C08 = '#e76624', COV = '#fcd34d', NOW = '#6fb2ff', GREY = '#59606f', FALLS = ['1990', '1998', '2000', '2011', '2015', '2018', '2022', '2025'], TOP = 39;
  var MEAN = 'A ticker has turned when it has left its best of the last three years and stands on its crash side of its 40-week average.';
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function v1(x, c) { return !ok(x) ? '–' : c.how === 'share' ? Math.round(x) + '%' : x.toFixed(1); }
  function weeks(n) { return n >= 129 ? 'over 2 years' : n >= 100 ? 'about 2 years' : n >= 26 ? Math.round(n / 4.345) + ' months' : n + ' weeks'; }
  function warned(c, k) { return ok(c.at[k]) && ok(c.usual) && (c.how === 'share' ? c.at[k] >= c.usual * 1.3 && c.at[k] >= c.usual + 6 : c.at[k] >= c.usual * 1.3 + .3); }
  function head(c) {
    var a = warned(c, '2008'), b = warned(c, 'Covid'), A = ok(c.at['2008']), B = ok(c.at.Covid);
    return !A && !B ? 'Its tickers were not there for either crash' : !A ? (b ? 'It warned before Covid, and was too young for 2008' : 'It gave no warning before Covid, and was too young for 2008') : a && b ? 'It warned before both crashes' : a ? 'It warned before 2008, not before Covid' : b ? 'It warned before Covid, not before 2008' : 'It gave no early warning before either crash';
  }
  function told(c) { return c.how === 'share' ? ' of ' + (c.day ? 'them' : 'its tickers') + ' have turned' : ' usual moves away from their best, on average'; }
  function say(c) {
    var t = (c.how === 'share' ? 'Today <b>' + v1(c.now, c) + '</b>' + told(c) : 'Today its tickers stand <b>' + v1(c.now, c) + '</b>' + told(c)) + ', ' + c.since + ' week' + (c.since === 1 ? '' : 's') + ' after the S&P 500\'s last record. ', p = [];
    if (c.since > 1) { if (ok(c.then['2008'])) p.push('<b>' + v1(c.then['2008'], c) + '</b> after the 2007 top'); if (ok(c.then.Covid)) p.push('<b>' + v1(c.then.Covid, c) + '</b> after the 2020 top'); if (p.length) t += 'At the same point it was ' + p.join(' and ') + '. '; }
    return t + 'A usual week: <b>' + v1(c.usual, c) + '</b>.';
  }
  function falseA(c) {
    var l = c.later; if (!l || !l[0]) return 'Outside those two crashes it has not stood this high before, or its past is too short to count.';
    return 'Outside those two crashes it stood at least this high <b>' + l[0] + ' separate time' + (l[0] === 1 ? '' : 's') + '</b> since ' + l[3] + '. A fall of 10% or more followed within 26 weeks after <b>' + l[1] + '</b> of them, and nothing of the kind after <b>' + (l[0] - l[1]) + '</b>. After any week the odds are ' + Math.round(l[2] * 100) + '%.';
  }
  function luck(c) { var l = c.luck; return !l || l[1] < 8 ? '' : '<b>' + l[0] + ' of ' + l[1] + '</b> tickers had turned before both. Chance alone would give about ' + Math.round(l[2]) + (l[0] > 1.5 * l[2] + 1 ? ', so there is more in it than luck.' : l[0] < .67 * l[2] - 1 ? ', so this is less than luck.' : ', so this is no more than luck.'); }
  /* the months around each top laid over each other: the two crashes, the other falls in grey, today in blue */
  function over(c, W, H) {
    var n = 55, L = 8, R = 62, T = 16, B = 26, all = [], hi, lo = 0, X = function (i) { return L + (W - L - R) * i / (n - 1); };
    Object.keys(c.lines).forEach(function (k) { all = all.concat(c.lines[k]); }); all = all.concat(c.today).filter(ok); hi = c.how === 'share' ? Math.min(100, Math.ceil(Math.max.apply(null, all) / 20) * 20) : Math.ceil(Math.max.apply(null, all));
    var Y = function (v) { return T + (H - T - B) * (hi - v) / (hi - lo || 1); }, g = '<rect x="' + X(TOP) + '" y="' + T + '" width="' + (W - R - X(TOP)) + '" height="' + (H - T - B) + '" fill="#e76624" fill-opacity=".07"/>', i;
    [0, .5, 1].forEach(function (f) { var v = lo + (hi - lo) * f; g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v) + '" y2="' + Y(v) + '"/><text x="' + (L + 2) + '" y="' + (Y(v) - 4) + '">' + v1(v, c) + '</text>'; });
    if (ok(c.usual)) g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(c.usual) + '" y2="' + Y(c.usual) + '" stroke="#a6acb8" stroke-dasharray="2 4"/>';
    var path = function (a, col, w, o) { var p = '', up = 0, k; for (k = 0; k < n; k++) { if (!ok(a[k])) { up = 0; continue; } p += (up ? 'L' : 'M') + X(k).toFixed(1) + ' ' + Y(a[k]).toFixed(1); up = 1; } return '<path d="' + p + '" fill="none" stroke="' + col + '" stroke-width="' + w + '" stroke-opacity="' + (o || 1) + '" stroke-linejoin="round"/>'; };
    FALLS.forEach(function (k) { if (c.lines[k]) g += path(c.lines[k], '#7d8493', 1.1, .55); });
    if (c.lines['2008']) g += path(c.lines['2008'], C08, 2.6); if (c.lines.Covid) g += path(c.lines.Covid, COV, 2.6); g += path(c.today, NOW, 3.2);
    var lab = [], last = function (a) { for (var k = n - 1; k >= 0; k--) if (ok(a[k])) return k; return -1; };
    [['2008', c.lines['2008'], C08], ['Covid', c.lines.Covid, COV]].forEach(function (z) { if (z[1]) { var k = last(z[1]); if (k >= 0) lab.push([W - R + 6, Y(z[1][k]) + 4, z[0], z[2]]); } });
    if (ok(c.usual)) lab.push([W - R + 6, Y(c.usual) + 4, 'usual', '#a6acb8']);
    lab.sort(function (a, b) { return a[1] - b[1]; }); for (i = 1; i < lab.length; i++) if (lab[i][1] - lab[i - 1][1] < 14) lab[i][1] = lab[i - 1][1] + 14;
    lab.forEach(function (z) { g += '<text x="' + z[0] + '" y="' + z[1].toFixed(1) + '" style="fill:' + z[3] + ';font-weight:700;font-size:12px">' + z[2] + '</text>'; });
    var e = last(c.today); if (e >= 0) { g += '<circle cx="' + X(e) + '" cy="' + Y(c.today[e]) + '" r="5" fill="' + NOW + '" stroke="#0b0c0f" stroke-width="2"/>'; var up = Y(c.today[e]) < T + 26; g += '<text class="now" text-anchor="' + (e > 46 ? 'end' : 'start') + '" x="' + (X(e) + (e > 46 ? -9 : 9)) + '" y="' + (Y(c.today[e]) + (up ? 18 : -9)) + '" style="fill:' + NOW + ';paint-order:stroke;stroke:#0b0c0f;stroke-width:4px">Today ' + v1(c.today[e], c) + '</text>'; }
    g += '<line x1="' + X(TOP) + '" x2="' + X(TOP) + '" y1="' + T + '" y2="' + (H - B) + '" stroke="#e8ebf1" stroke-opacity=".7"/>';
    [[0, W < 480 ? '−18 mo' : '18 months before', 'start'], [13, W < 480 ? '' : '12 months', 'middle'], [26, W < 480 ? '−6 mo' : '6 months', 'middle'], [TOP, 'S&P 500 top', 'middle'], [54, W < 480 ? '' : '7 months after', 'end']].forEach(function (z) { if (z[1]) g += '<text text-anchor="' + z[2] + '" x="' + X(z[0]) + '" y="' + (H - 8) + '"' + (z[0] === TOP ? ' class="v"' : '') + '>' + z[1] + '</text>'; });
    return g;
  }
  /* how many had turned at each top: the two crashes, then the falls nobody tuned the list on, then today */
  function tops(c) {
    var K = ['2008', 'Covid'].concat(FALLS).filter(function (k) { return ok(c.at[k]); }).map(function (k) { return [k, c.at[k], k === '2008' ? C08 : k === 'Covid' ? COV : '#7d8493']; }).concat(c.since > 3 && ok(c.today[TOP]) ? [[c.top.slice(0, 4), c.today[TOP], '#4a7fb8']] : []).concat([['Today', c.now, NOW]]).filter(function (z) { return ok(z[1]); }), hi = Math.max.apply(null, K.map(function (z) { return z[1]; }).concat([c.usual || 0])) * 1.08 || 1;
    return '<div class="wc-tops" role="img" aria-label="Turned at each top">' + K.map(function (z) { return '<div' + (z[0] === 'Today' ? ' class="now"' : '') + '><b>' + v1(z[1], c) + '</b><i><u style="height:' + (z[1] / hi * 100).toFixed(1) + '%;background:' + z[2] + '"></u>' + (ok(c.usual) ? '<s style="bottom:' + (c.usual / hi * 100).toFixed(1) + '%"></s>' : '') + '</i><span>' + z[0] + '</span></div>'; }).join('') + '</div>';
  }
  /* one ticker's own weeks: lit where it stood turned; the white line is the S&P 500's top */
  function bits(h, col, w, top) {
    if (!h) return '<span class="wc-no">not there yet</span>';
    var b = '', g = '', i, s = -1; for (i = 0; i < 13; i++) b += ('000' + parseInt(h[i], 16).toString(2)).slice(-4);
    for (i = 0; i <= 52; i++) { if (b[i] === '1' && s < 0) s = i; if (b[i] !== '1' && s >= 0) { g += '<rect x="' + s + '" y="0" width="' + (i - s) + '" height="10" fill="' + col + '"/>'; s = -1; } }
    return '<svg viewBox="0 0 52 10" preserveAspectRatio="none"><rect width="52" height="10" fill="#1a1d25"/>' + g + (top === false ? '' : '<line x1="39" x2="39" y1="-2" y2="12" stroke="#fff" stroke-width="1.6" vector-effect="non-scaling-stroke"/>') + '</svg>';
  }
  var ROLE = { E: 'Turned before both crashes', e: 'Turned before one of them', W: 'Turned before the only one it was there for', D: 'Fell with the crash, no warning', U: 'Rose in the crash, no warning', S: 'Held still through them', M: 'Went one way in 2008 and the other in Covid', Y: 'Too young for either', F: 'One figure a year, too slow to tell' };
  function role(r) { var c = r.c || []; return c[0] === 'C' ? (c[1] > 0 ? 'U' : 'D') : c[0]; }
  function quiet(r) { return r.tw ? 'counted once, with ' + r.tw.split(':').pop() : r.w ? (ok(r.z) && Math.abs(r.z) < .25 ? 'near its usual today' : '') : r.no === 'old' ? 'its source has no figure for now' : r.no === 'young' ? 'too young to vote' : r.no === 'flat' ? 'hardly moves, or has gaps' : r.no === 'late' ? 'waits for its next figure' : r.no === 'free' ? (/[SMYF]/.test(role(r)) ? 'no vote: no steady role found' : 'votes from its next move on') : ''; }
  function other(c) { return '<span class="wc-o">' + FALLS.map(function (k, i) { var x = (c[8] || '')[i]; return '<i class="' + (x === '1' ? 'y' : x === '0' ? 'n' : '') + '" title="' + k + ': ' + (x === '1' ? 'had turned before the top' : x === '0' ? 'had not turned' : 'not there yet') + '"></i>'; }).join('') + '</span>'; }
  function lane(r, nm) {
    var c = r.c, dir = c[1] < 0 ? 'falls' : 'rises', L = function (v) { return ok(v) ? v > 0 ? weeks(v) + ' before' : 'not before' : ''; };
    return '<div class="wc-l" data-tick="' + esc(r.s) + '" data-tn="' + esc(r.n || '') + '" title="' + esc(r.s + (r.n ? '\n' + r.n : '') + '\nIn a crash it ' + dir + '. It stood turned in ' + (ok(c[7]) ? c[7] + '% of all other weeks.' : 'too few weeks to say.')) + '"><div class="nm"><b>' + esc(nm.code(r.s)) + '</b><span>' + esc(nm.nm(r)) + '</span></div><div class="k a"><em>' + L(c[2]) + '</em>' + bits(c[9], C08) + '</div><div class="k b"><em>' + L(c[4]) + '</em>' + bits(c[10], COV) + '</div><div class="k c"><em>' + (c[6] === 1 ? 'turned now' : c[6] === 0 ? 'not now' : 'no figure now') + '</em>' + bits(c[11], NOW, 0, false) + '</div><div class="k d">' + other(c) + '<em>' + (ok(c[7]) ? 'turned in ' + c[7] + '% of weeks' : '') + '</em></div></div>';
  }
  var SORT = [['both', 'Earliest in both'], ['a', 'Before 2008'], ['b', 'Before Covid'], ['now', 'Turned now'], ['fair', 'Most of the other falls']];
  function order(rows, k) {
    var f = function (r, i) { return ok(r.c[i]) ? r.c[i] : 0; }, hit = function (r) { var s = r.c[8] || '', y = (s.match(/1/g) || []).length, n = (s.match(/[01]/g) || []).length; return n ? y / n - (r.c[7] || 0) / 100 : -9; };
    var keep = { both: function (r) { return r.c[0] === 'E'; }, a: function (r) { return f(r, 2) > 0; }, b: function (r) { return f(r, 4) > 0; }, now: function (r) { return r.c[6] === 1 && /[EeW]/.test(r.c[0]); }, fair: function (r) { return /[EeW]/.test(r.c[0]) && (r.c[8].match(/[01]/g) || []).length >= 4; } }[k];
    var by = { both: function (r) { return Math.min(f(r, 2), f(r, 4)); }, a: function (r) { return f(r, 2); }, b: function (r) { return f(r, 4); }, now: function (r) { return Math.min(f(r, 2), f(r, 4)) * 1000 + f(r, 2) + f(r, 4); }, fair: hit }[k];
    return rows.filter(keep).sort(function (x, y) { return by(y) - by(x); });
  }
  function lanes(el, rows, nm, start) {
    rows = rows.filter(function (r) { return r.c && !r.tw && r.c[9] != null && !(r.c[7] > 45); });
    var have = SORT.map(function (s) { return [s[0], s[1], order(rows, s[0])]; }).filter(function (s) { return s[2].length; }), S = { k: start && have.some(function (h) { return h[0] === start; }) ? start : (have[0] || [])[0], n: 12 };
    if (!have.length) { el.innerHTML = '<p class="wb-note">None of its tickers had turned ahead of 2008 or Covid.</p>'; return; }
    (function draw() {
      var L = have.filter(function (h) { return h[0] === S.k; })[0][2];
      el.innerHTML = '<div class="wb-bar"><div class="wb-chips">' + have.map(function (h) { return '<button type="button" class="wb-chip' + (h[0] === S.k ? ' on' : '') + '" aria-pressed="' + (h[0] === S.k) + '" data-wck="' + h[0] + '">' + h[1] + '<b>' + h[2].length + '</b></button>'; }).join('') + '</div></div>' +
        '<div class="wc-l hd"><div class="nm"></div><div class="k"><em>The 2008 crisis</em></div><div class="k"><em>The Covid crash</em></div><div class="k"><em>The last two years</em></div><div class="k"><em>Other falls, 1990 to 2025</em></div></div>' + L.slice(0, S.n).map(function (r) { return lane(r, nm); }).join('') + (L.length > S.n ? '<button type="button" class="wb-chip" data-wcm="1" style="margin-top:8px">Show all ' + L.length + '</button>' : '');
      el.onclick = function (e) { var b = e.target.closest && e.target.closest('[data-wck],[data-wcm]'); if (!b) return; e.stopPropagation(); if (b.getAttribute('data-wck')) { S.k = b.getAttribute('data-wck'); S.n = 12; } else S.n = 1e4; draw(); };
    })();
  }
  /* every ticker's part, the silent ones with the reason */
  function roles(el, rows, nm) {
    var by = {}, open = null; rows.forEach(function (r) { if (r.c) (by[role(r)] = by[role(r)] || []).push(r); });
    var K = Object.keys(ROLE).filter(function (k) { return by[k]; }), q = rows.filter(function (r) { return r.c && !r.tw && (!r.w || Math.abs(r.z) < .25); });
    var tiles = [].concat(K.map(function (k) { return [k, ROLE[k], by[k]]; }), q.length ? [['q', 'Quiet today', q]] : []);
    (function draw() {
      var o = tiles.filter(function (t) { return t[0] === open; })[0], n = rows.length;
      el.innerHTML = '<div class="wc-r">' + tiles.map(function (t) { return '<button type="button" data-wcr="' + t[0] + '" class="' + (t[0] === open ? 'on' : '') + '" aria-expanded="' + (t[0] === open) + '"><b>' + t[2].length + '</b><span>' + t[1] + '</span><i><u style="width:' + (t[2].length / n * 100).toFixed(1) + '%"></u></i></button>'; }).join('') + '</div>' +
        (o ? '<div class="wc-g" data-ticks>' + o[2].slice(0, 400).map(function (r) { var c = r.c, m = function (v) { return !ok(v) ? '' : r.u ? (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(+v.toPrecision(3)) + ' pt' : (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(+v.toPrecision(3)) + '%'; }, why = quiet(r), t = [];
          if (o[0] === 'q') t.push(ROLE[role(r)]); else if (c[0] === 'Y') t.push('starts ' + r.a); else if (c[0] !== 'F') { if (ok(c[3])) t.push('2008 ' + m(c[3])); if (ok(c[5])) t.push('Covid ' + m(c[5])); }
          return '<div data-tick="' + esc(r.s) + '" data-tn="' + esc(r.n || '') + '" title="' + esc(r.s + (r.n ? '\n' + r.n : '')) + '"><b>' + esc(nm.code(r.s)) + '</b><span>' + esc(nm.nm(r)) + '</span><em>' + esc(t.join(', ')) + '</em>' + (why ? '<small>' + esc(why) + '</small>' : '') + '</div>'; }).join('') + '</div>' : '');
      el.onclick = function (e) { var b = e.target.closest && e.target.closest('[data-wcr]'); if (!b) return; e.stopPropagation(); open = open === b.getAttribute('data-wcr') ? null : b.getAttribute('data-wcr'); draw(); };
    })();
  }
  var CSS = '.wc{display:grid;grid-template-columns:minmax(0,1.35fr) minmax(0,1fr);gap:10px 28px;background:#0b0c0f;border:1px solid #1f232c;border-radius:14px;padding:16px 18px;margin-top:6px}.wc>*{min-width:0}.wc h3{font-size:21px;line-height:1.2;margin:0 0 8px}.wc p{font-size:14px;line-height:1.55;color:#c3c8d2;margin:0 0 9px}.wc p b{color:#fff}.wc .sm{font-size:12.5px;color:#a6acb8}.wc svg.ov{width:100%;height:300px;display:block}.wc .key{font-size:12px;color:#a6acb8;margin:2px 0 0}' +
    '.wc-tops{display:flex;gap:6px;margin:12px 0 10px;align-items:flex-end}.wc-tops div{flex:1;min-width:0;text-align:center}.wc-tops b{display:block;font-size:12px;color:#c3c8d2}.wc-tops i{display:flex;align-items:flex-end;position:relative;height:62px;background:#14161c;border-radius:4px;margin:3px 0}.wc-tops u{display:block;width:100%;border-radius:3px 3px 0 0}.wc-tops s{position:absolute;left:0;right:0;border-top:1px dashed #c3c8d2}.wc-tops span{font-size:11px;color:#8a91a0}.wc-tops .now b,.wc-tops .now span{color:#6fb2ff;font-weight:700}' +
    '.wc-l{display:grid;grid-template-columns:minmax(150px,1.25fr) repeat(3,minmax(90px,1fr)) minmax(136px,.75fr);gap:14px;align-items:center;padding:6px 8px;border-top:1px solid #14161c;font-size:12.5px;cursor:pointer}.wc-l:hover{background:#10141c}.wc-l.hd{border:0;padding:4px 8px 0;cursor:default;background:none}.wc-l.hd em{color:#c3c8d2!important;font-weight:600}.wc-l .nm{min-width:0}.wc-l .nm b{display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.wc-l .nm span{display:block;color:#a6acb8;font-size:11.5px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.wc-l em{display:block;font-style:normal;font-size:11px;color:#a6acb8;margin-bottom:2px;white-space:nowrap}.wc-l svg{display:block;width:100%;height:13px;border-radius:3px;overflow:visible}.wc-no{font-size:11px;color:#6b7280}.wc-o{display:flex;gap:3px;margin-bottom:3px}.wc-o i{width:10px;height:10px;border-radius:50%;border:1px solid #2a2e38}.wc-o .n{border-color:#59606f}.wc-o .y{background:#c3c8d2;border-color:#c3c8d2}' +
    '.wc-r{display:grid;grid-template-columns:repeat(auto-fill,minmax(168px,1fr));gap:8px}.wc-r button{font:inherit;text-align:left;color:#e8ebf1;background:#0b0c0f;border:1px solid #1f232c;border-radius:10px;padding:10px 12px;cursor:pointer;min-width:0}.wc-r button:hover,.wc-r .on{border-color:#4da3ff}.wc-r b{font-size:20px}.wc-r span{display:block;font-size:12.5px;color:#c3c8d2;line-height:1.35;min-height:34px}.wc-r i{display:block;height:4px;background:#1a1d25;border-radius:3px;margin-top:6px;overflow:hidden}.wc-r u{display:block;height:100%;background:#6fb2ff}' +
    '.wc-g{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:6px;max-height:520px;overflow:auto;margin-top:10px}.wc-g>div{border:1px solid #1f232c;border-radius:8px;padding:7px 9px;font-size:12px;cursor:pointer;min-width:0}.wc-g>div:hover{border-color:#4da3ff}.wc-g b,.wc-g span{display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.wc-g span{color:#a6acb8}.wc-g em{display:block;font-style:normal;color:#e8ebf1;margin-top:2px}.wc-g small{display:block;color:#fcd34d;font-size:11.5px}' +
    '@media(max-width:820px){.wc{grid-template-columns:minmax(0,1fr);padding:13px 12px}.wc h3{font-size:19px}.wc svg.ov{height:250px}.wc-tops{gap:3px}.wc-tops b{font-size:10.5px}.wc-tops span{font-size:9.5px}.wc-l{grid-template-columns:repeat(3,minmax(0,1fr));gap:4px 8px;padding:9px 4px}.wc-l .nm{grid-column:1/-1;display:flex;gap:8px;align-items:baseline}.wc-l .nm b{flex:none;max-width:55%}.wc-l .d{grid-column:1/-1;display:flex;gap:10px;align-items:center}.wc-l .d em{margin:0}.wc-o{margin:0}.wc-l.hd{display:none}.wc-l em{font-size:10.5px}.wc-r{grid-template-columns:repeat(2,minmax(0,1fr))}.wc-g{grid-template-columns:minmax(0,1fr)}}';
  function css() { if (document.getElementById('wc-css')) return; var s = document.createElement('style'); s.id = 'wc-css'; s.textContent = CSS; document.head.appendChild(s); }
  function top(el, c, title) {
    css(); var svg;
    el.innerHTML = '<div class="wc"><div><svg class="wb-svg vv ov" role="img" aria-label="Share of tickers that had turned, around each S&amp;P 500 top"></svg><p class="key">' + (c.how === 'share' ? 'Share of ' + (c.day ? 'all your' : 'its') + ' tickers that had turned, week by week around each S&P 500 top.' : 'How far its tickers had moved off their best, in their own usual 13-week moves.') + ' Grey: the other falls since 1990.</p></div><div><h3>' + esc(title || head(c)) + '</h3><p>' + say(c) + '</p>' + tops(c) + '<p class="key" style="margin:-4px 0 10px">At each S&P 500 top. Dashes: a usual week.</p><p>' + falseA(c) + '</p>' + (luck(c) ? '<p>' + luck(c) + '</p>' : '') + '<p class="sm">Which way each ticker goes in a crash was read from 2008 and Covid, so those two look good by design. The other falls are the fairer test.</p></div></div>';
    svg = el.querySelector('svg.ov'); var W = Math.max(280, svg.clientWidth || 700), H = svg.clientHeight || 300; svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H); svg.innerHTML = over(c, W, H);
  }
  /* one line for an engine's page */
  function line(c, n) {
    if (!c || c.how !== 'share' || !ok(c.now)) return '';
    var a = c.at, s = function (x) { return '<b>' + Math.round(x) + '%</b>'; };
    return 'Of the ' + c.n + ' tickers in ' + (n > 1 ? 'these lists' : 'this list') + ', ' + s(c.now) + ' stand turned the way they go in a crash' + (ok(a['2008']) && ok(a.Covid) ? ', against ' + s(a['2008']) + ' at the 2007 top and ' + s(a.Covid) + ' at the 2020 top' : ok(a.Covid) ? ', against ' + s(a.Covid) + ' at the 2020 top' : '') + '. A usual week: ' + s(c.usual) + '.' + (c.later && c.later[0] ? ' It stood this high ' + c.later[0] + ' other times since ' + c.later[3] + ', and a fall of 10% or more followed ' + c.later[1] + ' of them within 26 weeks.' : '');
  }
  var api = { version: '1.0.0', top: top, lanes: lanes, roles: roles, line: line, head: head, say: say, falseA: falseA, luck: luck, bits: bits, order: order, role: role, quiet: quiet, ROLE: ROLE, MEAN: MEAN, over: over };
  root.JHWatchCrash = api; if (typeof module !== 'undefined' && module.exports) module.exports = api;
})(typeof window !== 'undefined' ? window : this);
