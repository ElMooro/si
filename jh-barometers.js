/* jh-barometers.js 1.0.0 -- barometers.html: Khalid's TradingView watchlists, each as one live reading with its record.
   Reads data/watch-barometers.json (every list), data/watch-barometers/l/<id>.json (one list) and data/watch-barometers/market.json
   (the S&P 500 and the other markets week by week), all written once a day by scripts/watch_barometers.
   Nothing is worked out here that the engine did not publish, but the change on a year of the reading and of a market line.
   jh-reskin-skip: blue and orange carry meaning here and lose it when the site build remaps them. */
(function () {
  'use strict';
  var R = window.JHWatchRail, $ = function (id) { return document.getElementById(id); }, esc = R.esc;
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], DAY = 864e5;
  var BLUE = '#338ced', ORANGE = '#e76624';
  var S = { ix: null, m: null, d: null, f: 'all', g: 'all', q: '', on: 'spx', mode: 'level', range: 'all', out: null, rank: 'q', sort: null, rq: '' };

  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function num(v, n) { return !ok(v) ? '–' : (v < 0 && Math.abs(v) >= 0.5 * Math.pow(10, -n) ? '−' : '') + Math.abs(v).toLocaleString('en-US', { minimumFractionDigits: n, maximumFractionDigits: n }); }
  function sg(v, n) { return !ok(v) ? '–' : (v >= 0.5 * Math.pow(10, -n) ? '+' : '') + num(v, n); }
  function cls(v) { return !ok(v) || !v ? 'mut' : v > 0 ? 'up' : 'dn'; }
  function dt(n) { return new Date(n * DAY); }
  function day(n) { var d = dt(n); return MON[d.getUTCMonth()] + ' ' + d.getUTCDate() + ', ' + d.getUTCFullYear(); }
  function iso(s) { return Date.parse(s + 'T00:00:00Z') / DAY; }
  function short(n) { var d = dt(n); return MON[d.getUTCMonth()] + ' ' + d.getUTCFullYear(); }
  function cap(s) { return s.charAt(0).toUpperCase() + s.slice(1); }
  function big(v) { var a = Math.abs(v); return !ok(v) ? '–' : a >= 1e12 ? num(v / 1e12, 2) + 'T' : a >= 1e9 ? num(v / 1e9, 2) + 'B' : a >= 1e6 ? num(v / 1e6, 2) + 'M' : num(v, a >= 1000 ? 0 : a >= 100 ? 1 : a >= 1 ? 2 : 3); }
  function get(u) { return fetch(u, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
  function name(k) { return k === 'spx' ? 'S&P 500' : (S.m && S.m.names[k]) || k; }
  function the(k) { return k === 'spx' ? 'the S&P 500' : name(k); }
  function points(k) { return ['us2y', 'us10y', 'credit', 'cpi'].indexOf(k) >= 0; }
  function near(e, sel) { return e.target && e.target.closest ? e.target.closest(sel) : null; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="wb-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + (x[2] != null ? '<b>' + x[2] + '</b>' : '') + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function tip(html, e) {
    var t = $('wb-tip'); if (!html) { t.hidden = true; return; }
    t.innerHTML = html; t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function size(svg, h) { var W = Math.max(280, svg.clientWidth || 900), H = Math.max(80, svg.clientHeight || h); svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H); return [W, H]; }
  function ticks(lo, hi, n) {
    var raw = (hi - lo) / n, e = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), k = raw / e, st = (k > 5 ? 10 : k > 2 ? 5 : k > 1 ? 2 : 1) * e, o = [];
    for (var v = Math.ceil(lo / st - 1e-9) * st; v <= hi + st * 1e-6; v += st) o.push(Math.abs(v) < st * 1e-6 ? 0 : +v.toPrecision(10));
    return o;
  }
  function spark(a, c) {
    var v = (a || []).filter(ok); if (v.length < 3) return '<svg class="sp"></svg>';
    return '<svg class="sp" viewBox="0 0 100 24" preserveAspectRatio="none" aria-hidden="true"><polyline fill="none" stroke="' + c + '" stroke-width="1.6" vector-effect="non-scaling-stroke" points="' + v.map(function (y, i) { return (i * 100 / (v.length - 1)).toFixed(1) + ',' + (22 - y * 0.2).toFixed(1); }).join(' ') + '"/></svg>';
  }

  /* ---------- the board: every list ---------- */
  function chg(k, n) { var a = S.m.s[k], z = a.length - 1, v = a[z], b = a[z - n]; return !ok(v) || !ok(b) ? null : points(k) ? v - b : (v / b - 1) * 100; }
  function spx() {
    if (!S.m) return;
    var a = S.m.s.spx, z = a.length - 1, w = a.slice(-261), lo = Math.min.apply(null, w.filter(ok)), hi = Math.max.apply(null, w.filter(ok));
    $('wb-spx').hidden = false;
    $('wb-spx').innerHTML = '<b>S&amp;P 500</b><b>' + num(a[z], 0) + '</b><span>13 weeks <span class="' + cls(chg('spx', 13)) + '">' + sg(chg('spx', 13), 1) + '%</span></span><span>a year <span class="' + cls(chg('spx', 52)) + '">' + sg(chg('spx', 52), 1) + '%</span></span>' + spark(w.map(function (v) { return ok(v) ? (v - lo) / (hi - lo) * 100 : null; }), '#6fb2ff') + '<span class="mut">last five years</span>';
  }
  function card(x) {
    var s = R.state(x);
    return '<a class="wb-card" href="' + esc(R.href(x)) + '" title="' + esc(R.tip(x)) + '">' + R.tile(x) + '<span class="nm">' + esc(x.n) + '</span><span class="v" style="color:' + s.c + '">' + (x.v == null ? '–' : x.v) + '<i>' + esc(s.w) + '</i></span>' +
      '<span class="ft">' + spark(x.sp, s.c) + (x.v == null ? '' : '<span title="Change on a month and on a year">' + sg(ok(x.a) ? x.v - x.a : null, 0) + ' mo · ' + sg(ok(x.b) ? x.v - x.b : null, 0) + ' yr</span>') + '<span class="wb-vd ' + x.vd + '">' + esc(R.VERDICT[x.vd] || '') + '</span></span></a>';
  }
  function board() {
    var d = S.ix, L = d.lists, c = d.counts, q = S.q.toLowerCase().split(/\s+/).filter(Boolean);
    var cut = L.filter(function (x) { return x.c; });
    $('wb-status').textContent = c.lists + ' lists · ' + num(c.live, 0) + ' of ' + num(c.rows, 0) + ' rows live · read ' + day(iso(d.day)) + ' · lists as captured ' + day(iso(d.captured.slice(0, 10))) + ' · updated once a day';
    var bad = L.filter(function (x) { return x.f === 'a' && x.k === 'b' && ok(x.v); }), hot = bad.filter(function (x) { return x.v >= 80; });
    $('wb-say').innerHTML = '<p><b>' + hot.length + ' of your ' + bad.length + ' warning lists stand at alarm today.</b> A reading of 80 or more is higher than four fifths of its own past.</p>' +
      '<p>' + c.before + ' lists came before something in both test periods. ' + c['with'] + ' move with the market they are about, so they describe today and have not foretold it. ' + (c.none + c.short + c.blank) + ' show no steady signal, are too young to test or have no live rows.</p>' +
      (cut.length ? '<p class="mut">' + cut.length + ' lists were cut at 500 rows when they were copied from TradingView: ' + cut.map(function (x) { return esc(x.n); }).join(', ') + '.</p>' : '');
    var F = [['all', 'All', c.lists], ['before', 'Came before', c.before], ['with', 'Moves with it', c['with']], ['none', 'No steady signal', c.none], ['short', 'Too short', c.short], ['blank', 'No live rows', c.blank]];
    chips('wb-f', F, S.f, function (k) { S.f = k; board(); });
    $('wb-g').innerHTML = '<option value="all">Every kind of list</option>' + d.groups.map(function (g) { return '<option value="' + g[0] + '"' + (S.g === g[0] ? ' selected' : '') + '>' + esc(g[1]) + '</option>'; }).join('');
    var on = L.filter(function (x) { return (S.f === 'all' || x.vd === S.f) && (S.g === 'all' || x.g === S.g) && q.every(function (w) { return (x.n + ' ' + x.l + ' ' + x.t).toLowerCase().indexOf(w) >= 0; }); });
    var far = function (a, b) { return Math.abs((b.v == null ? 50 : b.v) - 50) - Math.abs((a.v == null ? 50 : a.v) - 50) || (a.n < b.n ? -1 : 1); }, html = '', took = {};
    function block(g, t, list) { if (list.length) html += '<div class="wb-grp" style="color:rgb(' + R.rgb(g) + ')">' + R.svg(g) + '<span>' + esc(t) + '</span><span class="mut">' + list.length + '</span></div><div class="wb-cards">' + list.map(card).join('') + '</div>'; }
    if (S.f === 'all' && S.g === 'all' && !q.length) {
      var top = on.filter(function (x) { return x.vd === 'before'; }).sort(far); top.forEach(function (x) { took[x.id] = 1; });
      block('REC', 'Their record holds', top);
      var main = R.MAIN.map(function (t) { return on.filter(function (x) { return x.t === t && !took[x.id]; })[0]; }).filter(Boolean); main.forEach(function (x) { took[x.id] = 1; });
      block('CR', 'Your main warning lists', main);
    }
    d.groups.forEach(function (g) { block(g[0], g[1], on.filter(function (x) { return x.g === g[0] && !took[x.id]; }).sort(function (a, b) { return (a.vd === 'blank') - (b.vd === 'blank') || (a.k !== 'b') - (b.k !== 'b') || far(a, b); })); });
    $('wb-lists').innerHTML = html || '<p class="wb-note">No list by that name.</p>';
  }

  /* ---------- one list ---------- */
  var ABOUT = { b: '', w: 'A country table: high means it is rising across the countries, against the last ten years. ', s: 'A shelf of funds and stocks: high means it is rising, against the last ten years. ', p: 'A list of picks: high means they are rising, against the last ten years. ' };
  /* what a forecast looks like in plain words. o: outcome, up: the sign of the link with the reading as shown */
  function claim(o, up) {
    if (o === 'fall') return (up > 0 ? 'more' : 'fewer') + ' S&P 500 falls of 10% or more within 26 weeks';
    if (o === 'recession') return (up > 0 ? 'more' : 'fewer') + ' US recessions within a year';
    var w = o === 'cpi' || o === 'housing' || o === 'rec' ? 26 : 13;
    return (up > 0 ? 'a higher ' : 'a lower ').replace(/^a (higher|lower) $/, function (m, a) { return points(o) ? a + ' ' : a === 'higher' ? 'a stronger ' : 'a weaker '; }) + name(o).replace(/^(the|US) /, function (m, a) { return a === 'US' ? 'US ' : ''; }) + ' over the next ' + w + ' weeks';
  }
  function outVal(o, v) { return !ok(v) ? null : o === 'fall' || o === 'recession' ? v * 100 : points(o) ? v : (Math.exp(v) - 1) * 100; }
  function outTxt(o, v, plain) { return !ok(v) ? '–' : o === 'fall' || o === 'recession' ? num(v, 0) + '%' : points(o) ? (plain ? num(v, 2) : sg(v, 2)) + ' points' : (plain ? num(v, 1) : sg(v, 1)) + '%'; }
  function what(o) { return o === 'fall' ? 'an S&P 500 fall of 10% or more within 26 weeks' : o === 'recession' ? 'a US recession within a year' : the(o) + ' over the next ' + (o === 'cpi' || o === 'housing' || o === 'rec' ? 26 : 13) + ' weeks'; }
  function head() {
    var d = S.d, x = { v: d.now ? d.now.g : null, f: d.f, k: d.k, s: d.s, g: d.g, t: d.t, n: d.n, e: d.now && d.now.end }, st = R.state(x), v = x.v;
    $('o-tag').innerHTML = R.tile(x, true); $('o-name').textContent = d.n || d.l; $('o-label').textContent = d.l !== d.n ? d.l : '';
    $('o-vd').innerHTML = '<span class="wb-vd ' + d.verdict + '">' + esc(R.VERDICT[d.verdict]) + '</span>';
    var a = function (p, r) { var t = Math.PI * (1 - p / 100); return (105 + r * Math.cos(t)).toFixed(1) + ' ' + (104 - r * Math.sin(t)).toFixed(1); }, g = '';
    for (var i = 0; i < 5; i++) { var y = R.state({ v: i * 20 + 10, f: d.f, k: d.k, s: d.s }); g += '<path d="M' + a(i * 20 + .8, 84) + 'A84 84 0 0 1 ' + a(i * 20 + 19.2, 84) + '" fill="none" stroke="' + y.c + '" stroke-opacity="' + (ok(v) && Math.min(4, Math.floor(v / 20)) === i ? 1 : .3) + '" stroke-width="13"/>'; }
    $('o-dial').setAttribute('viewBox', '0 0 210 128');
    $('o-dial').innerHTML = g + (ok(v) ? '<path d="M105 104L' + a(v, 66) + '" stroke="#e8ebf1" stroke-width="3" stroke-linecap="round"/><circle cx="105" cy="104" r="5" fill="#e8ebf1"/>' : '') + '<text x="105" y="84" text-anchor="middle" style="font-size:0"></text><text x="105" y="125" text-anchor="middle" style="font-size:14px;fill:' + st.c + '">' + esc(st.w) + (ok(v) ? ' · ' + v + ' of 100' : '') + '</text>';
  }
  function sayNow() {
    var d = S.d, n = d.now, say = [], st = R.state({ v: n.g, f: d.f, k: d.k, s: d.s });
    if (!ok(n.g)) say.push('<b>No reading today.</b> ' + (n.end ? 'Too few of its rows still update. The last reading was ' + n.end[0] + ' of 100 on ' + day(iso(n.end[1])) + '.' : 'Its rows have too little history for one.'));
    else say.push('<b>' + esc(st.w) + ', at ' + n.g + ' of 100.</b> ' + (ok(n.w4) ? 'It was ' + n.w4 + ' a month ago' + (ok(n.w52) ? ' and ' + n.w52 + ' a year ago.' : '.') : ''));
    if (d.verdict === 'before') {
      say.push(d.on.map(function (o, i) { var t = d.tests[o]; return (i ? 'and ' : 'Its record holds: in both periods a high reading came before ') + claim(o, t.a[0] * d.turn); }).join(', ') + '.');
      var o = d.on[0], f = d.ev.fifths[o] && d.ev.fifths[o][1];
      if (f && n.q != null && f.q[n.q][0] != null) say.push('From readings like today\'s, ' + (o === 'fall' ? 'such a fall followed ' + outTxt(o, outVal(o, f.q[n.q][0])) + ' of the time since ' + dt(d.ev.cut).getUTCFullYear() + ', against ' + outTxt(o, outVal(o, f.all[0])) + ' usually.' : name(o) + ' then made ' + outTxt(o, outVal(o, f.q[n.q][0])) + ' since ' + dt(d.ev.cut).getUTCFullYear() + ', against ' + outTxt(o, outVal(o, f.all[0])) + ' usually.'));
    } else if (d.hind) say.push('These are single stocks chosen once their moves were known, so the list\'s past proves nothing about what comes next.');
    else if (d.verdict === 'with') say.push('It moves with ' + esc(the(d.s)) + ' at the same time, so it tells you what is happening now. It has not told what comes next.');
    else if (d.verdict === 'short') say.push('Its rows are too young to test in two separate periods, so treat it as a description of today.');
    else say.push('It showed no steady link with ' + esc(the(d.s)) + ', before or at the same time.');
    if (ABOUT[d.k]) say.push('<span class="mut">' + ABOUT[d.k] + '</span>');
    $('o-say').innerHTML = say.map(function (x) { return '<p>' + x + '</p>'; }).join('');
  }
  /* the reading under the market it is read against */
  function hist() {
    var d = S.d, m = S.m, k = S.on, svg = $('o-hist'), wh = size(svg, 420), W = wh[0], H = wh[1], L = 6, RR = 54, T = 14, B = 22, mid = Math.round(H * .56), g = '';
    var g0 = d.hist.d0, G = d.hist.g, a = m.s[k], off = Math.round((g0 - m.d0) / 7), n = Math.max(G.length + off, a.length), yr = S.mode === 'year';
    var A = [], P = [], i;
    for (i = 0; i < n; i++) {
      var v = a[i], b = a[i - 52], p = G[i - off], pb = G[i - off - 52];
      A.push(yr ? (ok(v) && ok(b) ? (points(k) ? v - b : (v / b - 1) * 100) : null) : ok(v) ? v : null);
      P.push(yr ? (ok(p) && ok(pb) ? p - pb : null) : ok(p) ? p : null);
    }
    var first = P.findIndex(ok), from = { all: Math.max(0, first - 26), '1996': Math.round((9496 - m.d0) / 7), '10': n - 521, '3': n - 157 }[S.range]; from = Math.max(0, Math.min(n - 60, from));
    var log = !yr && !points(k), f = function (v) { return log ? Math.log(v) : v; }, lo = Infinity, hi = -Infinity;
    for (i = from; i < n; i++) if (ok(A[i])) { lo = Math.min(lo, f(A[i])); hi = Math.max(hi, f(A[i])); }
    if (!(hi > lo)) { lo -= 1; hi += 1; } var pad = (hi - lo) * .05; lo -= pad; hi += pad;
    var X = function (i) { return L + (W - L - RR) * (i - from) / (n - 1 - from); }, Y = function (v) { return T + (mid - T - 12) * (hi - f(v)) / (hi - lo); }, pl = yr ? -100 : 0, Q = function (v) { return mid + 8 + (H - B - mid - 8) * (100 - v) / (100 - pl); };
    m.rec.forEach(function (r) { var x0 = X(Math.max(from, (r[0] - m.d0) / 7)), x1 = X(Math.min(n - 1, (r[1] - m.d0) / 7)); if (x1 > x0) g += '<rect x="' + x0.toFixed(1) + '" y="' + T + '" width="' + Math.max(1, x1 - x0).toFixed(1) + '" height="' + (H - T - B) + '" fill="#8a91a0" fill-opacity=".13"/>'; });
    (log ? [1e-6, .1, .2, .5, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 1e4, 2e4, 5e4, 1e5].filter(function (v) { return f(v) > lo && f(v) < hi; }) : ticks(lo, hi, 4)).forEach(function (v) { g += '<line class="' + (v === 0 && !log ? 'z' : 'g') + '" x1="' + L + '" x2="' + (W - RR) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '"/><text x="' + (W - RR + 6) + '" y="' + (Y(v) + 4).toFixed(1) + '">' + (yr && !points(k) ? sg(v, 0) + '%' : big(v)) + '</text>'; });
    (yr ? [-100, 0, 100] : [0, 20, 80, 100]).forEach(function (v) { g += '<line class="' + (yr && !v ? 'z' : 'g') + '" x1="' + L + '" x2="' + (W - RR) + '" y1="' + Q(v).toFixed(1) + '" y2="' + Q(v).toFixed(1) + '"/><text x="' + (W - RR + 6) + '" y="' + (Q(v) + 4).toFixed(1) + '">' + (yr ? sg(v, 0) : v) + '</text>'; });
    m.events.forEach(function (e) { if (e.k !== 'top') return; var i = (iso(e.d) - m.d0) / 7; if (i < from) return; g += '<line x1="' + X(i).toFixed(1) + '" x2="' + X(i).toFixed(1) + '" y1="' + T + '" y2="' + (H - B) + '" stroke="#fcd34d" stroke-opacity=".45" stroke-dasharray="3 3"/>'; });
    var line = function (arr, y, c, w) { var p = '', up = false; for (var i = from; i < n; i++) { if (!ok(arr[i])) { up = false; continue; } p += (up ? 'L' : 'M') + X(i).toFixed(1) + ' ' + y(arr[i]).toFixed(1); up = true; } return '<path d="' + p + '" fill="none" stroke="' + c + '" stroke-width="' + w + '" stroke-linejoin="round"/>'; };
    g += line(A, Y, '#e8ebf1', 1.5) + line(P, Q, BLUE, 1.6);
    var y0 = dt(m.d0 + from * 7).getUTCFullYear(), y1 = dt(m.d0 + n * 7).getUTCFullYear(), st = Math.max(1, Math.ceil((y1 - y0) / (W / 80)));
    for (var q = y0 + 1; q <= y1; q++) if ((q - y0 - 1) % st === 0) { var xi = X((Date.UTC(q, 0, 1) / DAY - m.d0) / 7); if (xi > L + 14 && xi < W - RR - 10) g += '<text text-anchor="middle" x="' + xi.toFixed(1) + '" y="' + (H - 6) + '">' + q + '</text>'; }
    g += '<text class="v" x="' + (L + 4) + '" y="' + (T + 10) + '">' + esc(cap(name(k))) + (yr ? ', change on a year' : '') + '</text><text class="v" x="' + (L + 4) + '" y="' + (mid + 20) + '">This list' + (yr ? ', change on a year' : ', 0 to 100') + '</text><line id="hx" x1="-9" x2="-9" y1="' + T + '" y2="' + (H - B) + '" stroke="#fff" stroke-opacity=".5"/>';
    svg.innerHTML = g;
    svg.onpointermove = function (e) {
      var b = svg.getBoundingClientRect(), i = Math.round(from + ((e.clientX - b.left) * W / b.width - L) / (W - L - RR) * (n - 1 - from)); i = Math.max(from, Math.min(n - 1, i));
      var h = svg.querySelector('#hx'); h.setAttribute('x1', X(i)); h.setAttribute('x2', X(i));
      tip('<b>' + day(Math.min(m.d0 + i * 7, iso(S.ix.day))) + '</b><br>' + esc(cap(name(k))) + ' ' + (yr ? sg(A[i], 1) + (points(k) ? ' points' : '%') : big(A[i])) + '<br>This list ' + (yr ? sg(P[i], 0) : ok(P[i]) ? P[i] + ' of 100' : '–'), e);
    };
    svg.onpointerleave = function () { svg.querySelector('#hx').setAttribute('x1', -9); svg.querySelector('#hx').setAttribute('x2', -9); tip(null); };
    $('o-keys').innerHTML = '<span class="wb-key"><i style="background:#e8ebf1"></i>' + esc(cap(name(k))) + (log ? ' (equal steps are equal per cent)' : '') + '</span><span class="wb-key"><i style="background:' + BLUE + '"></i>This list</span><span class="wb-key"><i style="background:#4a4e58"></i>US recession</span><span class="wb-key"><i style="background:#fcd34d"></i>S&amp;P 500 top before a fall of 10% or more</span>';
    $('o-hist-sub').textContent = first >= 0 ? 'since ' + short(m.d0 + first * 7) + ', week by week' : '';
    var W1 = [['spx', 'S&P 500']]; if (d.s !== 'spx') W1.push([d.s, cap(name(d.s))]);
    chips('o-with', W1, k, function (x) { S.on = x; hist(); }); chips('o-mode', [['level', 'Reading'], ['year', 'Change on a year']], S.mode, function (x) { S.mode = x; hist(); });
    chips('o-range', [['all', 'All'], ['1996', 'Since 1996'], ['10', '10 years'], ['3', '3 years']], S.range, function (x) { S.range = x; hist(); });
  }
  function label(r) { return r.n && r.n !== r.s ? r.n : r.s; }
  function bars(el, list, val, txt, o) {
    var mx = Math.max.apply(null, list.map(function (r) { return Math.abs(val(r)); }).concat([1e-9]));
    el.innerHTML = list.map(function (r) {
      var v = val(r), w = Math.abs(v) / mx * 50;
      return '<div class="r' + (r.spx ? ' spx' : '') + '" title="' + esc(r.s + (r.n ? '\n' + r.n : '')) + '"><span class="n">' + esc(label(r)) + '</span><span class="b"><i style="' + (v >= 0 ? 'left:50%' : 'right:50%') + ';width:' + w.toFixed(1) + '%;background:' + (v >= 0 ? BLUE : ORANGE) + '"></i></span><b class="' + cls(v) + '">' + txt(v, r) + '</b></div>';
    }).join('') || '<p class="wb-note">' + (o || 'None.') + '</p>';
  }
  function chTxt(v, r) { return r.u ? (Math.abs(v) >= 100 ? (v > 0 ? '+' : '') + big(v) : sg(v, 2) + ' pt') : sg(v, 1) + '%'; }
  function drive() {
    var P = S.d.rows.filter(function (r) { return ok(r.p) && r.p; }).sort(function (a, b) { return b.p - a.p; });
    var T = function (v, r) { return r.q != null ? chTxt(r.q, r) : r.y != null ? chTxt(r.y, r) : ''; };
    bars($('o-up'), P.filter(function (r) { return r.p > 0; }).slice(0, 10), function (r) { return r.p; }, T, 'Nothing pushes it up today.');
    bars($('o-dn'), P.filter(function (r) { return r.p < 0; }).reverse().slice(0, 10), function (r) { return r.p; }, T, 'Nothing pulls it down today.');
    [].forEach.call(document.querySelectorAll('#o-up .r b,#o-dn .r b'), function (b) { b.className = 'mut'; });
  }
  /* shelves and country tables: leaders and laggards, the S&P 500 beside them */
  function rankv() {
    var d = S.d, k = S.rank, shelf = d.k === 's' || d.k === 'p'; $('s-rank').hidden = d.k === 'b' || d.rows.length < 4; if ($('s-rank').hidden) return;
    var has = function (q) { return d.rows.filter(function (r) { return ok(r[q]); }).length; }; if (has(k) < 3) k = S.rank = has('y') >= 3 ? 'y' : 'q';
    var unit = d.rows.filter(function (r) { return ok(r[k]) && r.u; }).length * 2 > d.rows.filter(function (r) { return ok(r[k]); }).length ? 1 : 0, L = d.rows.filter(function (r) { return ok(r[k]) && r.u === unit; }).sort(function (a, b) { return b[k] - a[k]; });
    var money = unit && L.length && Math.max(Math.abs(L[0][k]), Math.abs(L[L.length - 1][k])) > 1e4;      // amounts in many currencies: compared by how unusual each is
    if (money) L = L.filter(function (r) { return ok(r.z); }).sort(function (a, b) { return b.z - a.z; });
    var s = { s: 'SPX', n: 'S&P 500', u: 0, spx: 1, q: chg('spx', 13), y: chg('spx', 52) }, half = L.length > 24 ? 12 : Math.ceil(L.length / 2);
    $('o-rank-h').innerHTML = (shelf ? 'Leaders and laggards' : 'Where it is rising and where it is falling') + ' <span>' + (k === 'q' ? 'change over 13 weeks' : 'change on a year') + (money ? ', in each one\'s own money, longest bars the most unusual' : '') + '</span>';
    chips('o-rank-c', [['q', '13 weeks'], ['y', 'A year']].filter(function (x) { return has(x[0]) >= 3; }), k, function (x) { S.rank = x; rankv(); });
    var mx = !L.length ? 1 : money ? 4 : Math.max(Math.abs(L[0][k]), Math.abs(L[L.length - 1][k]));
    $('o-rank').innerHTML = '<div class="wb-rows" id="rk-a"></div><div class="wb-rows" id="rk-b"></div>';
    var f = function (r) { return money ? r.z : Math.sign(r[k]) * Math.min(Math.abs(r[k]), mx); };
    bars($('rk-a'), (unit ? [] : [s]).concat(L.slice(0, half)), f, function (v, r) { return chTxt(r[k], r); }); bars($('rk-b'), L.length > 24 ? L.slice(-12) : L.slice(half), f, function (v, r) { return chTxt(r[k], r); });
  }
  function fifths(id, f, o, cap2) {
    var svg = $(id), wh = size(svg, 220), W = wh[0], H = wh[1], L = 6, RR = 50, T = 20, B = 36, v = f.q.map(function (x) { return outVal(o, x[0]); }), all = outVal(o, f.all[0]), g = '', q = S.d.now.q;
    var lo = Math.min.apply(null, v.concat([all, 0]).filter(ok)), hi = Math.max.apply(null, v.concat([all, 0]).filter(ok)); if (hi === lo) hi = lo + 1; var p = (hi - lo) * .12; if (hi > 0) hi += p; if (lo < 0) lo -= p;
    var Y = function (x) { return T + (H - T - B) * (hi - x) / (hi - lo); }, w = (W - L - RR) / 5;
    ticks(lo, hi, 3).forEach(function (x) { g += '<line class="' + (x ? 'g' : 'z') + '" x1="' + L + '" x2="' + (W - RR) + '" y1="' + Y(x).toFixed(1) + '" y2="' + Y(x).toFixed(1) + '"/><text x="' + (W - RR + 6) + '" y="' + (Y(x) + 4).toFixed(1) + '">' + (o === 'fall' || o === 'recession' ? num(x, 0) + '%' : points(o) ? sg(x, 1) : sg(x, 0) + '%') + '</text>'; });
    ['0–20', '20–40', '40–60', '60–80', '80–100'].forEach(function (t, i) {
      var x = L + w * i + w * .16, c = L + w * (i + .5); g += '<text text-anchor="middle" x="' + c.toFixed(1) + '" y="' + (H - 20) + '"' + (i === q ? ' class="v"' : '') + '>' + t + '</text>' + (i === q ? '<text class="v" text-anchor="middle" x="' + c.toFixed(1) + '" y="' + (H - 6) + '">now</text>' : '');
      if (!ok(v[i])) { g += '<text text-anchor="middle" x="' + c.toFixed(1) + '" y="' + (Y(0) - 6).toFixed(1) + '">few</text>'; return; }
      var y0 = Y(Math.max(v[i], 0)), y1 = Y(Math.min(v[i], 0)); g += '<rect x="' + x.toFixed(1) + '" y="' + y0.toFixed(1) + '" width="' + (w * .68).toFixed(1) + '" height="' + Math.max(1, y1 - y0).toFixed(1) + '" rx="3" fill="' + (o === 'fall' || o === 'recession' ? ORANGE : v[i] >= 0 ? BLUE : ORANGE) + '"' + (i === q ? '' : ' fill-opacity=".6"') + '/><text class="v" text-anchor="middle" x="' + c.toFixed(1) + '" y="' + (v[i] >= 0 ? y0 - 5 : y1 + 13).toFixed(1) + '">' + outTxt(o, v[i]).replace(' points', '') + '</text>';
    });
    if (ok(all)) g += '<line x1="' + L + '" x2="' + (W - RR) + '" y1="' + Y(all).toFixed(1) + '" y2="' + Y(all).toFixed(1) + '" stroke="#fff" stroke-dasharray="5 4" stroke-opacity=".7"/>';
    svg.innerHTML = g; $(id + '-n').textContent = cap2 + ': ' + what(o) + ', by the reading at the start. Dashed: usual (' + outTxt(o, all) + ').';
  }
  function record() {
    var d = S.d, e = d.ev, T = d.tests, O = Object.keys(e.fifths), o = S.out && O.indexOf(S.out) >= 0 ? S.out : S.out = (d.on.filter(function (x) { return O.indexOf(x) >= 0; })[0] || O[0]), y = dt(e.cut).getUTCFullYear(), say = [];
    Object.keys(T).forEach(function (k) {
      var t = T[k], up = t.a[0] * d.turn; if (!ok(t.a[0]) || !ok(t.b[0])) return;
      var why = t.pass ? '' : d.hind ? 'not counted, its stocks were picked with hindsight' : k === 'recession' && t.few && Math.min(t.few[0], t.few[1]) < 2 ? 'too few recessions to judge' : Math.abs(t.a[1]) < 2 || Math.abs(t.a[3]) < 2 ? 'no firm link in the first period' : t.a[0] * t.b[0] < 0 ? 'the link turned around in the second period' : Math.abs(t.b[1]) < 2 || Math.abs(t.b[3]) < 2 ? 'the link faded in the second period' : 'too close to luck';
      say.push('<b>' + (t.pass ? 'Held' : 'Did not hold') + '</b> · ' + cap(what(k)) + (t.pass ? ': a high reading came before ' + claim(k, up) + '.' : ': ' + why + '.'));
    });
    $('o-rec').innerHTML = say.length ? say.map(function (x) { return '<p>' + x + '</p>'; }).join('') : '<p>There is not enough history to test it in two separate periods.</p>';
    chips('o-out', O.map(function (k) { return [k, k === 'fall' ? 'Falls of 10%+' : cap(name(k))]; }), o, function (k) { S.out = k; record(); });
    fifths('o-fa', e.fifths[o][0], o, 'Before ' + y); fifths('o-fb', e.fifths[o][1], o, 'Since ' + y);
    var side = e.side > 0 ? 'high' : 'low';
    $('o-tops').innerHTML = '<thead><tr><th class="n">Top</th><th>At the top</th><th>' + (side === 'high' ? 'Highest' : 'Lowest') + ' in 26 weeks before</th><th>Warned</th></tr></thead><tbody>' + e.tops.slice().reverse().map(function (t) {
      var ev = S.m.events.filter(function (x) { return x.d === t[0] && x.k === 'top'; })[0] || {}, f = function (v) { return v == null ? '–' : side === 'high' ? v : 100 - v; };
      return '<tr><th class="n">' + esc(ev.n || t[0]) + '<small>' + day(iso(t[0])) + (ok(ev.f) ? ', fell ' + num(-ev.f, 0) + '%' : '') + '</small></th><td>' + f(t[1]) + '</td><td>' + f(t[2]) + '</td><td>' + (t[2] == null ? 'no history' : t[3] == null ? '<span class="mut">no</span>' : '<b>' + t[3] + ' wk before</b>') + '</td></tr>';
    }).join('') + '</tbody>';
    var A = e.alarms;
    $('o-alarm').innerHTML = 'A warning here is a ' + side + ' reading: ' + (side === 'high' ? '80 or more' : '20 or less') + '. ' + (A.n ? 'Counting each new warning once, a fall of 10% or more followed ' + A.hit + ' of ' + A.n + ' within 26 weeks, so ' + (A.n - A.hit) + ' were false alarms. On any week the odds are ' + num(A.usual * 100, 0) + '%.' : 'It gave no finished warning yet.');
    var svg = $('o-lead'), wh = size(svg, 220), W = wh[0], H = wh[1], Lx = 6, RR = 40, w = (W - Lx - RR) / e.lead.length, Y = function (v) { return 14 + (H - 46) * (1 - v) / 2; }, g = '', best = e.lead.reduce(function (a, b) { return ok(b[1]) && (!a || Math.abs(b[1]) > Math.abs(a[1])) ? b : a; }, null);
    [-1, -.5, 0, .5, 1].forEach(function (v) { g += '<line class="' + (v ? 'g' : 'z') + '" x1="' + Lx + '" x2="' + (W - RR) + '" y1="' + Y(v) + '" y2="' + Y(v) + '"/><text x="' + (W - RR + 6) + '" y="' + (Y(v) + 4) + '">' + num(v, 1) + '</text>'; });
    e.lead.forEach(function (p, i) { if (!ok(p[1])) return; g += '<rect x="' + (Lx + w * i + 1).toFixed(1) + '" y="' + Math.min(Y(p[1]), Y(0)).toFixed(1) + '" width="' + (w - 2).toFixed(1) + '" height="' + Math.max(1, Math.abs(Y(p[1]) - Y(0))).toFixed(1) + '" fill="' + (p[1] >= 0 ? BLUE : ORANGE) + '"' + (p === best ? '' : ' fill-opacity=".55"') + '/>'; if (p[0] % 26 === 0) g += '<text text-anchor="middle" x="' + Math.max(42, Math.min(W - RR - 30, Lx + w * (i + .5))).toFixed(1) + '" y="' + (H - 8) + '">' + (p[0] ? Math.abs(p[0]) + (p[0] < 0 ? ' wk behind' : ' wk ahead') : 'same time') + '</text>'; });
    svg.innerHTML = g;
    $('o-lead-n').textContent = best ? 'The link with ' + the(d.s) + '\'s 13-week move is closest ' + (best[0] ? Math.abs(best[0]) + ' weeks ' + (best[0] > 0 ? 'after the reading, so the list tends to lead.' : 'before the reading, so the list tends to follow.') : 'at the same time.') : '';
  }
  var COL = [['q', '13 weeks'], ['y', 'A year'], ['v', 'Now'], ['b', 'A year ago'], ['z', 'How unusual'], ['p', 'Push'], ['d', 'As of']];
  function rows() {
    var d = S.d, open = d.rows.some(function (r) { return ok(r.v); }), C = COL.filter(function (c) { return open || c[0] !== 'v' && c[0] !== 'b'; }), k = S.sort || (d.rows.filter(function (r) { return ok(r.q); }).length * 2 >= d.rows.length ? 'q' : 'y'), w = S.rq.toLowerCase().split(/\s+/).filter(Boolean);
    var L = d.rows.filter(function (r) { return w.every(function (x) { return (r.s + ' ' + r.n).toLowerCase().indexOf(x) >= 0; }); }).sort(function (a, b) { var x = a[k], y = b[k]; return (x == null) - (y == null) || (x < y ? 1 : x > y ? -1 : 0); });
    var sp = { s: 'S&P 500', n: '', spx: 1, u: 0, q: chg('spx', 13), y: chg('spx', 52), v: S.m.s.spx[S.m.s.spx.length - 1], b: S.m.s.spx[S.m.s.spx.length - 53], d: S.m.to || S.ix.day };
    var cell = function (r, c) { var v = r[c]; return c === 'd' ? '<td class="mut">' + (v ? day(iso(v)) : '–') + '</td>' : c === 'q' || c === 'y' ? '<td class="' + cls(v) + '">' + (ok(v) ? chTxt(v, r) : '–') + '</td>' : c === 'z' ? '<td>' + sg(v, 1) + '</td>' : c === 'p' ? '<td class="' + cls(v) + '">' + (ok(v) ? sg(v * 100, 1) : '–') + '</td>' : '<td>' + big(v) + '</td>'; };
    $('o-rows').innerHTML = '<thead><tr><th class="n">Row</th>' + C.map(function (c) { return '<th data-c="' + c[0] + '"' + (c[0] === k ? ' style="color:#4da3ff"' : '') + '>' + c[1] + '</th>'; }).join('') + '</tr></thead><tbody>' + [sp].concat(L).map(function (r) { return '<tr' + (r.spx ? ' class="spx"' : '') + '><th class="n" title="' + esc(r.s + '\n' + (r.n || '')) + '">' + (r.spx ? 'S&amp;P 500' : esc(r.s) + (r.n && r.n !== r.s ? '<small>' + esc(r.n) + '</small>' : '')) + '</th>' + C.map(function (c) { return cell(r, c[0]); }).join('') + '</tr>'; }).join('') + '</tbody>';
    $('o-rows').onclick = function (e) { var t = near(e, 'th[data-c]'); if (t) { S.sort = t.getAttribute('data-c'); rows(); } };
    $('o-rows-sub').textContent = d.live + ' of ' + d.rows_n + ' live. "How unusual" is in standard deviations of its own last ten years';
    $('o-cut').textContent = d.cut ? 'This list was cut at 500 rows when it was copied from TradingView, so its other rows are missing here.' : '';
    $('o-blank-d').hidden = !(d.blank || []).length; $('o-blank-s').textContent = (d.blank || []).length + ' rows without a free source or too young to read'; $('o-blank').textContent = (d.blank || []).join(' · ');
  }
  function one() {
    var d = S.d; $('wb-board').hidden = true; $('wb-one').hidden = false; $('wb-all').classList.remove('on');
    document.title = (d.n || d.l) + ' — watchlist barometer — JustHodl AI';
    head(); var live = d.verdict !== 'blank';
    ['s-hist', 's-drive', 's-rec', 's-rank'].forEach(function (i) { $(i).hidden = !live; });
    if (!live) { $('o-status').textContent = d.rows_n + ' rows, none live'; $('o-say').innerHTML = '<p><b>None of its rows has a free source with enough history yet.</b> The list keeps its place and starts reading by itself once a row does.</p>'; d.live = 0; rows(); return; }
    $('o-status').textContent = d.live + ' of ' + d.rows_n + ' rows live · as of ' + day(iso(d.asof)) + ' · read against ' + the(d.s) + ' · record judged ' + day(iso(S.ix.judged));
    S.on = 'spx'; S.out = null; S.sort = null; S.rank = 'q'; S.rq = ''; $('o-q').value = ''; sayNow(); hist(); drive(); rankv(); record(); rows();
  }
  function route() {
    var m = /[#&]l=([^&]+)/.exec(location.hash), id = m && decodeURIComponent(m[1]); tip(null);
    if (!id) { S.d = null; $('wb-one').hidden = true; $('wb-board').hidden = false; $('wb-all').classList.add('on'); document.title = 'Watchlist barometers — JustHodl AI'; if (S.ix) { spx(); board(); } return; }
    var x = S.ix.lists.filter(function (l) { return l.id === id || l.t === id; })[0];
    if (!x) { location.hash = ''; return; }
    get('/data/watch-barometers/l/' + encodeURIComponent(x.id) + '.json').then(function (d) { S.d = d; one(); scrollTo(0, 0); document.body.setAttribute('data-wb-ready', x.t); }).catch(function () { $('wb-board').hidden = true; $('wb-one').hidden = false; $('o-name').textContent = x.n; $('o-say').innerHTML = '<p>This list could not be read just now. Try again in a minute.</p>'; });
  }
  Promise.all([get('/data/watch-barometers.json'), get('/data/watch-barometers/market.json')]).then(function (a) {
    S.ix = a[0]; S.m = a[1]; route(); addEventListener('hashchange', route);
    $('wb-q').oninput = function () { S.q = this.value; board(); }; $('wb-g').onchange = function () { S.g = this.value; board(); }; $('o-q').oninput = function () { S.rq = this.value; rows(); };
    var t; addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.d && S.d.verdict !== 'blank') { hist(); record(); } }, 150); });
    if (!S.d) document.body.setAttribute('data-wb-ready', 'board');
  }).catch(function () { $('wb-status').textContent = 'The readings could not be read just now. Try again in a minute.'; });
})();
