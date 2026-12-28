/* jh-barometers.js 4.2.0 -- barometers.html: Khalid's TradingView watchlists, each as one live reading with its record.
   Reads data/watch-barometers.json (every list), data/watch-barometers/l/<id>.json (one list) and data/watch-barometers/market.json
   (the S&P 500 and the other markets week by week), all written once a day by scripts/watch_barometers.
   Khalid, 2026-12-26: "best visuals throughout all lists ... so you can have all the different tickers there and then combine them all to
   come up with single verdict that would be the call of the whole list".
   Nothing is worked out here that the engine did not publish, but the change on a year of the reading and of a market line.
   Its second word, the same day: read each list's name first, work out what it is trying to achieve, then pick the picture. So a list opens
   on its question, the answer in words, one picture chosen by its purpose (jh-watch-views.js) and the tickers behind it.
   Khalid, 2026-12-27: "sort tradingview by color tag and that should be the first icons in there": his seven colors open the page, a color's own
   list opens on its tickers with live prices, and every ticker shows its color wherever it stands.
   jh-reskin-skip: blue and orange carry meaning here and lose it when the site build remaps them. */
(function () {
  'use strict';
  var R = window.JHWatchRail, $ = function (id) { return document.getElementById(id); }, esc = R.esc;
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], DAY = 864e5;
  var BLUE = '#338ced', ORANGE = '#e76624';
  var S = { ix: null, m: null, d: null, f: 'all', g: 'all', q: '', on: 'spx', mode: 'level', range: 'all', out: null, rank: 'q', sort: null, rq: '', view: null, val: 'y', ts: 'push', pick: null, rows: [] };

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

  function arrow(d) { return d > 0 ? '<span class="up">▲</span>' : d < 0 ? '<span class="dn">▼</span>' : '<span class="mut">■</span>'; }
  function split(up, mid, dn) { var n = up + mid + dn || 1, f = function (v, c) { return v ? '<i style="width:' + (v / n * 100).toFixed(1) + '%;background:' + c + '"></i>' : ''; }; return '<div class="wb-split" role="img" aria-label="' + up + ' up, ' + mid + ' near usual, ' + dn + ' down">' + f(up, BLUE) + f(mid, '#4a4e58') + f(dn, ORANGE) + '</div>'; }

  /* ---------- the board: every list ---------- */
  function chg(k, n) { var a = S.m.s[k], z = a.length - 1, v = a[z], b = a[z - n]; return !ok(v) || !ok(b) ? null : points(k) ? v - b : (v / b - 1) * 100; }
  function spx() {
    if (!S.m) return;
    var a = S.m.s.spx, z = a.length - 1, w = a.slice(-261), lo = Math.min.apply(null, w.filter(ok)), hi = Math.max.apply(null, w.filter(ok));
    $('wb-spx').hidden = false;
    $('wb-spx').innerHTML = '<b>S&amp;P 500</b><b>' + num(a[z], 0) + '</b><span>13 weeks <span class="' + cls(chg('spx', 13)) + '">' + sg(chg('spx', 13), 1) + '%</span></span><span>a year <span class="' + cls(chg('spx', 52)) + '">' + sg(chg('spx', 52), 1) + '%</span></span>' + spark(w.map(function (v) { return ok(v) ? (v - lo) / (hi - lo) * 100 : null; }), '#6fb2ff') + '<span class="mut">last five years</span>';
  }
  function tint(x) { var a = x.ans || [0]; if (!a[0] || x.v == null) return '#c3c8d2'; var bad = x.f === 'a' || x.t === 'INFL'; return (a[0] > 0) === bad ? '#ff9458' : '#6fb2ff'; }
  function card(x) {
    var s = R.state(x), a = x.ans || [0, 0, x.v == null ? 'No live tickers yet' : ''];
    return '<a class="wb-card" href="' + esc(R.href(x)) + '" title="' + esc(x.n) + '">' + R.tile(x) + '<span class="nm">' + esc(x.n) + '</span><span class="v">' + (x.v == null ? '–' : x.v) + '</span>' +
      '<span class="qa"><i>' + esc(x.ask || '') + '</i><b style="color:' + tint(x) + '">' + esc(a[2]) + '</b>' + (x.dp ? '<span class="y">' + esc(window.JHWatchWhy.split(x.dp[0])[1]) + '</span>' : '') + '</span><span class="ft">' + spark(x.sp, s.c) + (x.v == null ? '' : '<span title="Change on a month and on a year">' + sg(ok(x.a) ? x.v - x.a : null, 0) + ' mo · ' + sg(ok(x.b) ? x.v - x.b : null, 0) + ' yr</span>') + (x.vd === 'before' ? '<span class="wb-vd before">Held up in tests</span>' : '') + '</span></a>';
  }
  /* his 499 lists read as answers to the questions they were built for */
  var ASK = [
    ['CR', 'Is a large fall near?', function (x) { return x.f === 'a' && x.k === 'b' && x.s === 'spx' ? side(x) : null; }, 1, 'warn', 'calm'],
    ['GL', 'Is liquidity coming in?', function (x) { return x.g === 'GL' && x.w !== 'race' ? side(x) : x.g === 'FD' && x.f !== 'a' && (x.w === 'line' || x.w === 'tide') ? side(x) : null; }, 0, 'coming in', 'draining'],
    ['DX', 'Is the dollar getting stronger?', function (x) { return x.k === 'b' && x.s === 'dxy' ? call0(x) : null; }, 0, 'stronger', 'weaker'],
    ['US', 'Is the US economy growing?', function (x) { return x.k === 'b' && x.s === 'rec' ? call0(x) : null; }, 0, 'growing', 'slowing'],
    ['WE', 'Is the rest of the world growing?', function (x) { return /^(WE|CT)$/.test(x.g) && x.w !== 'race' && x.k !== 's' ? side(x) : null; }, 0, 'growing', 'slowing'],
    ['IN', 'Is inflation rising?', function (x) { return x.k === 'b' && x.s === 'cpi' || x.g === 'IN' && x.k === 'w' ? side(x) : null; }, 1, 'rising', 'cooling'],
    ['RT', 'Are interest rates heading up?', function (x) { return x.k === 'b' && /^us(2|10)y$/.test(x.s) ? call0(x) : null; }, 0, 'up', 'down'],
    ['CD', 'Are credit and banks healthy?', function (x) { return x.g === 'CD' && x.k === 'b' ? side(x) * (x.f === 'a' ? -1 : 1) : null; }, 0, 'healthy', 'strained'],
    ['RO', 'Is the market taking risk?', function (x) { return /^(RO|BS)$/.test(x.g) && x.k === 'b' ? side(x) * (x.f === 'a' ? -1 : 1) : null; }, 0, 'risk on', 'risk off'],
    ['CY', 'Do the signs favor crypto?', function (x) { return x.k === 'b' && x.s === 'btc' ? call0(x) : null; }, 0, 'for it', 'against it'],
    ['CM', 'Are gold, oil and copper strong?', function (x) { return x.k === 'b' && /^(gold|oil|copper)$/.test(x.s) || x.g === 'CM' && x.k === 's' ? side(x) : null; }, 0, 'strong', 'weak'],
    ['HS', 'Is housing strong?', function (x) { return x.g === 'HS' ? side(x) : null; }, 0, 'strong', 'weak'],
    ['IX', 'Do your stock shelves beat the S&P 500?', function (x) { return /^(IX|ET|ST)$/.test(x.g) && /beat/.test((x.ans || [])[2] || '') ? side(x) : null; }, 0, 'ahead', 'behind']];
  function side(x) { return x.v == null || !x.ans ? null : x.ans[0]; }
  function call0(x) { return x.v == null || !x.c || x.c[0] == null ? null : x.c[0]; }
  function proven(A) { var k = A.filter(function (a) { return a[0].vd === 'before'; }).length; return k ? k + (k === 1 ? ' of them has' : ' of them have') + ' held up as a forecast in both test periods.' : 'None of them has held up as a forecast in both test periods.'; }
  function asked(L) {
    $('wb-ask').innerHTML = ASK.map(function (q) {
      var A = L.map(function (x) { return [x, q[2](x)]; }).filter(function (a) { return a[1] != null && !isNaN(a[1]); }), y = A.filter(function (a) { return a[1] > 0; }), n = A.filter(function (a) { return a[1] < 0; }), m = A.length - y.length - n.length; if (A.length < 3) return '';
      var w = y.length > n.length * 1.5 && y.length >= A.length * .4 ? 1 : n.length > y.length * 1.5 && n.length >= A.length * .4 ? -1 : 0, hi = q[3] ? ORANGE : BLUE, lo = q[3] ? BLUE : ORANGE, txt = w > 0 ? 'Yes, most say so' : w < 0 ? 'No, most say not' : 'Split', col = !w ? '#e8ebf1' : w > 0 === !q[3] ? '#6fb2ff' : '#ff9458';
      var top = (w < 0 ? n : w > 0 ? y : A).slice().sort(function (a, b) { return R.predicts(b[0]) - R.predicts(a[0]) || (b[0].vd === 'before') - (a[0].vd === 'before') || Math.abs(b[0].v - 50) * Math.sqrt(b[0].r) - Math.abs(a[0].v - 50) * Math.sqrt(a[0].r); }).slice(0, 3);
      return '<div class="qq"><div class="t"><span style="color:rgb(' + R.rgb(q[0]) + ')">' + R.svg(q[0]) + '</span><p>' + esc(q[1]) + '</p></div><h3 style="color:' + col + '">' + txt + '</h3>' + '<div class="wb-split"><i style="width:' + (y.length / A.length * 100).toFixed(1) + '%;background:' + hi + '"></i><i style="width:' + (m / A.length * 100).toFixed(1) + '%;background:#4a4e58"></i><i style="width:' + (n.length / A.length * 100).toFixed(1) + '%;background:' + lo + '"></i></div><div class="n"><span><b>' + y.length + '</b> ' + q[4] + '</span><span><b>' + m + '</b> between</span><span><b>' + n.length + '</b> ' + q[5] + '</span></div>' + top.map(function (a) { return '<a href="' + esc(R.href(a[0])) + '"><b>' + esc(a[0].n.length > 46 ? a[0].n.slice(0, 45) + '…' : a[0].n) + '</b><span style="color:' + tint(a[0]) + '">' + esc((a[0].ans || [])[2]) + '</span></a>'; }).join('') + '<p class="pf">' + proven(A) + '</p></div>';
    }).join('');
  }
  /* every subject with all its lists read as one: the crash lists in full, the rest as cards, those whose link held up first */
  function subjects() {
    var E = window.JHWatchEdge; if (!E) return;
    (S.tp ? Promise.resolve(S.tp) : get('/data/watch-barometers/topics.json')).then(function (d) {
      S.tp = d; var T = d.topics.filter(function (t) { return ok(t.now); }), a = T.filter(function (t) { return t.id === 'fall'; })[0] || T[0]; if (!a) return;
      var el = $('wb-ask'), rest = T.filter(function (t) { return t !== a; }).sort(function (x, y) { return E.rank(x) - E.rank(y); }); el.className = 'wb-top';
      el.innerHTML = '<div class="qq big">' + E.full(a, null, {}) + '</div><div class="wb-asks">' + rest.map(E.small).join('') + '</div>';
      document.body.setAttribute('data-wb-topics', T.length);
    }).catch(function () {});
  }
  /* one line a market: every barometer about it, taken together, and how that call did before */
  function together() {
    var T = (S.ix.together || []).slice().sort(function (a, b) { return (b.s === 'spx') - (a.s === 'spx') || b.n - a.n; }); $('s-tog').hidden = !T.length; if (!T.length) return;
    var right = function (t) {
      if (!t.d) return '<span class="mut">no side today</span>';
      var p = t.past[t.d > 0 ? 'up' : 'down'], b = p[1]; if (b[2] == null) return '<span class="mut">too few cases</span>';
      return 'right ' + num(b[2] * 100, 0) + '%, usual ' + num(b[3] * 100, 0) + '%' + (t.holds ? ' <span class="wb-vd before">held</span>' : '');
    };
    $('wb-tog').innerHTML = '<div class="r h"><span>Market</span><span>The call</span><span>Lists up and down</span><span>Same call before, since ' + dt(T[0].cut).getUTCFullYear() + '</span></div>' + T.map(function (t) {
      return '<div class="r"><b>' + esc(R.ABOUT[t.s] || t.s) + '</b><span>' + arrow(t.d) + ' ' + (t.d > 0 ? 'Up' : t.d < 0 ? 'Down' : 'No side') + ' <span class="mut">' + t.up + ' up, ' + t.dn + ' down</span></span>' + split(t.up, t.n - t.up - t.dn, t.dn) + '<span class="rc">' + right(t) + '</span></div>';
    }).join('');
    var h = T.filter(function (t) { return t.holds; });
    $('wb-tog-n').textContent = 'Right means the market moved that way over the next 13 weeks (26 for inflation, housing and business activity). ' + (h.length ? 'Only the calls marked held did better than usual in both test periods.' : 'None of these joint calls beat the usual odds in both test periods, so read them as where your lists stand today, not as a forecast.');
  }
  /* the signs of the day and the stories they make, once for the board and for every list */
  function causes() { return S.why ? Promise.resolve(S.why) : get('/data/watch-barometers/causes.json').then(function (d) { S.why = d; return d; }); }
  function behindAll() { causes().then(function (C) { var el = $('wb-why'), h = window.JHWatchWhy.board(C); el.hidden = !h; el.innerHTML = h; }).catch(function () {}); }
  function deep() {
    var d = S.d, W = window.JHWatchWhy, p = d.deep; $('s-why').hidden = $('o-why').hidden = !p; if (!p) return;
    $('o-why').textContent = W.split(p.say)[1];
    causes().then(function (C) { if (S.d !== d) return; $('o-deep').innerHTML = W.full(d, C); W.hover($('o-deep'), C, tip); document.body.setAttribute('data-wb-why', d.id); }).catch(function () { $('s-why').hidden = true; });
  }
  function board() {
    var d = S.ix, L = d.lists, c = d.counts, q = S.q.toLowerCase().split(/\s+/).filter(Boolean);
    $('wb-status').textContent = c.lists + ' lists · ' + num(c.live, 0) + ' of ' + num(c.rows, 0) + ' tickers live · read ' + day(iso(d.day)) + ' · lists as captured ' + day(iso(d.captured.slice(0, 10))) + ' · updated once a day';
strip7(); behindAll(); asked(L); subjects(); together(); crashAll();
    var F = [['all', 'All', c.lists], ['before', 'Came before', c.before], ['with', 'Moves with it', c['with']], ['none', 'No steady signal', c.none], ['short', 'Too short', c.short], ['blank', 'No live rows', c.blank]];
    chips('wb-f', F, S.f, function (k) { S.f = k; board(); });
    $('wb-g').innerHTML = '<option value="all">Every kind of list</option>' + d.groups.map(function (g) { return '<option value="' + g[0] + '"' + (S.g === g[0] ? ' selected' : '') + '>' + esc(g[1]) + '</option>'; }).join('');
    var on = L.filter(function (x) { return (S.f === 'all' || x.vd === S.f) && (S.g === 'all' || x.g === S.g) && q.every(function (w) { return (x.n + ' ' + (x.n0 || '') + ' ' + x.l + ' ' + x.t).toLowerCase().indexOf(w) >= 0; }); });
    var far = function (a, b) { return Math.abs((b.v == null ? 50 : b.v) - 50) - Math.abs((a.v == null ? 50 : a.v) - 50) || (a.n < b.n ? -1 : 1); }, html = '', took = {};
    function block(g, t, list) { if (list.length) html += '<div class="wb-grp" style="color:rgb(' + R.rgb(g) + ')">' + R.svg(g) + '<span>' + esc(t) + '</span><span class="mut">' + list.length + '</span></div><div class="wb-cards">' + list.map(card).join('') + '</div>'; }
    if (S.f === 'all' && S.g === 'all' && !q.length) {
      var co = R.colors(d); co.forEach(function (x) { took[x.id] = 1; }); block('CO', 'Your color tags', co);
      var pre = on.filter(R.predicts).sort(function (a, b) { return (b.vd === 'before') - (a.vd === 'before') || far(a, b); }); pre.forEach(function (x) { took[x.id] = 1; });
      block('ALL', 'Your lists named “predict”', pre);
      var top = on.filter(function (x) { return x.vd === 'before' && !took[x.id]; }).sort(far); top.forEach(function (x) { took[x.id] = 1; });
      block('REC', 'Their record holds', top);
      var main = R.MAIN.map(function (t) { return on.filter(function (x) { return x.t === t && !took[x.id]; })[0]; }).filter(Boolean); main.forEach(function (x) { took[x.id] = 1; });
      block('CR', 'Your main warning lists', main);
    }
    d.groups.forEach(function (g) { block(g[0], g[1], on.filter(function (x) { return (x.g === g[0] || g[0] === 'CO' && R.color(x)) && !took[x.id]; }).sort(function (a, b) { return (a.vd === 'blank') - (b.vd === 'blank') || (a.k !== 'b') - (b.k !== 'b') || far(a, b); })); });
    $('wb-lists').innerHTML = html || '<p class="wb-note">No list by that name.</p>';
  }

  /* ---------- his color tags ---------- */
  /* TradingView's flags as last read (colors.json) and the ones he sets in JustHodl (jh-color-tags.js): the later one counts */
  var TV = null, PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';
  function hex(c) { return 'rgb(' + R.rgb('c:' + c) + ')'; }
  function strip7() {
    var L = R.colors(S.ix), el = $('wb-colors'); el.hidden = !L.length;
    el.innerHTML = L.map(function (x) { var c = R.color(x); return '<a href="' + esc(R.href(x)) + '" style="--qc:' + R.rgb('c:' + c) + '" title="' + esc(R.tip(x)) + '">' + R.svg('c:' + c) + '<b>' + esc(N && N.l('c:' + c) || cap(c)) + '</b><em>' + num(x.m || x.r, 0) + '</em><span>' + esc(cap(((x.ans || [])[2] || '').replace(/^The [a-z]+ list is /, ''))) + '</span></a>'; }).join('');
  }
  /* the names he gave (jh-names.js) stand in place of the usual ones; n0 keeps the usual one, which is what a list or a ticker is read by */
  var N = window.JHNames || null, GO = window.JHGoCards;
  function dress(x, k) { if (x.n0 == null) x.n0 = x.n || ''; x.n = N && (k === 'l' ? N.l(R.lid(x)) : N.t(x.s)) || x.n0; return x; }
  function dressAll() { if (S.ix) S.ix.lists.forEach(function (x) { dress(x, 'l'); }); if (S.d) { dress(S.d, 'l'); S.d.rows.forEach(function (r) { dress(r, 't'); }); } }
  if (N) N.on(function () { dressAll(); if (S.d && !$('wb-one').hidden) { $('o-name').textContent = S.d.n || S.d.l; behind(); parts(); ticks_(); rows(); } else if (S.ix) { strip7(); board(); } });
  function tags() { var T = window.JHColorTags; return T ? T.get().ctags || {} : {}; }
  function colorOf(k, t) {
    var g = (t || tags())['t:' + k], tv = TV && TV.by[k] || '';
    if (g && (!tv ? g.c : +g.at > TV.at)) return g.c || '';
    return tv;
  }
  function needColors() {
    if (S.colors) return S.colors;
    var own = window.JHColorTags ? Promise.resolve() : script('/jh-color-tags.js?v=20261221', 1).catch(function () {});
    return (S.colors = Promise.all([get('/data/watch-barometers/colors.json').catch(function () { return null; }), own]).then(function (a) {
      var by = {}, d = a[0]; if (d) Object.keys(d.colors).forEach(function (c) { d.colors[c].s.forEach(function (k) { by[k] = c; }); });
      TV = { by: by, at: d ? Date.parse(d.captured) || 0 : 0 };
      if (window.JHColorTags) JHColorTags.onChange(function () { if (S.d && !$('wb-one').hidden) { clearTimeout(S.ct); S.ct = setTimeout(rows, 150); } });
    }));
  }
  function retag(el) {
    var k = el.getAttribute('data-cd'), T = window.JHColorTags; if (!T) return;
    T.picker(el, colorOf(k), function (c) { T.set({ sym: k, label: (S.by[k] || {}).n || '' }, c); rows(); }, k + ': color tag');
  }
  /* ---------- live prices for the rows on the screen: US stocks and funds from the session, the rest from the newest stored bar ---------- */
  var Q = {}, WANT = [], RUN = 0, SEEN = {}, EYE = null, NOT = /^(FRED|ECONOMICS|ECB|OECD|IMF|WB|WORLDBANK|BIS|BLS|BEA|EIA|EUROSTAT|DBNOMICS|LIB|FILE|COT3?|QUANDL|USI|GLASSNODE|INTOTHEBLOCK|FINRA):/i, US = /^(NASDAQ|NYSE|AMEX|ARCA|NYSEARCA|CBOE|BATS):([A-Z][A-Z.]{0,5})$/;
  function priced(k) { return !NOT.test(k) && !formula(k) && k.indexOf(':') === k.lastIndexOf(':') && !/^[\d.]+[-+*\/]/.test(k); }
  function later(r) { return priced(r.s) && !r.u ? 0 : 1; }      // what trades comes first; economic series and spreads, whose moves are not a return, follow by how unusual they are
  function px(v) { var a = Math.abs(v); return !ok(v) ? '–' : num(v, a >= 10 ? 2 : a >= .1 ? 3 : 6); }
  function ask(L) {
    var now = Date.now(), us = [], rest = [];
    L.forEach(function (k) { var q = Q[k]; if (!priced(k) || q && (q.on || now - q.at < 55000 || q.no > 1)) return; Q[k] = { on: 1, at: now, v: q && q.v, c: q && q.c, no: q && q.no || 0 }; (US.test(k) && !Q[k].no ? us : rest).push(k); });
    for (var i = 0; i < us.length; i += 50) WANT.push([1, us.slice(i, i + 50)]); for (i = 0; i < rest.length; i += 20) WANT.push([0, rest.slice(i, i + 20)]);
    pump();
  }
  function pump() {
    while (RUN < 3 && WANT.length) (function (w) {
      RUN++;
      fetch(PROXY + (w[0] ? '/quotes?tickers=' + encodeURIComponent(w[1].map(function (k) { return US.exec(k)[2]; }).join(',')) : '/quote?ids=' + encodeURIComponent(w[1].join(',')))).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; }).then(function (d) {
        /* one odd ticker can cost a whole request its answer: ask again in halves, once */
        if (!d && !w[2] && w[1].length > 3) { var h = w[1].length >> 1; RUN--; WANT.push([w[0], w[1].slice(0, h), 1], [w[0], w[1].slice(h), 1]); pump(); return; }
        d = d || {}; var T = d.tickers || {}, G = d.quotes || {};
        w[1].forEach(function (k) {
          var a = w[0] ? T[US.exec(k)[2]] : G[k], o = Q[k]; o.on = 0; o.at = Date.now();
          if (w[0] && a && a.price) { o.v = a.price; o.c = a.changePct; o.no = 0; } else if (!w[0] && a && a.ok !== false && ok(a.last)) { o.v = a.last; o.c = a.chg_pct; o.d = a.last_date; o.no = 0; } else { o.no++; if (w[0]) o.at = 0; }
        });
        RUN--; paint(w[1]); if (w[0]) ask(w[1].filter(function (k) { return Q[k].no === 1 && SEEN[k]; })); pump();
      });
    })(WANT.shift());
  }
  function paint(L) { L.forEach(function (k) { [].forEach.call(document.querySelectorAll('#s-rows [data-k="' + (window.CSS && CSS.escape ? CSS.escape(k) : k) + '"]'), function (t) { var u = t.querySelector('em.q'); if (u) { u.innerHTML = cardLive(k, S.by[k]); return; } var c = t.querySelectorAll('td.lv'), h = lives(k, S.by[k]); if (c.length === 2) { c[0].outerHTML = h[0]; c[1].outerHTML = h[1]; } }); }); }
  function lives(k, r) {
    var q = Q[k] || {}, own = r && ok(r.v) ? big(r.v) : null;
    return ['<td class="lv' + (ok(q.v) ? '' : ' mut') + '">' + (ok(q.v) ? px(q.v) : q.on && own == null ? '…' : own || '–') + '</td>', '<td class="lv ' + cls(q.c) + '">' + (ok(q.c) ? sg(q.c, 2) + '%' : '–') + '</td>'];
  }
  function watch() {
    if (EYE) EYE.disconnect(); EYE = null; SEEN = {}; if (!S.live || !window.IntersectionObserver) return; var t = 0;
    EYE = new IntersectionObserver(function (es) { es.forEach(function (e) { var k = e.target.getAttribute('data-k'); if (e.isIntersecting) SEEN[k] = 1; else delete SEEN[k]; }); clearTimeout(t); t = setTimeout(function () { ask(Object.keys(SEEN)); }, 160); }, { rootMargin: '120px 0px' });
    [].forEach.call(document.querySelectorAll(S.cards ? '#o-cards .fn[data-k]' : '#o-rows tr[data-k]'), function (r) { EYE.observe(r); });
  }
  setInterval(function () { if (!document.hidden && S.live) ask(Object.keys(SEEN)); }, 60000);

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
  function yes(d) { return d.f === 'a' || d.t === 'INFL' ? ORANGE : BLUE; }
  function code(x) { var t = formula(x) ? x.replace(/[A-Z_0-9]+:/gi, '') : x.split(':').pop(); return t.length > 24 ? t.slice(0, 23) + '…' : t; }
  function formula(x) { return /[()*\/+]|[A-Za-z0-9]-[A-Za-z(]/.test(x.replace(/^[^:]*:/, '')); }
  /* a fund's own name without its maker, so that what it holds is read first */
  function brief(n) { var t = n.replace(/^(State Street|iShares|Invesco|Vanguard|ProShares|Direxion Daily|First Trust|WisdomTree|VanEck|Global X|Schwab|Franklin|Xtrackers|JPMorgan|Goldman Sachs|PIMCO|Fidelity|SPDR)\s+(SPDR\s+|ActiveBeta\s+)?/i, '').replace(/,? (Inc\.?|Corporation|Corp\.?|Company|Co\.|plc|Ltd\.?|N\.V\.|S\.A\.)(?= |$)/gi, '').replace(/ (Class [A-C]|Common Stock|Shares|UCITS|ETF|Fund|Index Fund|Trust)\b/g, '').trim(); return t.length > 3 ? t : n; }
  function nm_(r) { return nm(r); }
  function nm(r) { if (S.d && formula(r.s) && S.d.rows.length < 3) return S.d.n; var n = r.n && r.n !== r.s ? r.n : ''; return n.length > 54 ? n.slice(0, 53) + '…' : n || (r.s.length > 34 ? r.s.slice(0, 33) + '…' : r.s); }
  /* the rows of each family: how many point to the answer when the list reads high, how many against */
  function families() {
    var d = S.d, by = {}, N = S.ix.families || {};
    (d.fam || []).forEach(function (f) { by[f.c] = { c: f.c, name: N[f.c] || f.c, g: f.g, w13: f.w13, w52: f.w52, h: f.h, rows: [], yes: 0, no: 0, live: 0 }; });
    d.rows.forEach(function (r) { var f = by[r.f]; if (!f) return; f.rows.push(r); if (!ok(r.p) || !r.p) return; f.live++; if (Math.abs(r.z) > .25) f[r.p > 0 ? 'yes' : 'no']++; });
    return Object.keys(by).map(function (k) { by[k].rows.sort(function (a, b) { return Math.abs(b.p || 0) - Math.abs(a.p || 0); }); return by[k]; }).filter(function (f) { return f.rows.length; }).sort(function (a, b) { return b.live - a.live; });
  }
  /* 'Turkey Inflation Rate' says Turkey on a map */
  function place(r) { if (!r) return ''; var m = S.d.v === 'map' && (r.n0 || r.n).match(/^(.*?) (Central Bank|Money|Loan|Bank Loan|Interest|Interbank|Deposit|Inflation|Core|Food|Producer|GDP|Full Year|Monthly GDP|Unemploy|Consumer|Business|Retail|Industrial|Manufacturing|New Orders|Factory|Services|Composite|Balance|Current|Foreign|Gold|Government|Import|Export|Terms|Bankrupt|Changes|Real Effective|ZEW|Economic|Crude|External|Capacity|Leading|Private|Cash|Lending|10 Year|2 Year|Construction|Mining)/); var t = m ? m[1] : brief(nm(r)); return t.length > 34 ? t.slice(0, 33) + '…' : t; }
  function join(a) { return a.length < 2 ? a.join('') : a.slice(0, -1).join(', ') + ' and ' + a[a.length - 1]; }
  function low(t) { return /^(US|S&P)/.test(t) ? t : t.charAt(0).toLowerCase() + t.slice(1); }
  /* the record of this very list, in one plain sentence */
  function proof() {
    var d = S.d, c = d.call || {}, x = { k: d.k, s: d.s, c: [c.d, c.up, c.dn, c.mid, c.o, c.f] }, w = R.call(x);
    if (d.hind) return ['', 'Picked with hindsight', 'You wrote this list down after its stocks had risen, so its past can\'t be tested fairly.'];
    if (d.verdict === 'before') return ['before', 'Held up in both test periods', w && w.proven ? 'In both periods, readings like today\'s came before ' + claim(c.o, c.f) + '.' : 'It came before ' + claim(c.o, 1) + ' or ' + claim(c.o, -1).replace(/ over the next.*| within.*/, '') + ' in both periods, though a reading like today\'s did no better than usual.'];
    if (d.verdict === 'with') return ['with', 'Describes today', 'It moves together with ' + the(d.s) + '. In two separate test periods it did not tell in advance where that goes next.'];
    if (d.verdict === 'short') return ['', 'Too short to test', 'Its tickers don\'t go back far enough for two separate test periods.'];
    return ['', 'No proven forecast', 'In two separate test periods, readings like these did not come before the same thing twice.'];
  }
  function ctx(el) {
    var d = S.d, a = d.ans || [0, 0, ''], hi = yes(d), C = { d: d, m: S.m, view: d.v, fams: S.fams, by: S.by, col: a[0] > 0 ? hi : a[0] < 0 ? (hi === BLUE ? ORANGE : BLUE) : '#a6acb8', hiCol: hi, small: innerWidth < 820, asof: d.asof, esc: esc, tip: tip, day: day, iso: iso, big: big, num: num, sg: sg, cls: cls, ticks: ticks, cap: cap, name: name, points: points, chg: chg, code: code, nm: nm, place: place, the: the, ch: chTxt };
    return C;
  }
  function hero() {
    var d = S.d, a = d.ans || [0, 0, 'No answer today'], n = d.now, F = S.fams, C = S.C = ctx(), g = n.g, rowsY = 0, rowsN = 0, all = 0;
    F.forEach(function (f) { rowsY += f.yes; rowsN += f.no; all += f.live; });
    $('o-tag').innerHTML = R.tile({ g: d.g, t: d.t, n: d.n }, true); $('o-name').textContent = d.n || d.l;
    $('o-ask').textContent = d.ask; $('o-ans').textContent = a[2]; $('o-ans').style.color = a[0] ? C.col : '#e8ebf1';
    var side = a[0] >= 0 ? rowsY : rowsN, oth = a[0] >= 0 ? rowsN : rowsY, hiC = C.hiCol, loC = hiC === BLUE ? ORANGE : BLUE, mid = all - rowsY - rowsN;
    var bar = function (v, c) { return v ? '<i style="width:' + (v / Math.max(1, all) * 100).toFixed(1) + '%;background:' + c + '"></i>' : ''; };
    var big3 = F.filter(function (f) { return f.live >= Math.max(1, all * .02); }), say = function (s) { return big3.filter(function (f) { return (f.yes - f.no) * s > 0 && Math.abs(f.yes - f.no) / f.live >= .25; }).sort(function (x, y) { return Math.abs(y.yes - y.no) * Math.sqrt(y.live) / y.live - Math.abs(x.yes - x.no) * Math.sqrt(x.live) / x.live; }).slice(0, 3).map(function (f) { return low(f.name); }); };
    var w = a[0] || (g >= 50 ? 1 : -1), forIt = say(w), against = say(-w), t = '';
    if (all > 3) {
      t = '<b>' + side + ' of ' + all + '</b> voting tickers point this way, ' + oth + ' the other way' + (mid ? ' and ' + mid + ' are near their usual' : '') + '. ';
      if (!a[0]) t = 'Its ' + all + ' voting tickers are split: <b>' + rowsY + '</b> say "' + esc(low(d.hi || 'rising')) + '", <b>' + rowsN + '</b> say "' + esc(low(d.lo || 'falling')) + '". ';
      if (F.length > 2 && forIt.length) t += (a[0] ? 'Behind it: ' : 'On the first side: ') + '<b>' + esc(join(forIt)) + '</b>. ' + (against.length ? (a[0] ? 'Against it: ' : 'On the other: ') + esc(join(against)) + '.' : '');
    }
    if (d.top && d.top.length) { var pick = function (L) { return join(L.slice(0, 3).map(function (k) { return '<span class="lk" data-tick="' + esc(k) + '" data-tn="' + esc((S.by[k] || {}).n || '') + '">' + esc(place(S.by[k])) + '</span>'; })); }; t = (d.v === 'map' ? 'On a year, rising most for them: ' : 'Over the last 13 weeks. Leading: ') + pick(d.top) + '. ' + (d.v === 'map' ? 'Falling most: ' : 'Last: ') + pick(d.low) + '.'; }
    $('o-say').innerHTML = t; var won = a.length > 3; $('o-split').innerHTML = won ? '<div class="wb-split"><i style="width:' + (a[3] / a[4] * 100).toFixed(1) + '%;background:' + BLUE + '"></i><i style="width:' + (100 - a[3] / a[4] * 100).toFixed(1) + '%;background:' + (d.v === 'map' ? ORANGE : ORANGE) + '"></i></div>' : all > 1 ? '<div class="wb-split">' + bar(rowsY, hiC) + bar(mid, '#4a4e58') + bar(rowsN, loC) + '</div>' : '';
    var mv = function (l, v) { return '<div><span>' + l + '</span><b>' + (ok(v) ? v : '–') + '</b></div>'; };
    $('o-nums').innerHTML = '<div class="on"><span>Reading today</span><b style="color:' + (a[0] ? C.col : '#fff') + '">' + (ok(g) ? g : '–') + '</b></div>' + mv('A month ago', n.w4) + mv('3 months ago', n.w13) + mv('A year ago', n.w52);
    $('o-read').textContent = ok(g) ? 'Out of 100: ' + (g >= 50 ? 'higher than ' + g + '% of its own past.' : 'lower than ' + (100 - g) + '% of its own past.') : '';
    var p = proof(); $('o-proof').innerHTML = '<span class="wb-vd ' + p[0] + '">' + p[1] + '</span> ' + esc(p[2]);
    $('o-idea').hidden = !(d.idea || []).length; $('o-idea').innerHTML = (d.idea || []).map(function (x) { return '<div class="' + (x.ok ? 'yes' : 'no') + '"><span>' + (x.ok ? '✓ Your idea, tested: it held' : 'Your idea, tested: not borne out') + (x.now ? ' · ' + (x.now.lit ? 'warning now' : 'quiet now') : '') + '</span><b>' + esc(x.q) + '</b><p>' + esc(x.a) + '</p></div>'; }).join('');
    var LD = d.v === 'map' ? lands() : []; $('s-map').hidden = !LD.length; if (LD.length) { C.land = Object.keys(LD[0][1]).map(function (k) { return LD[0][1][k]; }); map(LD, $('v-map')); } window.JHWatchViews.draw($('o-view'), C);
  }
  function chip(r, k) { var c = ok(r.q) && !k ? r.q : r.y; return '<div class="tk" data-tick="' + esc(r.s) + '" data-tn="' + esc(r.n || '') + '" title="' + esc(r.s + (r.n ? '\n' + r.n : '') + (r.by ? '\n' + by(r) : '')) + '"><b>' + esc(code(r.s) + siMark(r)) + '</b><span>' + esc(nm(r)) + '</span>' + strip(r) + '<em class="' + cls(c) + '">' + (ok(c) ? chTxt(c, r) : '–') + '</em></div>'; }
  /* a year and a half to now, a square a quarter */
  function strip(r) { var h = (r.h || '').slice(-20); return '<i class="st">' + h.split('').map(function (c) { return '<u style="background:' + shade(lvl(c)) + '"></u>'; }).join('') + '</i>'; }
  function behind() {
    var d = S.d, own = d.k !== 'b' && d.rows.some(function (r) { return ok(r.m); }), hi = S.C.hiCol, lo = hi === BLUE ? ORANGE : BLUE, a = (d.ans || [0])[0] || (d.now.g >= 50 ? 1 : -1), P = d.rows.filter(function (r) { return ok(r.p) && r.p && Math.abs(r.z) > .25; }).sort(function (x, y) { return y.p - x.p; }), up, dn;
    if (own) P = d.rows.filter(function (r) { return ok(r.m); }).sort(function (x, y) { return y.m - x.m; });      // a table of countries: the ones that rose and fell most on a year, each against its own usual changes
    up = P.filter(function (r) { return (own ? r.m : r.p) > 0; }).slice(0, 8); dn = P.filter(function (r) { return (own ? r.m : r.p) < 0; }).reverse().slice(0, 8);
    var one = function (l, c, t) { return '<div><h3><i style="background:' + c + '"></i>' + t + '</h3><div data-ticks>' + (l.map(own ? function (r) { return chip(r, 1); } : function (r) { return chip(r); }).join('') || '<p class="wb-note">None today.</p>') + '</div></div>'; }, H = d.k === 'b' ? [d.hi, d.lo] : ['Rising most, for them', 'Falling most, for them'], x = [one(up, hi, esc(H[0])), one(dn, lo, esc(H[1]))];
    $('s-behind').hidden = d.rows.length < 3; $('o-behind').innerHTML = (a > 0 ? x : x.reverse()).join('');
  }
  var PART = { alarm: 'Where the trouble shows', ahead: 'What your predictors say, group by group', tide: 'What moves the tide', signs: 'The signs, group by group', cycle: 'Every part of it', map: 'What is in it', race: 'What is in it', picks: 'What is in it', line: 'What is in it', curve: 'What is in it', currency: 'What is in it' };
  function parts() {
    var F = S.fams.filter(function (f) { return f.live; }), hi = S.C.hiCol, lo = hi === BLUE ? ORANGE : BLUE; $('s-parts').hidden = F.length < 2; if (F.length < 2) return;
    var big = F.filter(function (f) { return f.live >= 2; }); if (big.length >= 4) F = big;
    F = F.slice().sort(function (a, b) { return (b.yes - b.no) / (b.live + 1.5) - (a.yes - a.no) / (a.live + 1.5); });
    $('o-parts-h').innerHTML = PART[S.d.v] + ' <span>most ' + (hi === ORANGE ? 'worrying' : 'supportive') + ' first, each square a quarter since 1996</span>';
    $('o-parts').innerHTML = F.map(function (f) {
      var m = f.live - f.yes - f.no, w = function (v, c) { return v ? '<i style="width:' + (v / f.live * 100).toFixed(1) + '%;background:' + c + '"></i>' : ''; }, h = f.h.split('').map(function (c) { if (c === '.') return '<u></u>'; var v = (c.charCodeAt(0) - 97) * 5 - 50, k = v * (hi === ORANGE ? -1 : 1) / 50 * 3; return '<u style="background:' + shade(k) + '"></u>'; }).join('');
      return '<div class="fam" data-f="' + f.c + '"><div class="t"><b>' + esc(f.name) + '</b><span>' + (f.yes >= f.no ? f.yes : f.no) + ' of ' + f.live + ' ' + (f.yes === f.no ? 'each side' : f.yes > f.no ? (hi === ORANGE ? 'warn' : 'support it') : (hi === ORANGE ? 'calm' : 'against')) + '</span></div><div class="wb-split">' + w(f.yes, hi) + w(m, '#4a4e58') + w(f.no, lo) + '</div><div class="fh" role="img" aria-label="Since 1996">' + h + '</div><div class="ft2" data-ticks>' + f.rows.filter(function (r) { return ok(r.p) && r.p; }).slice(0, 4).map(function (r) { var c = ok(r.q) ? r.q : r.y; return '<span data-tick="' + esc(r.s) + '" data-tn="' + esc(r.n || '') + '" title="' + esc(r.n || r.s) + '"><i style="background:' + (r.p > 0 ? hi : lo) + '"></i>' + esc(code(r.s)) + ' <em>' + (ok(c) ? chTxt(c, r) : '') + '</em></span>'; }).join('') + (f.rows.length > 4 ? '<button type="button" data-more="' + f.c + '">All ' + f.rows.length + '</button>' : '') + '</div></div>';
    }).join('');
    $('o-parts').onclick = function (e) { var b = near(e, '[data-more]'); if (b) family(b.getAttribute('data-more')); };
  }
  function family(c) { S.fam = c; ticks_(); $('s-tick').scrollIntoView({ block: 'start' }); }

  /* ---------- every ticker ---------- */
  var RAMP = [[231, 102, 36], [122, 66, 38], [38, 41, 50], [34, 78, 128], [51, 140, 237]];
  function shade(v) { if (!ok(v)) return '#15171d'; var t = (Math.max(-3, Math.min(3, v)) + 3) / 6 * 4, i = Math.min(3, Math.floor(t)), f = t - i, a = RAMP[i], b = RAMP[i + 1]; return 'rgb(' + [0, 1, 2].map(function (k) { return Math.round(a[k] + (b[k] - a[k]) * f); }).join(',') + ')'; }
  function lvl(ch) { return ch === '.' || !ch ? null : (ch.charCodeAt(0) - 103) / 2; }
  function sid(r) { return r.spx ? 'S&P 500' : r.s.length > 34 ? r.s.slice(0, 33) + '…' : r.s; }
  function sway(r, v) { return !ok(v) ? null : S.val === 'w' ? (r.spx ? null : r.w ? v * r.w : null) : v; }
  function unusual(v) { return !ok(v) ? 'no figure' : Math.abs(v) < .5 ? 'close to its usual change' : (Math.abs(v) >= 2 ? 'far ' : '') + (v > 0 ? 'above' : 'below') + ' its usual change'; }
  var CODE = { IRYY: 'Inflation', CIR: 'Core inflation', INTR: 'Interest rate', GDPYY: 'Growth on a year', GDPQQ: 'Growth on a quarter', UR: 'Unemployment rate', BCOI: 'Business confidence', CCI: 'Consumer confidence', M2: 'Money, M2', M3: 'Money, M3', M1: 'Money, M1', M0: 'Money, M0', CBBS: 'Central bank balance sheet', BOT: 'Trade balance', FER: 'Reserves', GDG: 'Government debt', IPYY: 'Industrial output', RSYY: 'Retail sales', IPRI: 'Import prices', LG: 'Loan growth' };
  /* a list of one or a few measures across many countries is read best on a map */
  function lands() {
    var by = {}; S.d.rows.forEach(function (r) { var m = /^ECONOMICS:([A-Z]{2})([A-Z0-9]+)$/.exec(r.s); if (m && m[1] !== 'EU' && m[1] !== 'WW') { (by[m[2]] = by[m[2]] || {})[m[1]] = r; } });
    return Object.keys(by).filter(function (k) { return Object.keys(by[k]).length >= 8; }).sort(function (a, b) { return Object.keys(by[b]).length - Object.keys(by[a]).length; }).slice(0, 8).map(function (k) { return [k, by[k]]; });
  }
  function script(u, any) { return new Promise(function (y, n) { if (window.JHWorldMap && !any) return y(); var t = document.createElement('script'); t.src = u; t.onload = y; t.onerror = n; document.head.appendChild(t); }); }
  function map(L, el) {
    el = el || $('t-map'); var id = S.d.id; if (el.getAttribute('data-id') === id) return; el.setAttribute('data-id', id); el.innerHTML = '';
    script('/jh-world-map.js?v=20261226-2').then(function () {
      if (S.d.id !== id) return;
      var M = window.JHWorldMap, all = {}, h = document.createElement('div'); el.appendChild(h);
      var lay = [].concat.apply([], L.map(function (x) {
        var by = {}, v = []; Object.keys(x[1]).forEach(function (c) { var i = M.iso3Of(c); if (i) { by[i] = x[1][c]; all[i] = all[i] || []; all[i].push([x[0], x[1][c]]); if (ok(x[1][c].y)) v.push(Math.abs(x[1][c].y)); } });
        v.sort(function (a, b) { return a - b; }); var nm = CODE[x[0]] || (function (r) { var p = r ? place(r) : '', n = r ? r.n0 || r.n : ''; return n.indexOf(p) === 0 ? n.slice(p.length).trim() : n; })(x[1][Object.keys(x[1])[0]]) || x[0], sp = v[Math.floor(v.length * .8)] || 1;
        return [{ key: x[0] + '_z', label: nm, title: nm + ': its change on a year, against the usual size of its own changes over ten years', span: 3, legend: function (t) { return !t ? 'hardly changed' : (Math.abs(t) >= 3 ? 'far ' : '') + (t > 0 ? 'up' : 'down') + (Math.abs(t) >= 3 ? ', three times its usual move' : Math.abs(t) >= 2 ? ', twice its usual move' : ''); }, value: function (i) { var r = by[i], z = r ? (ok(r.m) ? r.m : null) : null; return ok(z) ? { v: z, text: ok(r.y) ? chTxt(r.y, r).replace(/ pt$/, '') : '', note: Math.abs(z) < .25 ? 'hardly changed' : (z > 0 ? 'up, ' : 'down, ') + num(Math.abs(z), 1) + ' times its usual move' } : null; } }];
      }));
      M.mount(h, { key: 'barometer-' + id, title: 'Where it rises and where it falls', noneWord: 'not on this list, or no figure', source: 'from this list, read ' + day(iso(S.ix.day)), layers: lay, countries: function () { return Object.keys(all); },
        columns: function () { return lay.map(function (l) { var k = l.key.slice(0, -2); return { k: k, label: l.label, get: function (i) { var r = (all[i] || []).filter(function (q) { return q[0] === k; })[0]; return r ? r[1].y : null; } }; }); },
        status: function () { return '<b>' + Object.keys(all).length + '</b> countries with a figure'; }, tip: function (i) { return (all[i] || []).map(function (q) { return [CODE[q[0]] || q[0], q[1].y != null ? chTxt(q[1].y, q[1]) + ' on a year' : '–']; }); } });
    }).catch(function () { el.innerHTML = '<p class="wb-note">The map could not be loaded just now.</p>'; });
  }
  function ticks_() {
    var d = S.d, k = S.ts, spxr = { s: 'SPX', n: 'S&P 500', spx: 1, u: 0, q: chg('spx', 13), y: chg('spx', 52), h: (S.m.strip || [''])[0], w: 0 }, L = lands(), views = [['rib', 'Heat since 1996'], ['tiles', 'Tiles, today']]; if (L.length && d.v !== 'map') views.unshift(['map', 'World map']);
    if (!S.view || !views.some(function (v) { return v[0] === S.view; })) S.view = 'tiles';
    var rk = { push: function (r) { return ok(r.p) ? r.p : -9; }, y: function (r) { return ok(r.z) ? r.z : -99; }, list: null }[k];
    var rows = d.rows.filter(function (r) { return !S.fam || r.f === S.fam; }); if (rk) rows.sort(function (a, b) { return rk(b) - rk(a); }); S.rows = [spxr].concat(rows);
    chips('t-view', views, S.view, function (x) { S.view = x; ticks_(); }); $('t-val').hidden = $('t-sort').hidden = S.view === 'map';
    chips('t-val', [['y', 'How it moves'], ['w', 'How it votes']], S.val, function (x) { S.val = x; ticks_(); });
    chips('t-sort', [['push', 'By its push on the reading'], ['y', 'Rising most first'], ['list', 'In your order']], k, function (x) { S.ts = x; ticks_(); });
    $('t-map').hidden = S.view !== 'map'; $('t-tiles').hidden = S.view !== 'tiles'; $('t-rib').hidden = S.view !== 'rib';
    var st = {}; d.rows.forEach(function (r) { if (r.how) st[r.how] = (st[r.how] || 0) + 1; }); var ns = (st.fund || 0) + (st.near || 0) + (st.calc || 0) + (st.built || 0) + (st.same || 0) + (st.px || 0);
    var fam = S.fam && (S.fams.filter(function (f) { return f.c === S.fam; })[0] || {}).name; $('t-fam').innerHTML = fam ? '<button type="button" class="wb-chip on" id="t-famx">' + esc(fam) + ' ✕</button>' : ''; if (fam) $('t-famx').onclick = function () { S.fam = null; ticks_(); };
    $('o-tick-sub').textContent = d.live + ' of ' + d.rows_n + ' live' + (ns ? ', ' + ns + ' of them read from a match or a close relative' : '') + '. \u2248 marks a stand-in: the ticker has no free data of its own, so the row shows a close relative, named when you point at it. Click any of them for its full chart';
    if (S.view === 'map') map(L); else if (S.view === 'tiles') tiles(); else rib();
    $('t-keys').innerHTML = S.view === 'map' ? '' : '<span class="wb-key">' + (S.val === 'w' ? 'Pulls the reading down' : 'Falling more than usual') + '<span class="wb-ramp" style="background:linear-gradient(90deg,' + [-3, -1.5, 0, 1.5, 3].map(shade).join(',') + ')"></span>' + (S.val === 'w' ? 'Pushes it up' : 'Rising more than usual') + '</span><span class="wb-key"><i style="background:#15171d"></i>no figure' + (S.val === 'w' ? ', or no vote' : '') + '</span><span class="mut" style="font-size:12px">' + (S.view === 'rib' ? 'Each square is a quarter: the change on a year against the ticker\'s own ten years before.' : 'Colour: the latest quarter\'s change on a year against the ticker\'s own last ten years.') + '</span>';
  }
  function lastOf(r) { for (var i = (r.h || '').length - 1; i >= 0 && i > (r.h || '').length - 9; i--) if (r.h[i] !== '.') return lvl(r.h[i]); return null; }
  function tiles() {
    $('t-tiles').innerHTML = S.rows.map(function (r, i) { var v = sway(r, S.val === 'w' || r.spx ? lastOf(r) : ok(r.z) && S.d.read === 'y' ? r.z : lastOf(r)); return '<button type="button" class="wb-tile' + (r.spx ? ' spx' : '') + '" data-i="' + i + '" style="background:' + shade(v) + '" title="' + esc((r.spx ? 'S&P 500' : r.s) + (r.n && !r.spx ? '\n' + r.n : '') + (r.by ? '\n' + by(r) : '')) + '"><b>' + esc((r.spx ? 'S&P 500' : r.s.length > 30 ? r.n || r.s : r.s.split(':').pop()) + siMark(r)) + '</b><span>' + (r.y != null ? chTxt(r.y, r) : r.q != null ? chTxt(r.q, r) : '–') + '</span><small>' + esc(r.spx ? 'on a year' : label(r)) + '</small></button>'; }).join('');
    $('t-tiles').onclick = function (e) { var t = near(e, '[data-i]'); if (t) pop(S.rows[+t.getAttribute('data-i')], S.rows); };
  }
  /* the heat ribbon: a row a ticker, a square a quarter. Only what is in view is drawn, so 900 tickers scroll like 9. */
  function rib() {
    var box = $('t-rib'), cv = box.querySelector('canvas'), M = S.m.strip || S.d.strip, q0 = S.m.strip ? S.m.strip[1] : S.d.strip[0], n = S.m.strip ? S.m.strip[2] : S.d.strip[1], rows = S.rows, W = box.clientWidth || 900, small = W < 640, RH = small ? 17 : 16, LW = small ? 104 : 236, RW = small ? 0 : 62, TOP = 66, H = Math.min(620, TOP + rows.length * RH + 6), cw = (W - LW - RW - 8) / n, dpr = Math.min(2, window.devicePixelRatio || 1), x = cv.getContext('2d'), hov = -1, hq = -1;
    box.style.height = H + 2 + 'px'; $('t-space').style.height = Math.max(0, TOP + rows.length * RH + 6 - H) + 'px'; cv.style.width = W - 2 + 'px'; cv.style.height = H + 'px'; cv.width = (W - 2) * dpr; cv.height = H * dpr;
    var qd = function (i) { var a = dt(q0), m = a.getUTCMonth() + i * 3, y = a.getUTCFullYear() + Math.floor(m / 12); return [y, Math.floor((m % 12) / 3) + 1]; }, share = [];
    for (var i = 0; i < n; i++) { var up = 0, all = 0; rows.forEach(function (r) { if (r.spx) return; var v = sway(r, lvl((r.h || '')[i])); if (ok(v)) { all++; if (v > .25) up++; else if (v >= -.25) up += .5; } }); share.push(all >= 3 ? up / all : null); }
    function draw() {
      x.setTransform(dpr, 0, 0, dpr, 0, 0); x.fillStyle = '#0b0c0f'; x.fillRect(0, 0, W, H); var y0 = box.scrollTop, a = Math.max(0, Math.floor(y0 / RH) - 1), b = Math.min(rows.length, a + Math.ceil(H / RH) + 2);
      x.textBaseline = 'middle';
      for (var i = a; i < b; i++) {
        var r = rows[i], y = TOP + i * RH - y0, h = r.h || ''; if (y > H) break;
        for (var k = 0; k < n; k++) { var v = sway(r, lvl(h[k])); if (v == null && h[k] === '.') continue; x.fillStyle = shade(v); x.fillRect(LW + k * cw, y, Math.max(1, cw - (cw > 5 ? .8 : 0)), RH - 2); }
        x.font = (r.spx ? '700 ' : '') + '11px Inter,system-ui,sans-serif'; x.fillStyle = r.spx ? '#6fb2ff' : i === hov ? '#fff' : '#c3c8d2'; x.save(); x.beginPath(); x.rect(0, y - 2, LW - 8, RH); x.clip(); x.fillText(r.spx ? 'S&P 500' : (small ? r.s.split(':').pop() : r.n ? r.s.split(':').pop() + '  ' + r.n : r.s) + siMark(r), 8, y + RH / 2 - 1); x.restore();
        if (RW) { var c = r.y != null ? r.y : r.q; x.fillStyle = !ok(c) || !c ? '#8a91a0' : c > 0 ? '#6fb2ff' : '#ff9458'; x.textAlign = 'right'; x.fillText(ok(c) ? chTxt(c, r) : '', W - 9, y + RH / 2 - 1); x.textAlign = 'left'; }
      }
      x.fillStyle = '#0b0c0f'; x.fillRect(0, 0, W, TOP - 3); x.fillStyle = '#8a91a0'; x.font = '11px Inter,system-ui,sans-serif'; x.fillText(S.val === 'w' ? 'Share pushing up' : 'Share rising', 8, 24); x.fillStyle = '#e8ebf1'; var l = share.filter(ok).pop(); x.fillText(ok(l) ? num(l * 100, 0) + '% now' : '', 8, 39);
      x.strokeStyle = '#3a404d'; x.beginPath(); x.moveTo(LW, 28); x.lineTo(LW + n * cw, 28); x.stroke();
      for (k = 0; k < n; k++) if (ok(share[k])) { var g = (share[k] - .5) * 40; x.fillStyle = g >= 0 ? BLUE : ORANGE; x.fillRect(LW + k * cw, g >= 0 ? 28 - g : 28, Math.max(1, cw - .8), Math.max(1, Math.abs(g))); }
      x.fillStyle = '#8a91a0'; var step = cw * 4 < 9 ? 10 : cw * 4 < 34 ? 5 : 2; for (k = 0; k < n; k++) { var e = qd(k); if (e[1] === 1 && e[0] % step === 0) { x.textAlign = 'center'; x.fillText(String(e[0]), LW + (k + .5) * cw, TOP - 10); x.textAlign = 'left'; } }
      if (hq >= 0) { x.strokeStyle = 'rgba(255,255,255,.35)'; x.strokeRect(LW + hq * cw - .5, 6, cw, H - 8); }
      if (S.m.rec) S.m.rec.forEach(function (z) { var u = (z[0] - q0) / 91.31, w = (z[1] - q0) / 91.31; if (w > 0) { x.fillStyle = '#fcd34d'; x.fillRect(LW + Math.max(0, u) * cw, TOP - 4, Math.max(2, (w - Math.max(0, u)) * cw), 2); } });
    }
    var at = function (e) { var c = cv.getBoundingClientRect(), i = Math.floor((e.clientY - c.top - TOP + box.scrollTop) / RH), k = Math.floor((e.clientX - c.left - LW) / cw); return [e.clientY - c.top < TOP - 3 || i < 0 || i >= rows.length ? -1 : i, k < 0 || k >= n ? -1 : k]; };
    box.onscroll = draw;
    cv.onpointermove = function (e) {
      var p = at(e); hov = p[0]; hq = p[1]; draw(); cv.style.cursor = hov >= 0 ? 'pointer' : 'default'; var q = hq >= 0 ? qd(hq) : null;
      if (hov < 0) return tip(q && ok(share[hq]) ? '<b>Quarter ' + q[1] + ', ' + q[0] + '</b><br>' + num(share[hq] * 100, 0) + '% of the tickers ' + (S.val === 'w' ? 'pushed the reading up' : 'rose more than usual') : null, e);
      var r = rows[hov]; tip('<b>' + esc(r.spx ? 'S&P 500' : sid(r)) + '</b>' + (r.n && !r.spx ? '<br>' + esc(r.n) : '') + (r.by ? '<br><i>' + esc(by(r)) + '</i>' : '') + (q ? '<br>Quarter ' + q[1] + ', ' + q[0] + ': ' + unusual(lvl((r.h || '')[hq])) : '') + '<br>Now ' + (r.y != null ? chTxt(r.y, r) + ' on a year' : r.q != null ? chTxt(r.q, r) + ' in 13 weeks' : '–') + (r.spx ? '' : r.w ? '<br>Votes ' + (r.w > 0 ? 'with' : 'against') + ' its own move' : (window.JHWatchCrash && JHWatchCrash.quiet(r) ? '<br>' + esc(cap(JHWatchCrash.quiet(r))) : '')), e);
    };
    cv.onpointerleave = function () { hov = hq = -1; draw(); tip(null); };
    cv.onclick = function (e) { var p = at(e); if (p[0] >= 0) pop(rows[p[0]], rows); };
    box.onkeydown = function (e) { if (e.key !== 'Enter') return; pop(rows[Math.floor(box.scrollTop / RH)], rows); };
    draw();
  }
  /* any ticker, anywhere on the page: the full chart over it, the arrows go on through the rows as they stand */
  function pop(r, rows) { window.JHTicker.open(r.spx ? 'SPCFD:SPX' : r.s, { name: r.spx ? 'S&P 500' : r.n, list: rows.map(function (x) { return x.spx ? { s: 'SPCFD:SPX', n: 'S&P 500' } : { s: x.s, n: x.n || '' }; }) }); }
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
  /* where a row without a history of its own is read */
  function by(r) { return r.by ? cap(r.by) : ''; }
  /* a row read from something else (a close relative, a fund that holds the index, the index without dividends) says so on the row itself, not only on hover (Dec 28) */
  function si(r) { return r && !r.spx && /^(near|fund|px)$/.test(r.how || '') ? (r.how === 'fund' ? 'Stand-in fund' : r.how === 'px' ? 'Stand-in, no dividends' : 'Stand-in') + (r.from ? ': ' + code(r.from) : '') : ''; }
  function siMark(r) { return si(r) ? ' \u2248' : ''; }
  function bars(el, list, val, txt, o) {
    var mx = Math.max.apply(null, list.map(function (r) { return Math.abs(val(r)); }).concat([1e-9]));
    el.innerHTML = list.map(function (r) {
      var v = val(r), w = Math.abs(v) / mx * 50;
      return '<div class="r' + (r.spx ? ' spx' : '') + '" data-tick="' + (r.spx ? 'SPCFD:SPX' : esc(r.s)) + '" data-tn="' + esc(r.n || '') + '" title="' + esc(r.s + (r.n ? '\n' + r.n : '')) + '"><span class="n">' + esc(label(r)) + '</span><span class="b"><i style="' + (v >= 0 ? 'left:50%' : 'right:50%') + ';width:' + w.toFixed(1) + '%;background:' + (v >= 0 ? BLUE : ORANGE) + '"></i></span><b class="' + cls(v) + '">' + txt(v, r) + '</b></div>';
    }).join('') || '<p class="wb-note">' + (o || 'None.') + '</p>';
  }
  function chTxt(v, r) { return r.u ? (Math.abs(v) >= 100 ? (v > 0 ? '+' : '') + big(v) : sg(v, 2) + ' pt') : sg(v, 1) + '%'; }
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
  var COL = [['q', '13 weeks'], ['y', 'A year'], ['v', 'Now'], ['b', 'A year ago'], ['z', 'How unusual'], ['p', 'Push'], ['d', 'As of']], COLC = [['px', 'Price'], ['td', 'Today'], ['q', '13 weeks'], ['y', 'A year'], ['z', 'How unusual'], ['d', 'As of']];
  function rows() {
    var d = S.d, me = S.co, T = tags(), open = d.rows.some(function (r) { return ok(r.v); }), C = me ? COLC : COL.filter(function (c) { return open || c[0] !== 'v' && c[0] !== 'b'; }), k = S.sort || (S.cards && !me ? 'co' : '') || (d.rows.filter(function (r) { return ok(r.q); }).length * 2 >= d.rows.length ? 'q' : 'y'), w = S.rq.toLowerCase().split(/\s+/).filter(Boolean);
    S.live = !!me || S.cards;
    /* a color's list as it stands now: the tickers TradingView has under it, without the ones he gave another color here, with the ones he added here */
    var all = d.rows, extra = [];
    if (me && TV) {
      all = all.filter(function (r) { return colorOf(r.s, T) === me || !TV.by[r.s] && !T['t:' + r.s]; });
      Object.keys(T).forEach(function (q) { var g = T[q], n = q.slice(2); if (q.slice(0, 2) === 't:' && g && g.c === me && TV.by[n] !== me && colorOf(n, T) === me && !S.by[n]) extra.push(dress({ s: n, n: g.l || 'You tagged it in JustHodl', own: 1 }, 't')); });
    }
    var cnt = {}, tone = function (r) { return colorOf(r.s, T); };
    if (!me) all.forEach(function (r) { var c = tone(r); if (c) cnt[c] = (cnt[c] || 0) + 1; });
    if (S.tone && !cnt[S.tone]) S.tone = '';
    var L = extra.concat(all).filter(function (r) { return (!S.tone || tone(r) === S.tone) && (!S.cat || r.f === S.cat) && w.every(function (x) { return (r.s + ' ' + r.n + ' ' + (r.n0 || '')).toLowerCase().indexOf(x) >= 0; }); }).sort(function (a, b) {
      if (k === 'co') { var i = function (r) { var c = tone(r); return c ? ORDER.indexOf(c) : 9; }; if (i(a) !== i(b)) return i(a) - i(b); if (later(a) !== later(b)) return later(a) - later(b); a = a.q; b = b.q; return (a == null) - (b == null) || b - a || 0; }
      if (me && !S.sort) { var t = later(a) - later(b); if (t) return (b.own || 0) - (a.own || 0) || t; if (later(a)) return (a.z == null) - (b.z == null) || b.z - a.z || 0; }
      if (k === 'az') return code(a.s) < code(b.s) ? -1 : 1;
      var x = a[k], y = b[k]; return (b.own || 0) - (a.own || 0) || (x == null) - (y == null) || (x < y ? 1 : x > y ? -1 : 0); });
    var sp = { s: SPX, n: '', spx: 1, u: 0, q: chg('spx', 13), y: chg('spx', 52), v: S.m.s.spx[S.m.s.spx.length - 1], b: S.m.s.spx[S.m.s.spx.length - 53], d: S.m.to || S.ix.day }; S.by[SPX] = sp;
    var cell = function (r, c) { var v = r[c]; return c === 'd' ? '<td class="mut">' + (v ? day(iso(v)) : '–') + '</td>' : c === 'q' || c === 'y' ? '<td class="' + cls(v) + '">' + (ok(v) ? chTxt(v, r) : '–') + '</td>' : c === 'z' ? '<td>' + sg(v, 1) + '</td>' : c === 'p' ? '<td class="' + cls(v) + '">' + (ok(v) ? sg(v * 100, 1) : '–') + '</td>' : '<td>' + big(v) + '</td>'; };
    var dot = function (r) { var c = tone(r); return r.spx ? '' : '<button type="button" class="cd' + (c ? '' : ' no') + '" data-cd="' + esc(r.s) + '"' + (c ? ' style="background:' + hex(c) + '"' : '') + ' title="' + (c ? cap(c) + ' tag. Press to change it' : 'Give it a color') + '" aria-label="' + (c ? cap(c) + ' tag' : 'No color tag') + '"></button>'; };
    cards(me, sp, L, all, cnt, tone, k);
    if (S.cards) $('o-rows').innerHTML = ''; else $('o-rows').innerHTML = '<thead><tr><th class="n"' + (me ? '' : ' data-c="co"' + (k === 'co' ? ' style="color:#4da3ff"' : '') + ' title="Sort by color tag"') + '>' + (me ? 'Ticker' : 'Row, by color') + '</th>' + C.map(function (c) { return '<th' + (/^(px|td)$/.test(c[0]) ? '' : ' data-c="' + c[0] + '"') + (c[0] === k ? ' style="color:#4da3ff"' : '') + '>' + c[1] + '</th>'; }).join('') + '</tr></thead><tbody' + (me ? ' data-ticks' : '') + '>' + [sp].concat(L).map(function (r) {
      var lv = me ? lives(r.s, r) : null;
      return '<tr data-k="' + esc(r.s) + '"' + (r.spx ? ' class="spx"' : '') + '><th class="n" data-tick="' + (r.spx ? 'SPCFD:SPX' : esc(r.s)) + '" data-tn="' + esc(r.n || '') + '" title="' + esc(r.s + '\n' + (r.n || '')) + '">' + dot(r) + (r.spx ? 'S&amp;P 500' : esc(r.s) + (r.n && r.n !== r.s ? '<small>' + esc(r.n) + '</small>' : '') + (r.by ? '<small' + (si(r) ? ' class="si"' : '') + '>' + esc((si(r) ? '\u2248 ' : '') + by(r)) + '</small>' : '')) + '</th>' + C.map(function (c) { return c[0] === 'px' ? lv[0] : c[0] === 'td' ? lv[1] : cell(r, c[0]); }).join('') + '</tr>'; }).join('') + '</tbody>';
    $('o-rows').onclick = function (e) { var b = near(e, '[data-cd]'); if (b) { e.preventDefault(); e.stopPropagation(); retag(b); return; } var t = near(e, 'th[data-c]'); if (t) { S.sort = t.getAttribute('data-c'); rows(); } };
    var H = $('o-rows-h'); H.innerHTML = me ? '<span class="fl" style="color:' + hex(me) + '">' + R.svg('c:' + me) + '</span>' + esc(d.n) : esc(d.n || d.l);
    $('o-ed').onclick = function (e) { e.stopPropagation(); rename($('o-rows-h'), 'l', R.lid(d), d.n0); };
    $('o-rows-sub').textContent = me ? num(all.length + extra.length + (d.blank || []).length, 0) + ' tickers. S&P 500 first, then the strongest over 13 weeks, economic series after them' : S.cards ? d.live + ' of ' + d.rows_n + ' with data. S&P 500 first, then ' + (k === 'co' ? 'by color, the strongest over 13 weeks leading each' : 'the leaders') : d.live + ' of ' + d.rows_n + ' live. "How unusual" is in standard deviations of its own last ten years';
    var CH = $('o-tones'), on = ORDER.filter(function (c) { return cnt[c]; }); CH.hidden = !on.length || S.cards;
    CH.innerHTML = on.length ? [''].concat(on).map(function (c) { return '<button type="button" class="wb-chip' + ((S.tone || '') === c ? ' on' : '') + '" data-k="' + c + '" aria-pressed="' + ((S.tone || '') === c) + '">' + (c ? '<i style="background:' + hex(c) + '"></i>' + cap(c) + '<b>' + cnt[c] + '</b>' : 'All colors') + '</button>'; }).join('') : '';
    CH.onclick = function (e) { var t = near(e, '[data-k]'); if (t) { S.tone = t.getAttribute('data-k'); rows(); } };
    $('o-cut').textContent = S.cards ? 'Press the pencil to give a ticker your own name: it then shows everywhere in JustHodl. The star changes its color. Prices of US stocks and funds are the session\'s, the rest the newest stored close; an economic series shows its last figure and its 13-week change.' : me ? 'Prices of US stocks and funds are the session\'s, the rest the newest stored close. Economic series have no price of the day. A dot changes the color here; to change it in TradingView, flag it there.' : '';
    $('o-blank-d').hidden = S.cards || !(d.blank || []).length; $('o-blank-s').textContent = (d.blank || []).length + ' rows without a free source or too young to read'; $('o-blank').innerHTML = (d.blank || []).map(function (x) { return '<span data-tick="' + esc(x) + '" data-dead data-check>' + esc(x) + '</span>'; }).join('');
    document.body.setAttribute('data-wb-rows', L.length); watch();
  }
  function rename(el, k, id, usual) { if (N) N.edit(el, { k: k, id: id, usual: usual, done: function () { rows(); } }); }
  function tick(s) { return s === SPX ? 'S&P 500' : code(s); }
  function cardLive(k, r) {
    var q = Q[k] || {}, p = ok(q.v) ? px(q.v) : r && ok(r.v) ? big(r.v) : '', t = ok(q.c) ? '<i class="' + cls(q.c) + '">' + sg(q.c, 2) + '%</i>' : r && ok(r.q) ? '<i class="' + cls(r.q) + '">' + chTxt(r.q, r) + ' <u>13w</u></i>' : '';
    return p || t ? (p || q.on ? '<i>' + (p || '…') + '</i>' : '') + t : q.on ? '<i>…</i>' : '';
  }
  /* the tickers as GO's own cards (jh-go-cards.js): the ticker, its name or the one he gave it, his color as the stripe, the star to change it */
  function cards(me, sp, L, all, cnt, tone, k) {
    var d = S.d, box = $('o-cards'); $('o-tablebox').hidden = S.cards; box.hidden = $('o-cats').hidden = $('o-fchips').hidden = !S.cards;
    chips('o-as', [['cards', 'Cards'], ['table', 'Table']], S.cards ? 'cards' : 'table', function (v) { try { localStorage.setItem('jh-wl-view', v); } catch (e) {} S.cards = v === 'cards'; S.sort = null; rows(); });
    $('o-as').hidden = !GO; $('o-by').hidden = !S.cards; $('o-ed').hidden = $('o-ed1').hidden = !N;
    var x = S.ix.lists.filter(function (l) { return l.id === d.id; })[0], v = $('o-verdict'); v.hidden = !S.cards || !x || !R.said(x);
    if (!v.hidden) { v.innerHTML = '<b>' + esc(R.said(x)) + '</b>' + (x.v == null ? '' : '<em style="color:' + R.state(x).c + '">' + x.v + ' of 100</em>') + '<span>See the reading</span>'; v.onclick = function () { $('s-hero').scrollIntoView({ behavior: 'smooth' }); }; }
    if (!S.cards) { box.innerHTML = ''; return; }
    chips('o-by', (me ? [] : [['co', 'By color']]).concat([['q', '13 weeks'], ['y', 'A year'], ['az', 'A to Z']]), k, function (v) { S.sort = v === 'co' || me && v === 'q' ? null : v; rows(); });
    var F = {}, NM = S.ix.families || {}; all.forEach(function (r) { if (r.f && (!S.tone || tone(r) === S.tone)) F[r.f] = (F[r.f] || 0) + 1; });
    var fl = Object.keys(F).sort(function (a, b) { return F[b] - F[a]; }); if (S.cat && !F[S.cat]) S.cat = '';
    $('o-cats').hidden = fl.length < 2; chips('o-cats', [['', 'All kinds', all.length + (S.tone ? 0 : (d.blank || []).length)]].concat(fl.map(function (f) { return [f, NM[f] || f, F[f]]; })), S.cat, function (v) { S.cat = S.cat === v ? '' : v; rows(); });
    /* on a color's own list the other colors lead to theirs, each with its count */
    var FC = $('o-fchips'), n = cnt, to = {}; if (me) { n = {}; S.ix.lists.forEach(function (l) { var c = R.color(l); if (c) { n[c] = l.m || l.r; to[c] = l.id; } }); n[me] = all.length + (d.blank || []).length; }
    FC.innerHTML = GO.chips(R.COLORS.map(function (c) { return [c[0], hex(c[0]), n[c[0]] || 0, N && N.l('c:' + c[0]) || cap(c[0])]; }), me ? null : all.length + (d.blank || []).length, me || S.tone);
    FC.onclick = function (e) { var t = near(e, '[data-ff]'); if (!t) return; var v = t.getAttribute('data-ff'); if (v && !n[v] || me && v === me) return; if (me) { location.hash = 'l=' + to[v]; return; } S.tone = S.tone === v ? '' : v; rows(); };
    var dead = S.tone || S.cat || S.rq ? [] : (d.blank || []), pen = N ? '<i class="ed" title="Give it your own name (F2)" aria-label="Rename">✎</i>' : '';
    box.innerHTML = [sp].concat(L).map(function (r, i) {
      var c = r.spx ? '' : tone(r), nm = r.spx ? 'The index itself, first in every list' : r.n && r.n !== r.s ? r.n : r.s;
      return GO.card({ code: r.spx ? 'S&P 500' : tick(r.s), name: nm, cls: (r.spx ? 'first spx' : '') + (N && !r.spx && r.n !== r.n0 ? ' mine' : ''), tag: c ? hex(c) : '', on: !!c, star: r.spx ? null : c ? cap(c) + ' tag. Press to change it' : 'Give it a color',
        attrs: 'data-k="' + esc(r.s) + '" data-tick="' + (r.spx ? 'SPCFD:SPX' : esc(r.s)) + '" data-tn="' + esc(r.spx ? '' : r.n || '') + '" title="' + esc(r.spx ? 'S&P 500' : r.s + (r.n0 && r.n !== r.n0 ? '\n' + r.n0 : '') + (r.by ? '\n' + by(r) : '')) + '"', extra: (si(r) ? '<small class="si" title="' + esc(by(r)) + '">' + esc(si(r)) + '</small>' : '') + '<em class="q">' + cardLive(r.s, r) + '</em>' + (r.spx ? '' : pen) });
    }).join('') + dead.map(function (s) { var c = tone({ s: s }); return GO.card({ code: tick(s), name: N && N.t(s) || 'No free data yet', cls: 'dead', tag: c ? hex(c) : '', on: !!c, star: c ? cap(c) + ' tag. Press to change it' : 'Give it a color', attrs: 'data-b="' + esc(s) + '" data-tick="' + esc(s) + '" data-dead data-check title="' + esc(s) + '"', extra: pen }); }).join('');
    if (dead.length && window.JHTicker) JHTicker.names().then(function (M) { if (M) [].forEach.call(box.querySelectorAll('[data-b]'), function (b) { var s = b.getAttribute('data-b'), z = M.by[s]; if (z && z[1] && !(N && N.t(s))) b.querySelector('span').textContent = z[1]; }); });
    var pick = function (b, at) { var s = b.getAttribute('data-k') || b.getAttribute('data-b'), T = window.JHColorTags; if (!T || s === SPX) return; T.picker(at, colorOf(s), function (c) { T.set({ sym: s, label: (S.by[s] || {}).n || '' }, c); rows(); }, tick(s) + ': color tag'); };
    /* a name is typed in a plain box, not inside the button the card is */
    var pencil = function (b) { var s = b.getAttribute('data-k') || b.getAttribute('data-b'), r = S.by[s] || {}; if (!N || s === SPX) return; var h = document.createElement('div'); h.className = b.className + ' typing'; h.style.cssText = b.style.cssText; h.innerHTML = '<b>' + esc(tick(s)) + '</b><span></span>'; b.parentNode.replaceChild(h, b); N.edit(h.querySelector('span'), { k: 't', id: s, usual: r.n0 || (b.getAttribute('data-b') ? b.querySelector('span').textContent : r.n) || '', done: function () { var y = scrollY; rows(); scrollTo(0, y); } }); };
    box.onclick = function (e) { var b = near(e, '.fn'); if (!b) return; if (near(e, '.st')) { e.preventDefault(); e.stopPropagation(); pick(b, near(e, '.st')); } else if (near(e, '.ed')) { e.preventDefault(); e.stopPropagation(); pencil(b); } };
    box.oncontextmenu = function (e) { var b = near(e, 'button.fn'); if (b && near(e, '.fn').getAttribute('data-k') !== SPX) { e.preventDefault(); pick(b, b.querySelector('.st')); } };
    box.onkeydown = function (e) { var b = near(e, 'button.fn'); if (b && e.key === 'F2') { e.preventDefault(); pencil(b); } };
  }
  var ORDER = R.COLORS.map(function (c) { return c[0]; }), SPX = 'SP:SPX';
  function one() {
    var d = S.d, live = d.verdict !== 'blank'; $('wb-board').hidden = true; $('wb-one').hidden = false; $('wb-all').classList.remove('on');
    document.title = (d.n || d.l) + ' — watchlist barometer — JustHodl AI';
    ['s-hero', 's-map', 's-behind', 's-parts', 's-tick', 's-hist', 's-rec', 's-rank', 's-crash', 's-why'].forEach(function (i) { $(i).hidden = !live; }); $('s-dead').hidden = live;
    if (!live) { $('s-dead').innerHTML = '<h1>' + esc(d.n || d.l) + '</h1><p>' + esc(d.ask || '') + '</p><p><b>None of its ' + d.rows_n + ' tickers has a free source with enough history yet.</b> The list keeps its place and starts reading by itself once one does.</p>'; $('o-status').textContent = ''; d.live = 0; S.sort = null; S.co = ''; S.by = S.by || {}; rows(); return; }
    $('o-status').textContent = d.live + ' of ' + d.rows_n + ' tickers live · as of ' + day(iso(d.asof)) + ' · updated once a day';
    S.on = d.s; S.out = null; S.sort = null; S.rank = 'q'; S.rq = ''; S.view = null; S.val = 'y'; S.ts = 'push'; S.fam = null; S.tone = ''; $('o-q').value = '';
    S.by = {}; d.rows.forEach(function (r) { S.by[r.s] = r; }); S.fams = families();
    /* every list opens on its tickers as cards, the answer of the whole list in one line above them and its reading below */
    S.co = R.color(d); S.cat = ''; try { S.cards = localStorage.getItem('jh-wl-view') !== 'table'; } catch (e) { S.cards = true; } if (!GO) S.cards = false;
    var sr = $('s-rows'); if (S.co || S.cards) sr.parentNode.insertBefore(sr, $('s-hero')); else sr.parentNode.appendChild(sr);
    $('o-ed1').onclick = function () { rename($('o-name'), 'l', R.lid(S.d), S.d.n0); };
    /* the cards first; then each picture by itself, so one that cannot be drawn never takes the rest of the list with it */
    rows(); [['hero', hero], ['deep', deep], ['crash', crash], ['behind', behind], ['parts', parts], ['ticks', ticks_], ['history', hist], ['rank', rankv], ['record', record]].forEach(function (f) { try { f[1](); } catch (e) { if (window.console) console.error('watchlist lines: ' + f[0] + ' ' + (e && e.stack || e)); } });
    needColors().then(function () { if (S.d === d) rows(); });
  }
  /* 2008 and Covid: what these very tickers did before both, beside the falls that came without them and the times nothing followed */
  function crash() {
    var d = S.d, W = window.JHWatchCrash, c = d.crash, s = $('s-crash'), nm = { code: code, nm: nm_ }; s.hidden = !W || !d.rows.some(function (r) { return r.c; }); if (s.hidden) return;
    s.parentNode.insertBefore(s, /^(map|race|picks|line)$/.test(d.v) ? $('s-hist') : $('s-map'));
    $('c-top').hidden = !c; if (c) W.top($('c-top'), c); $('c-first').hidden = !c || d.rows.length < 2; if (c && d.rows.length > 1) W.lanes($('c-lanes'), d.rows, nm); W.roles($('c-roles'), d.rows, nm); $('c-n').textContent = W.MEAN;
  }
  /* the same, over every ticker of his */
  function crashAll() {
    var W = window.JHWatchCrash; if (!W) return;
    (S.cr ? Promise.resolve(S.cr) : get('/data/watch-barometers/crash.json')).then(function (d) {
      S.cr = d; $('s-crash-all').hidden = false; var a = d.at; W.top($('ca-top'), d, 'All your tickers together, around 2008 and Covid');
      $('ca-sub').textContent = d.rows.length + ' shown: near-copies stand as one, and those that turn in more than 40% of weeks are left out'; W.lanes($('ca-lanes'), d.rows.map(function (r) { return { s: r[0], n: r[1], c: r[3], L: r[2] }; }), { code: code, nm: function (r) { return (r.n || r.s) + (r.L > 1 ? ' · on ' + r.L + ' lists' : ''); } });
    }).catch(function () {});
  }
  function route() {
    var m = /[#&]l=([^&]+)/.exec(location.hash), id = m && decodeURIComponent(m[1]); tip(null);
    if (!id) { S.d = null; S.live = false; $('wb-one').hidden = true; $('wb-board').hidden = false; $('wb-all').classList.add('on'); document.title = 'Watchlist barometers — JustHodl AI'; if (S.ix) { spx(); board(); } return; }
    var x = S.ix.lists.filter(function (l) { return l.id === id || l.t === id; })[0];
    if (!x) { location.hash = ''; return; }
    get('/data/watch-barometers/l/' + encodeURIComponent(x.id) + '.json').then(function (d) { S.d = d; dressAll(); one(); scrollTo(0, 0); document.body.setAttribute('data-wb-ready', x.t); }).catch(function () { $('wb-board').hidden = true; $('wb-one').hidden = false; $('s-dead').hidden = false; $('s-dead').innerHTML = '<h1>' + esc(x.n) + '</h1><p>This list could not be read just now. Try again in a minute.</p>'; });
  }
  Promise.all([get('/data/watch-barometers.json'), get('/data/watch-barometers/market.json')]).then(function (a) {
    S.ix = a[0]; S.m = a[1]; dressAll(); route(); addEventListener('hashchange', route);
    $('wb-q').oninput = function () { S.q = this.value; board(); }; $('wb-g').onchange = function () { S.g = this.value; board(); }; $('o-q').oninput = function () { S.rq = this.value; rows(); };
    var t; addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.d && S.d.verdict !== 'blank') { hero(); if (S.d.crash && window.JHWatchCrash && !$('s-crash').hidden) JHWatchCrash.top($('c-top'), S.d.crash); hist(); record(); ticks_(); } }, 150); });
    if (!S.d) document.body.setAttribute('data-wb-ready', 'board');
  }).catch(function () { $('wb-status').textContent = 'The readings could not be read just now. Try again in a minute.'; });
  if (R.menu) R.menu();      // the WL menu at the right edge, as on every other page
})();
