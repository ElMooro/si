/* jh-market-cycle.js 1.0.1 jh-reskin-skip — market-cycle.html. Reads data/market-cycle.json (justhodl-market-cycle) and one document a market:
   every bull and bear market, today's age, the range of time left with its record, and the turning points. Green ▲ bull, orange ▼ bear. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var UP = '#1fa971', DN = '#e76624', GREY = '#39404e', INK = '#e8ebf1', BG = '#0b0c0f', NIGHT = '#33405f';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], DAY = 864e5;
  var S = { d: null, one: null, id: 'SPX', grp: 'all', ord: 'lead', mapr: '1970', share: 'now', oner: 'all', turnf: 'all', agek: 'bull', fol: 1, got: {} };

  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function num(v, n) { return !ok(v) ? '–' : (v < 0 && Math.abs(v) >= 0.5 * Math.pow(10, -n) ? '−' : '') + Math.abs(v).toLocaleString('en-US', { minimumFractionDigits: n, maximumFractionDigits: n }); }
  function pc(v, n) { n = n == null ? 1 : n; return !ok(v) ? '–' : (v >= 0.5 * Math.pow(10, -n) ? '+' : '') + num(v, n) + '%'; }
  function px(v) { return !ok(v) ? '–' : num(v, v >= 1000 ? 0 : v >= 10 ? 2 : v >= 1 ? 3 : 5); }
  function day(d, y) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + (y === false ? '' : ', ' + d.slice(0, 4)) : '–'; }
  function mon(d) { return MON[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4); }
  function ms(d) { return Date.parse(d + 'T00:00:00Z'); }
  function iso(t) { return new Date(t).toISOString().slice(0, 10); }
  /* a stretch of days in the words people use */
  function dur(n) { return n < 1 ? 'none' : n < 60 ? num(n, 0) + (Math.round(n) === 1 ? ' day' : ' days') : n < 700 ? num(n / 30.44, 0) + ' months' : num(n / 365.25, 1) + ' years'; }
  function near(e, s) { return e && e.target && e.target.closest ? e.target.closest(s) : null; }
  function row(id) { return S.d.rows.filter(function (x) { return x.id === id; })[0]; }
  function bull(x) { return x.state === 'bull'; }
  function mark(b) { return '<span class="' + (b ? 'bull' : 'bear') + '">' + (b ? '▲ bull' : '▼ bear') + '</span>'; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="mc-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function box(id, h) { var s = $(id), W = Math.max(300, s.clientWidth || 1000); s.setAttribute('viewBox', '0 0 ' + W + ' ' + h); s.style.height = h + 'px'; return [s, W, h]; }
  function ticks(lo, hi, n) { var raw = (hi - lo) / n || 1, e = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), k = raw / e, st = (k > 5 ? 10 : k > 2 ? 5 : k > 1 ? 2 : 1) * e, o = []; for (var v = Math.ceil(lo / st) * st; v <= hi + st * 1e-6; v += st) o.push(Math.abs(v) < st * 1e-6 ? 0 : v); return o; }
  function f1(x) { return x.toFixed(1); }
  function rect(x, y, w, h, c, more) { return '<rect x="' + f1(x) + '" y="' + f1(y) + '" width="' + f1(Math.max(0.6, w)) + '" height="' + f1(Math.max(0.6, h)) + '" fill="' + c + '"' + (more || '') + '/>'; }
  function txt(x, y, s, more) { return '<text x="' + f1(x) + '" y="' + f1(y) + '"' + (more || '') + '>' + esc(s) + '</text>'; }
  function hl(y, a, b, c) { return '<line class="' + (c || 'g') + '" x1="' + f1(a) + '" x2="' + f1(b) + '" y1="' + f1(y) + '" y2="' + f1(y) + '"/>'; }
  function vl(x, a, b, c) { return '<line class="' + (c || 'g') + '" x1="' + f1(x) + '" x2="' + f1(x) + '" y1="' + f1(a) + '" y2="' + f1(b) + '"/>'; }
  function tipAttr(s) { return ' data-tip="' + esc(s) + '"'; }
  function years(t0, t1, W) { var a = new Date(t0).getUTCFullYear() + 1, b = new Date(t1).getUTCFullYear(), n = b - a + 1, st = [1, 2, 5, 10, 20].filter(function (s) { return n / s <= W / 62; })[0] || 25, o = []; for (var y = Math.ceil(a / st) * st; y <= b; y += st) o.push(y); return o; }

  /* the middle falls within two weeks: as likely as not the turn is already in, and a count of days would be false precision */
  function over(x) { return x.q[2] < 15; }
  /* the time left in one breath; the chance that the turn is already in decides which words fit */
  function left(x) {
    var q = x.q;
    if (q[3] < 1) return 'probably over already';
    if (over(x)) return 'maybe over already, else up to ' + dur(q[3]);
    return (q[1] < 1 ? 'none' : dur(q[1])) + ' to ' + dur(q[3]);
  }

  /* ---------- today ---------- */
  function now() {
    var d = S.d, x = d.rows[0], b = bull(x), n = d.rows.filter(bull).length, o = b ? 'high' : 'low', t = [];
    $('mc-status').textContent = 'Closes of ' + day(d.as_of) + ' · ' + d.rows.length + ' markets · updated every day after the US close' + (Object.keys(d.old || {}).length ? ' · older closes: ' + Object.keys(d.old).join(', ') : '');
    $('mc-now').innerHTML = '<p class="big">The S&amp;P 500 is in a ' + x.state + ' market that began ' + day(x.since) + ': ' + num(x.age, 0) + ' days, or ' + dur(x.age) + '.</p>' +
      '<p>' + (x.q[3] < 1 ? 'Most moves this large ended the cycle.' : 'Going by past cycles, the chance is one in two that it ends between ' + (x.q[1] < 1 ? 'now' : dur(x.q[1]) + ' from now') + ' and ' + dur(x.q[3]) + ' from now' + (over(x) ? '' : '; the middle is ' + num(x.q[2], 0) + ' days (' + dur(x.q[2]) + '), around ' + mon(x.until[2])) + '. That is a range, not a date: in the test the real end came later than even the widest range in ' + num(d.test[x.state].spx.longer, 0) + ' of 100 months.') + '</p>' +
      '<p>' + n + ' of the ' + d.rows.length + ' markets here are in a bull market. ' + turned(d) + '</p>';
    t.push(['The ' + o + ' may already be in', num(x['in'], 0) + ' in 100', 'It stands ' + pc(x.from_ext) + ' from its ' + o + ' of ' + day(x.ext) + '. Of ' + num(x.in_of[1], 0) + ' past moves at least this large in all markets, ' + num(x.in_of[0], 0) + ' ended the cycle.']);
    t.push(['Chance it ends within', num(x.soon[2], 0) + ' in 100', '12 months; ' + num(x.soon[1], 0) + ' within 6 and ' + num(x.soon[0], 0) + ' within 3. The high or low that was already made counts as an end.']);
    t.push(['It would be over at', px(x.flip), 'A close there, ' + pc(x.to_flip) + ' from today, makes it a ' + (b ? 'bear' : 'bull') + ' market that began ' + day(x.ext) + '.']);
    t.push(['Past ' + x.state + ' markets', dur(x.typical), 'is the middle length of ' + x.own + '; the shortest ' + dur(x.shortest) + ', the longest ' + dur(x.longest) + '.']);
    t.push(['Got this old before', x.longer + ' of ' + x.own, x.longer ? 'They went on for ' + dur(Math.min.apply(null, x.left.map(function (z) { return z[2]; }))) + ' to ' + dur(Math.max.apply(null, x.left.map(function (z) { return z[2]; }))) + ' more.' : 'None. This is the oldest one on record.']);
    t.push(['So far', pc(x.gain, 0), 'since the ' + (b ? 'low' : 'high') + ' of ' + day(x.since) + ' at ' + px(x.since_px) + '. It was only certain on ' + day(x.confirmed) + '.']);
    $('mc-tiles').innerHTML = t.map(function (z) { return '<div class="mc-tile"><i>' + esc(z[0]) + '</i><b>' + esc(z[1]) + '</b><small>' + esc(z[2]) + '</small></div>'; }).join('');
  }
  function turned(d) {
    var w = (d.turned || []).map(row).filter(Boolean);
    if (w.length) return 'Turned since the day before: ' + w.map(function (x) { return esc(x.name) + ' into a ' + x.state + ' market'; }).join(', ') + '.';
    var l = d.rows.slice().sort(function (a, b) { return a.confirmed < b.confirmed ? 1 : -1; })[0];
    return 'The newest confirmed turn is ' + esc(l.name) + ', a ' + l.state + ' market since ' + day(l.since) + ' that was certain on ' + day(l.confirmed) + '.';
  }

  /* ---------- every market ---------- */
  var ORD = { lead: ['Leaders first', function (x) { return -(ok(x.chg[3]) ? x.chg[3] : -999); }], old: ['Oldest first', function (x) { return -x.age; }], soon: ['Least time left', function (x) { return -x.soon[2]; }], kind: ['Bulls, then bears', function (x) { return (bull(x) ? 0 : 1e6) - (x.chg[3] || 0); }] };
  function shown() {
    var f = ORD[S.ord][1], r = S.d.rows.filter(function (x) { return x.id === 'SPX' || S.grp === 'all' || x.group === S.grp; });
    return [r[0]].concat(r.slice(1).sort(function (a, b) { return f(a) - f(b); }));
  }
  function ahead() {
    chips('mc-grp', [['all', 'All']].concat(S.d.groups.map(function (g) { return [g, g]; })), S.grp, function (k) { S.grp = k; ahead(); });
    chips('mc-ord', Object.keys(ORD).map(function (k) { return [k, ORD[k][0]]; }), S.ord, function (k) { S.ord = k; ahead(); });
    var R = shown(), sm = (($('mc-ahead').clientWidth || 1000) < 620), rh = sm ? 34 : 24, T = 26, h = T + R.length * rh + 26, b = box('mc-ahead', h), W = b[1], L = sm ? 10 : 214, Z = sm ? 10 : 150, g = '';
    var t = ms(S.d.as_of), t0 = t - 7 * 365.25 * DAY, t1 = t + 6 * 365.25 * DAY, X = function (v) { return L + (W - L - Z) * (Math.max(t0, Math.min(t1, v)) - t0) / (t1 - t0); };
    years(t0, t1, W - L - Z).forEach(function (y) { var x = X(Date.UTC(y, 0, 1)); g += vl(x, T - 6, h - 20) + txt(x, h - 7, y, ' text-anchor="middle"'); });
    R.forEach(function (x, i) {
      var y = T + i * rh + (sm ? 15 : 5), c = bull(x) ? UP : DN, a = ms(x.since), hh = sm ? 11 : 13, q = x.q.map(function (v) { return t + v * DAY; });
      var tp = '<b>' + x.name + '</b>, ' + x.state + ' market since ' + day(x.since) + '<br>age ' + num(x.age, 0) + ' days (' + dur(x.age) + '), ' + pc(x.gain, 0) + '<br>time left: ' + left(x) + (!over(x) ? '<br>middle: ' + num(x.q[2], 0) + ' days, ' + mon(x.until[2]) : '') + '<br>turn already in: ' + num(x['in'], 0) + ' in 100';
      g += '<g data-id="' + x.id + '"' + tipAttr(tp) + '>' + rect(0, T + i * rh, W, rh, i % 2 ? 'transparent' : '#0e1014');
      g += txt(10, sm ? y - 4 : y + 10, (bull(x) ? '▲ ' : '▼ ') + (sm ? x.name.replace(' small companies', '').replace(' company bonds', ' bonds').replace(' (20-year)', '') : x.name), ' class="t"');
      g += rect(X(a), y, X(t) - X(a), hh, c, ' rx="3"') + (a < t0 ? '<path d="M' + f1(L + 7) + ' ' + f1(y + 2) + 'l-5 ' + f1(hh / 2 - 2) + 'l5 ' + f1(hh / 2 - 2) + 'z" fill="#000"/>' : '');
      if (x.q[3] >= 1) g += rect(X(q[1]) + (x.q[1] < 1 ? 2 : 0), y, X(q[3]) - X(q[1]) - (x.q[1] < 1 ? 2 : 0), hh, c, ' rx="3" fill-opacity=".34"') + (!over(x) ? rect(X(q[2]) - 1.5, y - 2, 3, hh + 4, c) : '');
      var say = x.q[3] < 1 ? 'probably over' : over(x) ? 'may be over' : num(x.q[2], 0) + ' days';
      g += sm ? txt(W - 10, y - 4, num(x.age, 0) + 'd old, ' + (!over(x) ? num(x.q[2], 0) + 'd left' : say), ' text-anchor="end"') : txt(W - Z + 12, y + 10, say, ' class="t"');
      g += '</g>';
    });
    g += vl(X(t), T - 8, h - 20, 'n') + txt(X(t), 13, 'today', ' class="t" text-anchor="middle"');
    if (!sm) g += txt(W - Z + 12, 13, 'middle of time left') + txt(10, 13, 'market');
    b[0].innerHTML = g;
    b[0].onclick = function (e) { var z = near(e, '[data-id]'); if (z) open(z.getAttribute('data-id'), 1); };
    $('mc-ahead-note').textContent = 'The pale bar runs from the day when a quarter of similar cases had ended to the day when three quarters had. “May be over” means that the high or low already made is, more likely than not, the turn. An arrow at the left edge marks a cycle that began before the picture.';
    $('mc-board').innerHTML = '<table class="mc-t"><thead><tr><th class="l">Market</th><th class="l">Now</th><th>Began</th><th>Age, days</th><th>Days left, middle</th><th>Days left, half of cases</th><th>End around</th><th>Ends in 12 months</th><th>Turn already in</th><th>From its high or low</th><th>Over at a close of</th><th>Since it began</th><th>1 year</th><th>Got this old</th><th>Past ones</th></tr></thead><tbody>' + R.map(function (x) {
      return '<tr class="pick' + (x.id === 'SPX' ? ' bench' : '') + '" data-id="' + x.id + '"><th class="l">' + esc(x.name) + '</th><td class="l">' + mark(bull(x)) + '</td><td>' + day(x.since) + '</td><td>' + num(x.age, 0) + '</td><td>' + (over(x) ? 'may be over' : num(x.q[2], 0)) + '</td><td>' + (x.q[3] < 1 ? 'probably over' : num(x.q[1], 0) + ' to ' + num(x.q[3], 0)) + '</td><td>' + (over(x) ? '–' : mon(x.until[2])) + '</td><td>' + num(x.soon[2], 0) + '%</td><td>' + num(x['in'], 0) + '%</td><td>' + pc(x.from_ext) + '</td><td>' + px(x.flip) + ' <span class="mut">(' + pc(x.to_flip, 0) + ')</span></td><td>' + pc(x.gain, 0) + '</td><td>' + pc(x.chg[3]) + '</td><td>' + x.longer + ' of ' + x.own + '</td><td>' + x.own + (x.thin ? ' <span class="mut">few</span>' : '') + '</td></tr>';
    }).join('') + '</tbody></table>';
    $('mc-board').onclick = function (e) { var z = near(e, '[data-id]'); if (z) open(z.getAttribute('data-id'), 1); };
  }

  /* ---------- the map of all cycles ---------- */
  function map() {
    chips('mc-mapr', [['1928', '1928'], ['1970', '1970'], ['1996', '1996'], ['2011', '2011']], S.mapr, function (k) { S.mapr = k; map(); });
    var R = S.d.rows.slice().sort(function (a, b) { return S.d.groups.indexOf(a.group) - S.d.groups.indexOf(b.group); }), sm = ($('mc-map').clientWidth || 1000) < 620, rh = sm ? 25 : 18, T = 8, h = T + (R.length + S.d.groups.length) * rh + 26, b = box('mc-map', h), W = b[1], L = sm ? 10 : 204, Z = 12, g = '', y = T, last = '';
    var t0 = ms(S.mapr + '-01-01'), t1 = ms(S.d.as_of), X = function (v) { return L + (W - L - Z) * (Math.max(t0, v) - t0) / (t1 - t0); };
    years(t0, t1, W - L - Z).forEach(function (q) { var x = X(Date.UTC(q, 0, 1)); g += vl(x, T, h - 20) + txt(x, h - 7, q, ' text-anchor="middle"'); });
    R.forEach(function (x) {
      if (x.group !== last) { last = x.group; g += txt(10, y + rh - 6, last.toUpperCase()); y += rh; }
      g += txt(10, sm ? y + 9 : y + 12, x.name, ' class="t"');
      x.ph.forEach(function (p, i) {
        var a = ms(p[0]), z = i + 1 < x.ph.length ? ms(x.ph[i + 1][0]) : ms(x.asof); if (z <= t0) return;
        g += rect(X(a) + 0.5, sm ? y + 13 : y + 3, X(z) - X(a) - 1, sm ? 9 : 12, p[1] ? UP : DN, ' data-id="' + x.id + '"' + (p[1] ? '' : ' data-b="1"') + tipAttr('<b>' + x.name + '</b><br>' + (p[1] ? '▲ bull' : '▼ bear') + ' market from ' + day(p[0]) + (i + 1 < x.ph.length ? ' to ' + day(x.ph[i + 1][0]) : ', still running') + '<br>' + num(p[2], 0) + ' days (' + dur(p[2]) + '), ' + pc(p[3], 0)));
      });
      y += rh;
    });
    b[0].innerHTML = g;
    b[0].onclick = function (e) { var z = near(e, '[data-id]'); if (z) open(z.getAttribute('data-id'), 1); };
    share();
  }
  function share() {
    chips('mc-sharev', [['now', 'Share of markets'], ['yoy', 'Change on a year before']], S.share, function (k) { S.share = k; share(); });
    var A = S.d.share, v = A.map(function (r, i) { var s = 100 * r[1] / r[2]; return [r[0], S.share === 'now' ? s : i >= 12 ? s - 100 * A[i - 12][1] / A[i - 12][2] : null, r]; }).filter(function (r) { return ok(r[1]) && r[0] >= S.mapr.slice(0, 4); });
    var b = box('mc-share', 220), W = b[1], L = 8, Z = 48, T = 12, B = 24, lo = S.share === 'now' ? 0 : -80, hi = S.share === 'now' ? 100 : 80, g = '', t0 = ms(v[0][0] + '-01'), t1 = ms(S.d.as_of), X = function (d) { return L + (W - L - Z) * (ms(d + '-01') - t0) / (t1 - t0); }, Y = function (q) { return T + (220 - T - B) * (hi - q) / (hi - lo); };
    ticks(lo, hi, 4).forEach(function (q) { g += hl(Y(q), L, W - Z, q ? 'g' : 'z') + txt(W - Z + 5, Y(q) + 4, S.share === 'now' ? num(q, 0) + '%' : (q > 0 ? '+' : '') + num(q, 0)); });
    years(t0, t1, W - L - Z).forEach(function (q) { g += txt(X(q + '-01'), 220 - 7, q, ' text-anchor="middle"'); });
    if (S.share === 'now') g += '<path d="M' + v.map(function (r) { return f1(X(r[0])) + ' ' + f1(Y(r[1])); }).join('L') + '" fill="none" stroke="' + INK + '" stroke-width="1.8"/>';
    else { var w = Math.max(1, (W - L - Z) / v.length - 0.4); v.forEach(function (r) { g += rect(X(r[0]), Math.min(Y(0), Y(r[1])), w, Math.abs(Y(r[1]) - Y(0)), r[1] >= 0 ? UP : DN); }); }
    var bw = (W - L - Z) / v.length; v.forEach(function (r) { g += rect(X(r[0]) - bw / 2, T, bw, 220 - T - B, 'transparent', tipAttr('<b>' + mon(r[0] + '-01') + '</b><br>' + r[2][1] + ' of ' + r[2][2] + ' markets in a bull market' + (S.share === 'yoy' ? '<br>' + pc(r[1], 0).replace('%', ' points') + ' on a year before' : ''))); });
    b[0].innerHTML = g;
    var z = A[A.length - 1], a = A[A.length - 13]; $('mc-share-sub').textContent = z[1] + ' of ' + z[2] + ' now' + (a ? ', ' + a[1] + ' of ' + a[2] + ' a year ago' : '') + '; each month with what was confirmed by then';
  }

  /* ---------- one market ---------- */
  function open(id, scroll) {
    S.id = id; var x = row(id); if (!x) return;
    $('mc-pick').value = id;
    var show = function (o) { if (S.id !== id) return; S.one = o; safe([one, said]); document.documentElement.setAttribute('data-mc-one', id); };
    if (S.got[id]) show(S.got[id]);
    else fetch('/data/market-cycle/a/' + id + '.json', { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).then(function (o) { S.got[id] = o; show(o); }).catch(function (e) { $('mc-one-sub').textContent = 'could not be read (' + e.message + ')'; });
    if (scroll && $('s-one') && $('s-one').scrollIntoView) $('s-one').scrollIntoView({ behavior: 'smooth' });
  }
  function one() {
    var o = S.one, x = row(o.id), wk = o.wk, from = S.oner === 'all' ? wk[0][0] : S.oner + '-01-01';
    chips('mc-oner', [['all', 'All'], ['1970', '1970'], ['1996', '1996'], ['2011', '2011'], ['2020', '2020']], S.oner, function (k) { S.oner = k; one(); });
    $('mc-one-sub').textContent = x.name + ': ' + x.about + '. Bear market = ' + x.fall + '% down from a high, bull market = ' + x.rise + '% up from a low';
    var P = wk.filter(function (r) { return r[0] >= from; }); if (P.length < 10) P = wk;
    var b = box('mc-price', 380), W = b[1], L = 8, Z = 62, T = 26, B = 24, t0 = ms(P[0][0]), t1 = ms(P[P.length - 1][0]), lo = Infinity, hi = 0, g = '', H = 380;
    P.forEach(function (r) { lo = Math.min(lo, r[1]); hi = Math.max(hi, r[1]); }); lo *= 0.94; hi *= 1.08;
    var X = function (d) { return L + (W - L - Z) * (ms(d) - t0) / (t1 - t0); }, Y = function (v) { return T + (H - T - B) * Math.log(hi / v) / Math.log(hi / lo); };
    var span = hi / lo, tk = span > 60 ? [1, 3] : span > 8 ? [1, 2, 5] : null, ys = [];
    if (tk) for (var e = Math.floor(Math.log(lo) / Math.LN10); e <= Math.log(hi) / Math.LN10; e++) tk.forEach(function (k) { var v = k * Math.pow(10, e); if (v > lo && v < hi) ys.push(v); }); else ys = ticks(lo, hi, 5);
    var line = '';
    x.ph.forEach(function (p, i) {
      var a = p[0], z = i + 1 < x.ph.length ? x.ph[i + 1][0] : wk[wk.length - 1][0]; if (z <= P[0][0]) return;
      var aa = a < P[0][0] ? P[0][0] : a;
      g += rect(X(aa), T, X(z) - X(aa), H - T - B, p[1] ? UP : DN, ' fill-opacity="' + (p[1] ? '.06' : '.2') + '"' + tipAttr((p[1] ? '▲ bull' : '▼ bear') + ' market<br>' + day(a) + (i + 1 < x.ph.length ? ' to ' + day(z) : ', still running') + '<br>' + num(p[2], 0) + ' days (' + dur(p[2]) + '), ' + pc(p[3], 0) + '<br>certain on ' + day(p[4])));
      var seg = P.filter(function (r) { return r[0] >= aa && r[0] <= z; }), step = Math.max(1, Math.floor(P.length / (W * 1.5)));
      if (seg.length > 1) line += '<path pointer-events="none" d="M' + seg.filter(function (r, k) { return k % step === 0 || k === seg.length - 1; }).map(function (r) { return f1(X(r[0])) + ' ' + f1(Y(r[1])); }).join('L') + '" fill="none" stroke="' + (p[1] ? UP : DN) + '" stroke-width="1.7"/>';
    });
    if (x.ph.length && x.ph[0][0] > P[0][0]) line = '<path pointer-events="none" d="M' + P.filter(function (r) { return r[0] <= x.ph[0][0]; }).map(function (r) { return f1(X(r[0])) + ' ' + f1(Y(r[1])); }).join('L') + '" fill="none" stroke="#79808f" stroke-width="1.4"/>' + line;
    ys.forEach(function (v) { g += hl(Y(v), L, W - Z) + txt(W - Z + 5, Y(v) + 4, num(v, v >= 10 ? 0 : v >= 1 ? 1 : v >= 0.1 ? 2 : 4)); });
    years(t0, t1, W - L - Z).forEach(function (q) { g += vl(X(q + '-01-01'), T, H - B) + txt(X(q + '-01-01'), H - 7, q, ' text-anchor="middle"'); });
    g += line;
    x.ph.forEach(function (p) { if (p[0] < P[0][0]) return; var a = X(p[0]), y = Y(p[5]); g += '<path pointer-events="none" d="' + (p[1] ? 'M' + f1(a) + ' ' + f1(y + 4) + 'l4.5 8h-9z' : 'M' + f1(a) + ' ' + f1(y - 4) + 'l4.5 -8h-9z') + '" fill="' + (p[1] ? UP : DN) + '" stroke="' + BG + '" stroke-width="1"/>'; });
    g += '<line x1="' + L + '" x2="' + f1(W - Z) + '" y1="' + f1(Y(x.flip)) + '" y2="' + f1(Y(x.flip)) + '" stroke="' + INK + '" stroke-width="1" stroke-dasharray="4 4" pointer-events="none"/>' + (x.flip > lo && x.flip < hi ? txt(W - Z - 4, Y(x.flip) - 5, 'over at ' + px(x.flip), ' class="t" text-anchor="end"') : '');
    b[0].innerHTML = g;
    yoy(P[0][0], t0, t1); lens(x); cycles(x);
  }
  function yoy(from, t0, t1) {
    var wk = S.one.wk, j = 0, v = [], b = box('mc-yoy', 170), W = b[1], L = 8, Z = 62, T = 10, B = 8, lo = 0, hi = 0, g = '';
    wk.forEach(function (r) { var t = ms(r[0]) - 365 * DAY; while (j + 1 < wk.length && ms(wk[j + 1][0]) <= t) j++; if (ms(wk[j][0]) <= t && t - ms(wk[j][0]) < 45 * DAY && r[0] >= from) v.push([r[0], 100 * (r[1] / wk[j][1] - 1)]); });
    if (!v.length) { b[0].innerHTML = txt(12, 30, 'No year of closes yet'); return; }
    var s = v.map(function (r) { return r[1]; }).sort(function (p, q) { return p - q; }), cap = s[Math.floor(s.length * 0.985)]; lo = Math.min(0, s[0]); hi = Math.max(5, cap * 1.05);
    var X = function (d) { return L + (W - L - Z) * (ms(d) - t0) / (t1 - t0); }, Y = function (q) { return T + (170 - T - B) * (hi - Math.min(hi, q)) / (hi - lo); };
    ticks(lo, hi, 4).forEach(function (q) { g += hl(Y(q), L, W - Z, q ? 'g' : 'z') + txt(W - Z + 5, Y(q) + 4, pc(q, 0)); });
    var step = Math.max(1, Math.floor(v.length / (W * 1.2))), w = v.filter(function (r, i) { return i % step === 0 || i === v.length - 1; }), bw = Math.max(1, (W - L - Z) / w.length);
    w.forEach(function (r) { g += rect(X(r[0]) - bw / 2, Math.min(Y(0), Y(r[1])), bw, Math.abs(Y(0) - Y(r[1])), r[1] >= 0 ? UP : DN, ' fill-opacity=".85"' + tipAttr('<b>' + day(r[0]) + '</b><br>' + pc(r[1]) + ' on a year before')); });
    b[0].innerHTML = g;
  }
  function lens(x) {
    var b = box('mc-lens', 190), W = b[1], L = 14, Z = 14, g = '', done = x.ph.slice(0, -1), hi = Math.max(x.age, 1); done.forEach(function (p) { hi = Math.max(hi, p[2]); }); hi *= 1.04;
    var lastX = L - 12, X = function (d) { return L + (W - L - Z) * Math.sqrt(d / hi); };      /* square-root scale: short ones stay apart, long ones stay on the page */
    [30, 91, 182, 365, 730, 1461, 2922, 4383].forEach(function (d) { if (d < hi && X(d) - lastX > 42) { lastX = X(d); g += vl(X(d), 24, 160) + txt(X(d), 180, d < 365 ? num(d / 30.4, 0) + ' mo' : num(d / 365.25, 0) + ' yr', ' text-anchor="middle"'); } });
    [[1, 60, 'Bull markets'], [0, 128, 'Bear markets']].forEach(function (k) {
      var v = done.filter(function (p) { return p[1] === k[0]; }), s = v.map(function (p) { return p[2]; }).sort(function (p, q) { return p - q; });
      g += hl(k[1], L, W - Z) + txt(L, k[1] - 22, (k[0] ? '▲ ' : '▼ ') + k[2] + ': ' + v.length + (s.length ? ', middle ' + dur(s.length % 2 ? s[(s.length - 1) / 2] : (s[s.length / 2 - 1] + s[s.length / 2]) / 2) : ''), ' class="t"');
      v.forEach(function (p) { g += '<circle cx="' + f1(X(p[2])) + '" cy="' + k[1] + '" r="6.5" fill="' + (k[0] ? UP : DN) + '" fill-opacity=".72" stroke="' + BG + '" stroke-width="1.5"' + tipAttr('<b>' + day(p[0]) + '</b><br>' + num(p[2], 0) + ' days (' + dur(p[2]) + '), ' + pc(p[3], 0)) + '/>'; });
      if ((k[0] === 1) === bull(x)) { var a = X(x.age); g += '<line x1="' + f1(a) + '" x2="' + f1(a) + '" y1="' + (k[1] - 16) + '" y2="' + (k[1] + 16) + '" stroke="' + INK + '" stroke-width="2.5"/>' + txt(a + (a > W * 0.7 ? -6 : 6), k[1] + 26, 'today, ' + num(x.age, 0) + ' days', ' class="t"' + (a > W * 0.7 ? ' text-anchor="end"' : '')); }
    });
    b[0].innerHTML = g;
    $('mc-lens-note').textContent = x.longer ? x.longer + ' of ' + x.own + ' past ' + x.state + ' markets got older than today’s. They still had: ' + x.left.map(function (z) { return dur(z[2]) + ' (from ' + z[0].slice(0, 4) + ')'; }).join(', ') + '.' : x.own ? 'None of its ' + x.own + ' past ' + x.state + ' markets lasted this long.' : 'It has no finished ' + x.state + ' market yet, so the range comes from ' + S.d.kinds[x.pool] + ' like it.';
  }
  function cycles(x) {
    var n = x.ph.length;
    $('mc-cycles').innerHTML = '<table class="mc-t"><thead><tr><th class="l">Cycle</th><th>From</th><th>To</th><th>Days</th><th>Length</th><th>Move</th><th>Certain on</th><th>Days until certain</th></tr></thead><tbody>' + x.ph.map(function (p, i) {
      return '<tr' + (i === n - 1 ? ' class="bench"' : '') + '><th class="l">' + mark(p[1]) + '</th><td>' + day(p[0]) + '</td><td>' + (i < n - 1 ? day(x.ph[i + 1][0]) : 'running') + '</td><td>' + num(p[2], 0) + '</td><td>' + dur(p[2]) + '</td><td>' + pc(p[3], 0) + '</td><td>' + day(p[4]) + '</td><td>' + num((ms(p[4]) - ms(p[0])) / DAY, 0) + '</td></tr>';
    }).reverse().join('') + '</tbody></table>';
  }

  /* ---------- turning points ---------- */
  function turns() {
    var d = S.d, M = d.rows.filter(function (x) { return x['in'] >= 40 || x.id === 'SPX'; });
    M = [M[0]].concat(M.slice(1).sort(function (a, b) { return b['in'] - a['in']; }));
    $('mc-maybe').innerHTML = '<table class="mc-t"><thead><tr><th class="l">Market</th><th class="l">Possible turn</th><th>Date</th><th>At</th><th>Now from there</th><th>Chance it was the turn</th><th>Certain at a close of</th><th>Still to go</th></tr></thead><tbody>' + M.map(function (x) {
      return '<tr class="pick' + (x.id === 'SPX' ? ' bench' : '') + '" data-id="' + x.id + '"><th class="l">' + esc(x.name) + '</th><td class="l">' + (bull(x) ? '<span class="bear">▼ top?</span>' : '<span class="bull">▲ bottom?</span>') + '</td><td>' + day(x.ext) + '</td><td>' + px(x.ext_px) + '</td><td>' + pc(x.from_ext) + '</td><td>' + num(x['in'], 0) + ' in 100</td><td>' + px(x.flip) + '</td><td>' + pc(x.to_flip) + '</td></tr>';
    }).join('') + '</tbody></table>';
    var c = d.confirm;
    $('mc-late').textContent = 'a new bull market was certain ' + c.bull.days + ' days after its low, in the middle case, and then rose another ' + num(c.bull.left, 0) + '%; a bear market ' + c.bear.days + ' days after its high, and then fell another ' + num(Math.abs(c.bear.left), 0) + '%';
    chips('mc-turnf', [['all', 'All'], ['0', '▼ Tops'], ['1', '▲ Bottoms'], ['SPX', 'S&P 500 only']], S.turnf, function (k) { S.turnf = k; turns(); });
    var T = [];
    d.rows.forEach(function (x) { x.ph.forEach(function (p, i) { T.push([x, p, i + 1 < x.ph.length ? x.ph[i + 1] : null]); }); });
    T = T.filter(function (t) { return S.turnf === 'all' || (S.turnf === 'SPX' ? t[0].id === 'SPX' : String(t[1][1]) === S.turnf); }).sort(function (a, b) { return a[1][4] < b[1][4] ? 1 : a[1][4] > b[1][4] ? -1 : 0; }).slice(0, 80);
    $('mc-turns').innerHTML = '<table class="mc-t"><thead><tr><th class="l">Market</th><th class="l">Turn</th><th>Date of the turn</th><th>At</th><th>Certain on</th><th>Days later</th><th>What followed</th></tr></thead><tbody>' + T.map(function (t) {
      var x = t[0], p = t[1];
      return '<tr class="pick' + (x.id === 'SPX' ? ' bench' : '') + '" data-id="' + x.id + '"><th class="l">' + esc(x.name) + '</th><td class="l">' + (p[1] ? '<span class="bull">▲ bottom</span>' : '<span class="bear">▼ top</span>') + '</td><td>' + day(p[0]) + '</td><td>' + px(p[5]) + '</td><td>' + day(p[4]) + '</td><td>' + num((ms(p[4]) - ms(p[0])) / DAY, 0) + '</td><td>' + pc(p[3], 0) + ' in ' + num(p[2], 0) + ' days' + (t[2] ? '' : ' so far') + '</td></tr>';
    }).join('') + '</tbody></table>';
    $('mc-near').innerHTML = '<table class="mc-t"><thead><tr><th class="l">Market</th><th class="l">What it looked like</th><th>From</th><th>To</th><th>Move</th><th>Share of the way</th><th>Back at the high or low</th></tr></thead><tbody>' + d.near.slice(0, 80).map(function (z) {
      return '<tr class="pick" data-id="' + z[0] + '"><th class="l">' + esc((row(z[0]) || {}).name || z[0]) + '</th><td class="l">' + (z[1] ? '<span class="bear">▼ bear market</span>' : '<span class="bull">▲ bull market</span>') + '</td><td>' + day(z[2]) + '</td><td>' + day(z[3]) + '</td><td>' + pc(z[4], 2) + '</td><td>' + z[5] + '%</td><td>' + day(z[6]) + '</td></tr>';
    }).join('') + '</tbody></table>';
    ['mc-maybe', 'mc-turns', 'mc-near'].forEach(function (k) { $(k).onclick = function (e) { var z = near(e, '[data-id]'); if (z) open(z.getAttribute('data-id'), 1); }; });
  }

  /* ---------- the test ---------- */
  function test() {
    var d = S.d, b = d.test.bull, r = d.test.bear;
    $('mc-test-sub').textContent = num(d.looks, 0) + ' past months, each with only what was known that day';
    $('mc-test-words').textContent = 'The honest answer first: age tells almost nothing. An old bull market was not clearly closer to its end than a young one, so this page does not count down. What did help is how far a market stands from its high or low: it made the range ' + num(b.all.better, 0) + '% closer for bull markets and ' + num(r.all.better, 0) + '% closer for bear markets than the average length alone. The wide range was meant to hold the real end in 80 of 100 cases; it did in ' + num(b.all.wide, 0) + ' for bull markets and ' + num(r.all.wide, 0) + ' for bear markets. For the S&P 500’s bull markets it was too short: only ' + num(b.spx.wide, 0) + ' of 100, and in ' + num(b.spx.longer, 0) + ' of 100 they went on for longer.';
    age(); cal();
    var N = { spx: 'S&P 500', stocks: 'All stock markets', other: 'Bonds, commodities, currencies, crypto', all: 'All markets', before: 'All, before 2005', since: 'All, since 2005' };
    $('mc-tests').innerHTML = '<table class="mc-t"><thead><tr><th class="l">Tested on</th><th class="l">Cycle</th><th>Months</th><th>Cycles</th><th>End inside the middle half (aim 50)</th><th>End inside the wide range (aim 80)</th><th>Ended later than said</th><th>Ended sooner</th><th>Closer than average length alone</th></tr></thead><tbody>' + ['spx', 'all', 'stocks', 'other', 'before', 'since'].map(function (k) {
      return [['bull', b[k]], ['bear', r[k]]].map(function (z) { var g = z[1]; return !g ? '' : '<tr' + (k === 'spx' ? ' class="bench"' : '') + '><th class="l">' + esc(N[k]) + '</th><td class="l">' + mark(z[0] === 'bull') + '</td><td>' + num(g.n, 0) + '</td><td>' + g.phases + '</td><td>' + num(g.half, 0) + '%</td><td>' + num(g.wide, 0) + '%</td><td>' + num(g.longer, 0) + '%</td><td>' + num(g.shorter, 0) + '%</td><td>' + pc(g.better, 0) + '</td></tr>'; }).join('');
    }).join('') + '</tbody></table>';
  }
  function age() {
    chips('mc-agek', [['bull', '▲ Bull markets'], ['bear', '▼ Bear markets']], S.agek, function (k) { S.agek = k; age(); });
    var A = S.d.age[S.agek], G = [['spx', 'S&P 500', INK], ['stocks', 'All stock markets', S.agek === 'bull' ? UP : DN], ['other', 'All other markets', '#7c9cff']], b = box('mc-age', 270), W = b[1], L = 8, Z = 44, T = 30, B = 40, g = '', n = A.spx.length, w = (W - L - Z) / n, Y = function (v) { return T + (270 - T - B) * (1 - v / 100); };
    ticks(0, 100, 4).forEach(function (v) { g += hl(Y(v), L, W - Z, v ? 'g' : 'z') + txt(W - Z + 5, Y(v) + 4, num(v, 0) + '%'); });
    G.forEach(function (k, i) { var x = L + 6 + i * (W < 520 ? 102 : 160); g += rect(x, 8, 10, 10, k[2], ' rx="2"') + txt(x + 14, 17, W < 520 ? ['S&P 500', 'Stocks', 'Others'][i] : k[1], ' class="t"'); });
    for (var i = 0; i < n; i++) {
      var a = A.spx[i]; g += txt(L + (i + 0.5) * w, 270 - 22, a.to ? a.from + '–' + a.to : a.from + '+', ' text-anchor="middle"');
      G.forEach(function (k, j) { var r = A[k[0]][i], x = L + i * w + w * 0.12 + j * w * 0.26; if (r && ok(r.chance)) g += rect(x, Y(r.chance), w * 0.23, Y(0) - Y(r.chance), k[2], ' rx="2"' + (r.ends < 5 ? ' fill-opacity=".4"' : '') + tipAttr('<b>' + k[1] + '</b>, ' + (r.to ? r.from + ' to ' + r.to : r.from + ' and more') + ' years old<br>' + num(r.chance, 0) + '% end within 12 months<br>' + r.ends + ' ended in ' + num(r.years, 0) + ' years lived at that age')); });
    }
    b[0].innerHTML = g + txt((W - Z) / 2, 270 - 6, 'age in years', ' text-anchor="middle"');
    $('mc-age-note').textContent = S.agek === 'bull' ? 'If old bull markets died of age, the bars would climb to the right. They don’t. Pale bars rest on fewer than five ends.' : 'Stock bear markets are short at any age: most end within a year. Those of currencies and commodities can run for years. Pale bars rest on fewer than five ends.';
  }
  function cal() {
    var b = box('mc-cal', 270), W = b[1], L = 8, Z = 44, T = 12, B = 40, g = '', X = function (v) { return L + (W - L - Z) * v / 100; }, Y = function (v) { return T + (270 - T - B) * (1 - v / 100); };
    ticks(0, 100, 4).forEach(function (v) { g += hl(Y(v), L, W - Z) + txt(W - Z + 5, Y(v) + 4, num(v, 0) + '%') + vl(X(v), T, 270 - B) + txt(X(v), 270 - 22, num(v, 0) + '%', ' text-anchor="' + (v ? 'middle' : 'start') + '"'); });
    g += '<line x1="' + f1(X(0)) + '" y1="' + f1(Y(0)) + '" x2="' + f1(X(100)) + '" y2="' + f1(Y(100)) + '" class="z" stroke-dasharray="4 4"/>' + txt((W - Z) / 2, 270 - 6, 'chance said', ' text-anchor="middle"') + txt(L + 6, T + 12, 'share that did end', ' class="t"');
    [['bull', UP], ['bear', DN]].forEach(function (k) { S.d.said_year[k[0]].forEach(function (r) { g += '<circle cx="' + f1(X(r[0])) + '" cy="' + f1(Y(r[1])) + '" r="' + f1(3.5 + Math.sqrt(r[2]) / 9) + '" fill="' + k[1] + '" fill-opacity=".8" stroke="' + BG + '" stroke-width="2"' + tipAttr('<b>' + k[0] + ' markets</b><br>said ' + num(r[0], 0) + '%, it was ' + num(r[1], 0) + '%<br>' + num(r[2], 0) + ' months') + '/>'; }); });
    b[0].innerHTML = g;
    var h = S.d.said_year.bull, z = h[h.length - 1], y = h[h.length - 3];
    $('mc-cal-note').textContent = 'On the dashed line the chances were right. For bull markets the high ones were too gloomy: when it said ' + num(y[0], 0) + '%, ' + num(y[1], 0) + '% ended; when it said ' + num(z[0], 0) + '%, ' + num(z[1], 0) + '% did.';
  }
  function said() {
    var o = S.one, x = row(o.id), A = o.said, b = box('mc-said', 280), W = b[1], L = 8, Z = 52, T = 14, B = 24, g = '';
    $('mc-said-sub').textContent = x.name + ', every thirty days since it had three finished cycles of a kind';
    if (!A.length) { b[0].innerHTML = txt(12, 40, 'Too few finished cycles to test'); return; }
    var t0 = ms(A[0][0]), t1 = ms(o.asof), hi = 0; A.forEach(function (r) { hi = Math.max(hi, r[7] || 0, r[6]); }); hi = Math.sqrt(hi * 1.03);
    var X = function (d) { return L + (W - L - Z) * (ms(d) - t0) / (t1 - t0); }, Y = function (v) { return T + (280 - T - B) * (1 - Math.sqrt(Math.max(0, v)) / hi); }, w = Math.max(1.2, (W - L - Z) / ((t1 - t0) / DAY / 30));
    [0, 182, 365, 1096, 1826, 3652, 7305].forEach(function (v) { if (v <= hi * hi) g += hl(Y(v), L, W - Z, v ? 'g' : 'z') + txt(W - Z + 5, Y(v) + 4, v < 300 ? (v ? '6 mo' : '0') : num(v / 365.25, 0) + ' yr'); });
    years(t0, t1, W - L - Z).forEach(function (q) { g += txt(X(q + '-01-01'), 280 - 7, q, ' text-anchor="middle"'); });
    A.forEach(function (r) { g += rect(X(r[0]) - w / 2, Y(r[6]), w, Y(r[2]) - Y(r[6]), NIGHT, tipAttr('<b>' + day(r[0]) + '</b>, ' + (r[1] ? 'bull' : 'bear') + ' market<br>said: ' + dur(r[2]) + ' to ' + dur(r[6]) + ', middle ' + dur(r[4]) + '<br>really left: ' + (r[7] == null ? 'not known yet' : dur(r[7])))); });
    var p = '', last = null; A.forEach(function (r) { if (r[7] == null) return; p += (last && ms(r[0]) - ms(last[0]) < 32 * DAY && last[1] === r[1] ? 'L' : 'M') + f1(X(r[0])) + ' ' + f1(Y(r[7])); last = r; });
    b[0].innerHTML = g + '<path d="' + p + '" fill="none" stroke="' + INK + '" stroke-width="1.8" stroke-linecap="round" pointer-events="none"/>';
  }

  /* ---------- acting on it ---------- */
  function follow() {
    var F = S.d.follow, a = F[0], z = F[1];
    chips('mc-followp', F.map(function (f, i) { return [String(i), f.from.slice(0, 4) + ' to ' + (i ? 'today' : '2010')]; }), String(S.fol), function (k) { S.fol = +k; follow(); });
    $('mc-follow-words').textContent = 'It cut the worst fall in most markets, and it cost return since 2011. From 1996 to 2010 it beat holding in ' + a.beat + ' of ' + a.n + ' markets, since 2011 in ' + z.beat + ' of ' + z.n + '; its worst fall was smaller in ' + a.shallower + ' and ' + z.shallower + '. So a confirmed turn is a tool against deep falls, not a way to earn more. Bought and sold one close after the news, 0.05% a trade, nothing earned on cash.';
    var f = F[S.fol], R = f.rows.slice(), s = R.filter(function (r) { return r[0] === 'SPX'; }); R = s.concat(R.filter(function (r) { return r[0] !== 'SPX'; }).sort(function (p, q) { return q[1] - p[1]; }));
    $('mc-follow').innerHTML = '<table class="mc-t"><thead><tr><th class="l">Market</th><th>With the turns, a year</th><th>Holding, a year</th><th>Difference</th><th>Worst fall with the turns</th><th>Worst fall holding</th></tr></thead><tbody>' + R.map(function (r) {
      return '<tr class="pick' + (r[0] === 'SPX' ? ' bench' : '') + '" data-id="' + r[0] + '"><th class="l">' + esc(row(r[0]).name) + '</th><td>' + pc(r[1]) + '</td><td>' + pc(r[3]) + '</td><td class="' + (r[1] >= r[3] ? 'bull' : 'bear') + '">' + pc(r[1] - r[3]).replace('%', '') + '</td><td>' + pc(r[2], 0) + '</td><td>' + pc(r[4], 0) + '</td></tr>';
    }).join('') + '</tbody></table>';
    $('mc-follow').onclick = function (e) { var t = near(e, '[data-id]'); if (t) open(t.getAttribute('data-id'), 1); };
  }

  function method() {
    var d = S.d, by = {};
    d.rows.forEach(function (x) { (by[x.fall] = by[x.fall] || []).push(x.name); });
    $('mc-method').innerHTML = '<ul>' + [
      'A bear market is a fall of 20% or more from the highest close, and it began on the day of that high. A bull market is the rise that undoes such a fall, 25% from the lowest close, and it began on the day of that low. This gives the usual list for the S&P 500.',
      'Other markets swing more or less than stocks, so their line is the move that is as large for them: ' + Object.keys(by).filter(function (k) { return +k !== 20; }).map(function (k) { return k + '% for ' + by[k].join(', '); }).join('; ') + '. About 1.2 times the normal yearly swing, set once and never tuned.',
      'The chance that a turn is already in is counted from ' + num(d.pulls.bull[1] + d.pulls.bear[1], 0) + ' past moves against a cycle in all markets: how many that went this far ended it.',
      'If the turn is not in, the time left is drawn from the average length of that market’s own past cycles, pulled a little toward markets of its kind, without counting its age, because age did not help in the test. Every market says how many cycles of its own it rests on; under three it leans on its kind.',
      'Markets move together: the 2008 and 2020 lows appear in dozens of rows. So the counts look firmer than they are.',
      'Stock indexes and currencies are prices without dividends or interest; bond, real estate and sector lines include them. What each line is stands beside its name when you open it.',
      'Company bond indexes are monthly before 1987 (investment grade) and 1997 (high yield), silver before late 1983: those early turns are known to the month. Bitcoin’s first years were thin markets. House prices are not here, because they come monthly and months late.',
      'Every call made from now on is stored each day, so the page’s own record can be checked later.'
    ].concat(Object.keys(d.notes || {}).length ? ['Today: ' + Object.keys(d.notes).map(function (k) { return k + ' ' + d.notes[k]; }).join('; ') + '.'] : []).concat(['Sources: ' + d.sources.join('; ') + '.']).map(function (s) { return '<li>' + esc(s) + '</li>'; }).join('') + '</ul>';
  }

  /* ---------- plumbing ---------- */
  function tip(e) {
    var t = $('mc-tip'), m = near(e, '[data-tip]');
    if (!m) { t.hidden = true; return; }
    t.innerHTML = m.getAttribute('data-tip'); t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > window.innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function safe(list) { list.forEach(function (f) { try { f(); } catch (e) { if (window.console) console.error('market-cycle', f.name, e); window.__mcErr = (window.__mcErr || []).concat(f.name + ': ' + e.message); } }); }
  function draw() { safe([now, ahead, map, turns, test, follow, method]); if (S.one) safe([one, said]); }
  function go() {
    fetch('/data/market-cycle.json', { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).then(function (d) {
      S.d = d;
      $('mc-pick').innerHTML = d.groups.map(function (g) { return '<optgroup label="' + esc(g) + '">' + d.rows.filter(function (x) { return x.group === g; }).map(function (x) { return '<option value="' + x.id + '">' + esc(x.name) + '</option>'; }).join('') + '</optgroup>'; }).join('');
      $('mc-pick').onchange = function () { open($('mc-pick').value); };
      draw();
      var h = (location.hash || '').slice(1), m = /^m=([A-Z0-9]+)$/.exec(h);
      open(m && row(m[1]) ? m[1] : 'SPX', m ? 1 : 0);
      document.documentElement.setAttribute('data-mc-ready', '1');
      if (!m && h && $(h) && $(h).scrollIntoView) $(h).scrollIntoView();
    }).catch(function (e) { $('mc-status').textContent = 'The document could not be read (' + e.message + '). Try again in a minute.'; });
    document.addEventListener('pointermove', tip); document.addEventListener('pointerdown', tip);
    var t; window.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.d) draw(); }, 200); });
  }
  window.JHMarketCycle = { state: S, draw: draw, open: open, dur: dur, left: left };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', go); else go();
})();
