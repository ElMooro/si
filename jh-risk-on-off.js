/* jh-risk-on-off.js 2.0.0 jh-reskin-skip — risk-on-off.html. Reads data/risk-on-off.json (justhodl-risk-on-off), its daily history, one document a metric, and
   the other engines' readings from data/regime-verdict.json. Green ▲ risk on, orange ▼ risk off. What each metric did in the crises of 1998, 2008 and 2020 comes
   with the document; every ticker of his own risk on, risk off lists is read from data/risk-on-off/lists.json (scripts/risk_lists, once a week). */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var UP = '#1fa971', DN = '#e76624', GREY = '#566072', INK = '#e8ebf1', BLUE = '#7c9cff', BG = '#0b0c0f';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], DAY = 864e5;
  var S = { d: null, h: null, rv: null, id: 'spx', grp: 'all', oner: '2016', pastr: '1996', pastv: 'score', assetp: 'late', asseto: 'on', got: {}, cr: 'v', li: 'on', lr: 'all', lall: false, lists: null };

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
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="ro-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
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

  function met(id) { return S.d.metrics.filter(function (m) { return m.id === id; })[0]; }
  function col(v) { return v > 0 ? UP : v < 0 ? DN : GREY; }
  function says(v) { return v > 0 ? '<span class="on1">▲ risk on</span>' : v < 0 ? '<span class="off1">▼ risk off</span>' : '<span class="mut">on its line</span>'; }
  function call(on) { return on ? '<span class="on1">▲ on</span>' : '<span class="off1">▼ off</span>'; }
  function plus(v, n) { return !ok(v) ? '–' : (v >= 0.5 * Math.pow(10, -n) ? '+' : '') + num(v, n); }
  /* a metric's number the way people read it */
  function val(v, u) {
    if (!ok(v)) return '–';
    return u === 'px' ? px(v) : u === 'pct' ? num(v, 2) + '%' : u === 'pts' ? num(v, Math.abs(v) < 5 ? 2 : 1) : u === 'pts3' ? num(v, 3) : u === 'x' ? num(v, 2) : u === 'of4' ? num(v, 0) + ' of 4' : u === 'of2' ? num(v, 0) + ' of 2' : u === 'bn' ? (v < 0 ? '−$' : '$') + num(Math.abs(v), 0) + 'B' : '–';
  }
  function dist(m) { var g = m.gap, u = m.unit; return u === 'px' || u === 'ratio' ? pc(g, 1) : u === 'pct' ? plus(g, 2) + ' pts' : u === 'bn' ? plus(g, 0) + 'B' : u === 'of4' || u === 'of2' ? plus(g, 0) : plus(g, u === 'pts3' ? 3 : Math.abs(g) < 5 ? 2 : 1); }
  function yearChg(m) { return m.unit === 'px' || m.unit === 'ratio' ? pc(m.year, 1) : m.unit === 'pct' ? plus(m.year, 2) + ' pts' : m.unit === 'bn' ? plus(m.year, 0) + 'B' : plus(m.year, m.unit === 'pts3' ? 3 : m.unit === 'of4' || m.unit === 'of2' ? 0 : 2); }
  function lineSay(m) { return m.unit === 'ratio' ? m.line_words : m.unit === 'px' || /average|three months ago/.test(m.line_words) ? m.line_words + ', ' + val(m.line, m.unit) : m.line_words; }
  function falls(r) { return r ? num(r.fall_on, 0) + '% / ' + num(r.fall_off, 0) + '%' : '–'; }
  /* what has to happen before this metric changes sides */
  function must(m) {
    var on = m.vote > 0, down = (m.side === 'above') === on, u = m.unit;
    if (m.vote === 0) return 'sits on its line: the next move decides';
    if (u === 'px') return 'a close ' + (down ? 'below ' : 'above ') + px(m.line) + ', ' + num(Math.abs(100 * (m.line / m.value - 1)), 1) + '% ' + (down ? 'lower' : 'higher');
    if (u === 'ratio') return 'has to ' + (down ? 'lose ' : 'gain ') + num(Math.abs(100 * (m.line / m.value - 1)), 1) + '% to reach ' + m.line_words;
    if (u === 'of4') return down ? 'two of the four or fewer above' : 'three of the four above, now ' + num(m.value, 0);
    if (u === 'of2') return on ? 'when both rise' : 'when one of the two stops rising';
    return (down ? 'below ' : 'above ') + val(m.line, u) + ', now ' + val(m.value, u);
  }

  /* ---------- today ---------- */
  function now() {
    var d = S.d, c = d.call, on = c.state === 'on', L = d.record.late, v = d.metrics.filter(function (m) { return m.votes; }), w = $('ro-now'), n = c.more;
    var even = c.of - c.on - c.off, was = c.week_ago, t = [];
    $('ro-status').textContent = 'Closes of ' + day(d.as_of) + ' · ' + v.length + ' metrics vote, ' + (d.metrics.length - v.length) + ' more are watched · updated every morning' + ((d.missing || []).length ? ' · missing today: ' + d.missing.join(', ') : '');
    w.className = on ? 'on' : 'off';
    var how = c.strength === 'weak' ? (on ? 'It is a weak one: the votes no longer clearly back it, but not enough have turned to end it.' : 'It is a weak one: the votes no longer clearly back it, but not enough have come back to end it.') : c.strength === 'strong' ? 'It is a strong one: at least four in five votes agree.' : 'It is a clear one: about two thirds of the votes or more agree.';
    w.innerHTML = '<div class="ro-call"><b class="st ' + (on ? 'on1">▲ RISK ON' : 'off1">▼ RISK OFF') + '</b><span>since ' + day(c.since) + ', ' + c.sessions + ' trading days</span></div>' +
      '<p class="big">' + c.on + ' of ' + c.of + ' metrics say risk on, ' + c.off + ' say risk off' + (even ? ' and ' + even + ' ' + (even === 1 ? 'sits' : 'sit') + ' on its line' : '') + '.</p>' +
      '<p>' + how + ' It turns ' + (on ? 'off' : 'on') + ' when ' + n + ' more ' + (n === 1 ? 'metric changes' : 'metrics change') + ' sides.</p>' +
      '<p>' + (on ? 'Since 2011, a fall of 7% in the S&amp;P 500 came within three months after ' + num(L.fall_on, 0) + ' of 100 weeks like this one, against ' + num(L.fall_off, 0) + ' of 100 when the call was off.' : 'Since 2011, a fall of 7% in the S&amp;P 500 came within three months after ' + num(L.fall_off, 0) + ' of 100 weeks like this one, against ' + num(L.fall_on, 0) + ' of 100 when the call was on.') + ' ' + trust(d) + '</p>' +
      (d.record.crisis ? '<p>' + inCrises(d.record.crisis) + ' <a href="#s-crises">See each metric in each crisis</a></p>' : '');
    cells(v, c);
    t.push(['Votes for risk on', c.on + ' of ' + c.of, 'A week ago ' + was.on + ', a month ago ' + c.month_ago.on + ', a year ago ' + c.year_ago.on + ', when the call was ' + c.year_ago.state + '.']);
    t.push(['Needed to turn it ' + (on ? 'off' : 'on'), n + ' more', 'The call turns on when about ' + c.need_on + ' of ' + c.of + ' agree and off when about ' + c.need_off + ' or fewer still say on. In between it stays.']);
    t.push(['S&P 500 since the call', pc(c.spx), 'From ' + day(c.since) + ' to ' + day(d.as_of) + ', now ' + px(c.spx_px) + '.']);
    t.push(['Changed sides last session', d.changed.length ? String(d.changed.length) : 'none', d.changed.length ? d.changed.map(function (x) { return met(x.id).name + (x.to > 0 ? ' ▲' : x.to < 0 ? ' ▼' : ' on its line'); }).join('; ') + '.' : 'Every metric says what it said the day before.']);
    t.push(['Risk on share of time', num(L.on, 0) + '%', 'of weeks since 2011, and ' + num(d.record.early.on, 0) + '% from 1996 to 2010. The call has changed ' + (d.spells.length - 1) + ' times since 1996.']);
    $('ro-tiles').innerHTML = t.map(function (z) { return '<div class="ro-tile"><i>' + esc(z[0]) + '</i><b>' + esc(z[1]) + '</b><small>' + esc(z[2]) + '</small></div>'; }).join('');
  }
  function inCrises(c) {
    var K = [['c98', '1998'], ['c08', '2008'], ['c20', '2020']], y = K.filter(function (k) { return c[k[0]].s === 'held'; }).map(function (k) { return k[1]; }), n = K.filter(function (k) { return c[k[0]].s !== 'held'; }).map(function (k) { return k[1]; }), and = function (a) { return a.length > 1 ? a.slice(0, -1).join(', ') + ' and ' + a[a.length - 1] : a[0]; };
    return (y.length ? 'It was risk off in the falls of ' + and(y) : 'It missed the falls of ' + and(n)) + (y.length && n.length ? ' and missed ' + and(n) : '') + (c.repo.s === 'off' && y.length ? ', and in the repo crunch of September 2019.' : '.');
  }
  /* how far the record since 2011 can be trusted, in one sentence; the bar of 5 in 100 was set before the results were seen */
  function trust(d) {
    var l = d.record.late, q = l.no_covid || {}, a = l.luck, b = q.luck, both = ok(a) && ok(b) && a <= 5 && b <= 5, one = ok(b) && b <= 5 || ok(a) && a <= 5;
    return (both ? 'That is better than luck: chance alone does as well in ' : one ? 'That is a good lean, short of proof: chance alone does as well in ' : 'That is a leaning, not proof: chance alone does as well in ') + num(a, 0) + ' of 100 tries' + (ok(b) ? ', and in ' + num(b, 0) + ' of 100 when the Covid months are left out.' : '.');
  }
  /* one cell a vote, from the firmest risk on to the firmest risk off; the call turns where the green has to reach */
  function cells(v, c) {
    var A = v.slice().sort(function (a, b) { return b.vote * (b.moves || 0) - a.vote * (a.moves || 0) || b.vote - a.vote; }), b = box('ro-cells', 74), W = b[1], n = A.length, w = (W - 16) / n, g = '';
    A.forEach(function (m, i) { g += '<g data-id="' + m.id + '"' + tipAttr('<b>' + esc(m.name) + '</b><br>' + (m.vote > 0 ? '▲ risk on' : m.vote < 0 ? '▼ risk off' : 'on its line') + ' since ' + day(m.since) + '<br>changes sides: ' + esc(must(m))) + '>' + rect(8 + i * w + 1, 26, w - 2, 26, col(m.vote), ' rx="3"') + (w > 15 ? '<text x="' + f1(8 + (i + 0.5) * w) + '" y="43" text-anchor="middle" style="fill:#000;font-weight:700" pointer-events="none">' + (m.vote > 0 ? '▲' : m.vote < 0 ? '▼' : '=') + '</text>' : '') + '</g>'; });
    [[c.need_on, (W < 620 ? 'on: ' : 'turns on: ') + c.need_on, 'end'], [c.need_off, (W < 620 ? 'off: ' : 'turns off: ') + c.need_off, 'start']].forEach(function (z) { var x = 8 + z[0] * w; g += vl(x, 18, 58, 'n') + txt(x + (z[2] === 'end' ? 4 : -4), 14, z[1], ' class="t" text-anchor="' + (z[2] === 'end' ? 'end' : 'start') + '"'); });
    b[0].innerHTML = g + txt(8, 68, c.on + ' say risk on') + txt(W - 8, 68, c.off + ' say risk off', ' text-anchor="end"');
    b[0].onclick = function (e) { var z = near(e, '[data-id]'); if (z) open(z.getAttribute('data-id'), 1); };
  }

  /* ---------- the crises ---------- */
  var KEYS = [['c98', '1998'], ['c08', '2008'], ['repo', 'Sep 2019'], ['c20', '2020']];
  function held(c) { return !c || c.s === 'late' || c.s === 'none' ? '<span class="mut">starts too late</span>' : c.s === 'held' ? '<span class="ok1">✓ held up</span><small>off ' + num(c.stay, 0) + '%</small>' : c.s === 'failed' ? '<span class="bad1">✗ failed</span><small>' + (c.half ? 'off only ' + num(c.stay, 0) + '%' : 'still on half-way') + '</small>' : says(c.s === 'off' ? -1 : 1); }
  function luckTd(v) { return '<td>' + (ok(v) ? num(v, v < 10 && v > 0 ? 1 : 0) + ' of 100' : '–') + '</td>'; }
  function panels() {
    var d = S.d, H = S.h, el = $('ro-panels'), C = (d.crises || []).slice().sort(function (x, y) { return x.from < y.from ? -1 : 1; }); if (!H) { el.innerHTML = ''; return; }
    var two = (el.clientWidth || 1000) >= 760, W = Math.max(290, Math.floor((el.clientWidth || 1000) / (two ? 2 : 1)) - (two ? 7 : 2)), R = d.record.crisis || {}, hgt = 190, L = 6, Z = 46, T = 10, B = 20;
    el.innerHTML = C.map(function (c) {
      var a = lower(H.d, c.from), e = lower(H.d, c.to), i0 = Math.max(0, a - 45), i1 = Math.min(H.d.length - 1, e + 45), n = i1 - i0, base = H.spx[a], q = R[c.id] || {}, lo = Infinity, hi = 0, g = '', i, r0;
      if (a < 0 || e < 0 || n < 5) return '';
      for (i = i0; i <= i1; i++) { var v = 100 * H.spx[i] / base; lo = Math.min(lo, v); hi = Math.max(hi, v); }
      var X = function (k) { return L + (W - L - Z) * (k - i0) / n; }, Y = function (v) { return T + (hgt - T - B) * (1 - (v - lo + 1) / (hi - lo + 2)); };
      for (i = i0, r0 = i0; i <= i1 + 1; i++) if (i > i1 || H.on[i] !== H.on[r0]) { if (!H.on[r0]) g += '<rect x="' + f1(X(r0)) + '" y="' + T + '" width="' + f1(Math.max(1, X(Math.min(i, i1)) - X(r0))) + '" height="' + (hgt - T - B) + '" fill="' + DN + '" fill-opacity=".28"/>'; r0 = i; }
      ticks(lo, hi, 4).forEach(function (v) { g += hl(Y(v), L, W - Z) + txt(W - Z + 5, Y(v) + 4, num(v, 0)); });
      g += vl(X(a), T, hgt - B, 'z') + vl(X(e), T, hgt - B, 'z') + txt(X(a), hgt - 6, day(H.d[a]), ' text-anchor="' + (X(a) < 50 ? 'start' : 'middle') + '"') + (X(e) - X(a) > 96 ? txt(X(e), hgt - 6, day(H.d[e]), ' text-anchor="middle"') : '');
      var p = ''; for (i = i0; i <= i1; i++) p += (i > i0 ? 'L' : 'M') + f1(X(i)) + ' ' + f1(Y(100 * H.spx[i] / base));
      g += '<path d="' + p + '" fill="none" stroke="' + INK + '" stroke-width="1.8" stroke-linejoin="round"/>';
      var Q = []; for (i = i0; i <= i1; i++) Q.push([H.d[i], i]);
      g += hover(Q, function (x) { return X(lower(H.d, x)); }, T, hgt - B, W - Z, function (r) { return '<b>' + day(r[0]) + '</b><br>S&amp;P 500 ' + pc(100 * H.spx[r[1]] / base - 100) + ' from the first day<br>' + (H.on[r[1]] ? '▲ risk on' : '▼ risk off'); });
      var say = c.id === 'repo' ? (q.s === 'off' ? 'The call was risk off.' : 'The call was risk on. Stocks hardly fell, so this one decides nothing.') : q.s === 'held' ? (q.off_from === 0 ? 'The call was already risk off when the fall began.' : 'The call turned risk off ' + num(q.off_from, 0) + ' trading days after the top and stayed off.') : q.s === 'failed' ? 'The call failed here.' : 'No call yet.';
      return '<div class="ro-panel"><h3>' + esc(c.name) + ' <span>' + esc(c.what) + (ok(c.fall) ? ', S&P 500 ' + pc(c.fall, 0) : '') + '</span></h3><svg class="ro-svg" viewBox="0 0 ' + W + ' ' + hgt + '" style="height:' + hgt + 'px" role="img" aria-label="' + esc('S&P 500 and the call in ' + c.name) + '">' + g + '</svg><p class="ro-note">' + esc(say) + '</p></div>';
    }).join('');
  }
  function crises() {
    var d = S.d, M = d.metrics.filter(function (m) { return m.crisis; }), V = M.filter(function (m) { return m.votes; }), all3 = function (m) { return m.crisis.all3; }, late = function (m) { return m.crisis.late.indexOf('1998') >= 0; };
    var A = M.filter(all3).length, Lt = M.filter(late).length, h = d.record.honest || {};
    $('ro-crises-sub').textContent = A + ' of ' + M.length + ' metrics held up in all three, ' + Lt + ' start too late for 1998, ' + (M.length - A - Lt) + ' failed at least one';
    $('ro-crises-words').textContent = 'A metric held up if it said risk off when half of the fall was behind the S&P 500 and stayed off for at least two thirds of what was left. All ' + V.length + ' that vote did so in 1998, in 2008 and in the Covid crash. One that started after 1998 is never counted as a pass. The repo crunch of September 2019 is shown beside them and decides nothing, because stocks hardly fell.';
    panels();
    var F = { v: function (m) { return m.votes; }, a: all3, f: function (m) { return !all3(m) && !late(m); }, l: late, all: function () { return true; } };
    chips('ro-cr', [['v', 'They vote'], ['a', 'Held up in all three'], ['f', 'Failed one or more'], ['l', 'Start too late'], ['all', 'All']], S.cr, function (k) { S.cr = k; crises(); });
    var rk = function (m) { return (m.votes ? 0 : 1000) + 200 * (3 - m.crisis.held) + (ok(m.crisis.luck) ? m.crisis.luck : 101); };
    var row = function (name, sub, c, al, tag, cls, id) { return '<tr class="' + cls + '"' + (id ? ' data-id="' + id + '"' : '') + '><th class="l">' + esc(name) + (sub ? '<small>' + esc(sub) + '</small>' : '') + '</th>' + KEYS.map(function (k) { return '<td class="l">' + held(c[k[0]]) + '</td>'; }).join('') + luckTd(c.luck) + '<td>' + (al && ok(al.a_year) ? num(al.a_year, 1) : '–') + '</td><td class="l">' + tag + '</td></tr>'; };
    var spx = met('spx'), b = d.record.before, top = (spx && spx.crisis ? row(spx.name, 'above its 200-day average', spx.crisis, spx.alarms, '<span class="mut">no</span>', 'pick bench', 'spx') : '') + (d.record.crisis ? row('The call', V.length + ' votes', d.record.crisis, d.record.alarms, '', 'sum') : '') + (b && b.crisis ? row('The call until Jan 1, 2027', b.votes + ' votes', b.crisis, b.alarms, '', 'sum') : '');
    $('ro-crises').innerHTML = '<table class="ro-t"><thead><tr><th class="l">Metric</th><th class="l">1998</th><th class="l">2008</th><th class="l">Sep 2019, repo</th><th class="l">2020, Covid</th><th>By luck</th><th>False alarms a year</th><th class="l">Votes</th></tr></thead><tbody>' + top +
      M.filter(function (m) { return m.id !== 'spx' && F[S.cr](m); }).sort(function (x, y) { return rk(x) - rk(y); }).map(function (m) { return row(m.name, m.group + (m.his ? ', from your lists' : '') + (m.why ? '. ' + m.why : ''), m.crisis, m.alarms, m.votes ? '<span class="ok1">✓</span>' : '<span class="mut">no</span>', 'pick' + (m.votes ? '' : ' nov'), m.id); }).join('') + '</tbody></table>';
    $('ro-crises').onclick = pickRow;
    $('ro-crises-honest').textContent = h.both ? 'How much does surviving a crisis say about the next one? Of the ' + h.both + ' metrics that held up in both 1998 and 2008, ' + h.both_2020 + ' held up again in 2020; of the other ' + h.rest + ', ' + h.rest_2020 + ' did (measured ' + day(h.measured) + ').' : '';
  }

  /* ---------- his own lists ---------- */
  function lists() {
    var L = S.lists, d = S.d; if (!L) return;
    var a = L.onoff, b = L.about, one = /^\d+$/.test(S.li) ? +S.li : -1, spx = met('spx');
    $('ro-lists-sub').textContent = L.lists.length + ' lists, ' + (a.of + b.of) + ' tickers, lists as saved on ' + day((L.captured || '').slice(0, 10)) + ', tested ' + day(L.as_of);
    $('ro-lists-words').textContent = 'Your ' + L.lists.filter(function (x) { return x.onoff; }).length + ' lists named risk on, risk off hold ' + a.of + ' tickers. ' + a.held + ' of them held up in 1998, 2008 and 2020, where luck alone would give about ' + num(a.lucky, 0) + '; ' + a.late98 + ' start too late for 1998 and ' + a.none + ' have no history to test. Your lists about risk appetite add ' + b.of + ' tickers, of which ' + b.held + ' held up (about ' + num(b.lucky, 0) + ' by luck). ' + d.metrics.filter(function (m) { return m.votes && m.his; }).length + ' of the votes above are tickers of yours.';
    $('ro-lists-tiles').innerHTML = L.lists.map(function (x, i) { return '<button type="button" class="ro-tile ro-list' + (i === one ? ' on' : '') + '" data-k="' + i + '" aria-pressed="' + (i === one) + '"><i>' + esc(x.n) + '</i><b>' + x.held + ' of ' + x.full + '</b><small>held up in all three. ' + x.of + ' tickers: ' + x.late98 + ' start too late for 1998' + (x.near ? ', ' + x.near + ' read from something similar' : '') + (x.none ? ', ' + x.none + ' can’t be tested' : '') + '.</small></button>'; }).join('');
    $('ro-lists-tiles').onclick = function (e) { var t = near(e, '[data-k]'); if (!t) return; var k = t.getAttribute('data-k'); S.li = k === S.li ? 'on' : k; S.lall = false; lists(); };
    chips('ro-li', [['on', 'Named risk on, risk off'], ['ab', 'About risk appetite'], ['both', 'All']], one >= 0 ? '' : S.li, function (k) { S.li = k; S.lall = false; lists(); });
    chips('ro-lr', [['all', 'Every ticker'], ['y', 'Held up in all three'], ['n', 'Failed one or more'], ['l', 'Start too late'], ['x', 'Can’t be tested']], S.lr, function (k) { S.lr = k; S.lall = false; lists(); });
    var on = {}; L.lists.forEach(function (x, i) { on[i] = x.onoff; });
    var R = L.rows.filter(function (r) { var h = r.l.some(function (i) { return on[i]; }), c = r.c || ''; return (one >= 0 ? r.l.indexOf(one) >= 0 : S.li === 'both' || (S.li === 'on') === h) && (S.lr === 'all' || (S.lr === 'x' ? !c : S.lr === 'y' ? c === 'yyy' && !r.near : S.lr === 'l' ? c[0] === 'l' : c && c[0] !== 'l' && c.indexOf('n') >= 0)); });
    var vote = {}; d.metrics.forEach(function (m) { if (m.votes && m.his) vote[m.his] = m.id; });
    var cell = function (c, st) { return c === 'y' ? '<span class="ok1">✓ held up</span>' : c === 'n' ? '<span class="bad1">✗ failed</span>' : '<span class="mut">too late</span>'; }, f2 = function (x) { return x ? num(x[0], 0) + '% / ' + num(x[1], 0) + '%' : '–'; };
    var q = spx && spx.crisis, bench = q ? '<tr class="bench pick" data-id="spx"><th class="l">S&amp;P 500<small>to compare</small></th><td class="l">' + [q.c98, q.c08].map(function (c) { return cell(c.s === 'held' ? 'y' : 'n'); }).join('</td><td class="l">') + '</td><td class="l">' + says(q.repo.s === 'off' ? -1 : 1) + '</td><td class="l">' + cell(q.c20.s === 'held' ? 'y' : 'n') + '</td>' + luckTd(q.luck) + '<td>' + falls(spx.record.early) + '</td><td>' + falls(spx.record.late) + '</td><td class="l">' + says(spx.vote) + '</td><td>' + day(spx.since) + '</td><td>' + spx.from.slice(0, 4) + '</td></tr>' : '';
    var cut = S.lall ? R.length : 60;
    $('ro-lists').innerHTML = '<table class="ro-t"><thead><tr><th class="l">Ticker</th><th class="l">1998</th><th class="l">2008</th><th class="l">Sep 2019, repo</th><th class="l">2020, Covid</th><th>By luck</th><th>Falls to 2010</th><th>Falls since 2011</th><th class="l">Says now</th><th>Since</th><th>Data from</th></tr></thead><tbody>' + bench + R.slice(0, cut).map(function (r) {
      var nm = '<th class="l">' + esc(r.n) + '<small>' + esc(r.s.length > 60 ? r.s.slice(0, 58) + '…' : r.s) + (r.src ? ' · ' + esc(r.src) : '') + (vote[r.s] ? ' · <span class="ok1">votes in the call</span>' : '') + (r.near ? ' · not counted: ' + esc(r.near) : '') + '</small></th>';
      if (!r.c) return '<tr class="nov">' + nm + '<td class="w" colspan="10">' + (r.no === 'way' ? 'Two prices with no common scale: a rise says nothing clear about risk.' : 'No history of it could be found, neither under this name nor under what it really is.') + '</td></tr>';
      return '<tr class="' + (vote[r.s] ? 'pick' : '') + (r.near ? ' nov' : '') + '"' + (vote[r.s] ? ' data-id="' + vote[r.s] + '"' : '') + '>' + nm + '<td class="l">' + cell(r.c[0]) + '</td><td class="l">' + cell(r.c[1]) + '</td><td class="l">' + (r.repo === 'none' ? '<span class="mut">too late</span>' : says(r.repo === 'off' ? -1 : 1)) + '</td><td class="l">' + cell(r.c[2]) + '</td>' + luckTd(r.luck) + '<td>' + f2(r.early) + '</td><td>' + f2(r.late) + '</td><td class="l">' + (r.now == null ? '<span class="mut">no new number</span>' : says(r.now)) + '</td><td>' + day(r.since) + '</td><td>' + r.from.slice(0, 4) + '</td></tr>';
    }).join('') + (R.length ? '' : '<tr><td class="l" colspan="11">None here.</td></tr>') + '</tbody></table>';
    $('ro-lists').onclick = pickRow;
    $('ro-lists-more').innerHTML = R.length > cut ? '<button type="button" class="ro-chip" data-k="1">Show all ' + R.length + '</button>' : '';
    $('ro-lists-more').onclick = function (e) { if (near(e, '[data-k]')) { S.lall = true; lists(); } };
  }

  /* ---------- what would flip it ---------- */
  function flip() {
    var d = S.d, c = d.call, on = c.state === 'on', A = (on ? c.to_off : c.to_on).map(met).slice(0, Math.max(8, c.near || 0)), Z = (on ? c.to_on : c.to_off).map(met).slice(0, 4), n = c.near || 99, k = A.slice(0, n), far = k.length ? Math.max.apply(null, k.map(function (m) { return m.moves; })) : 0;
    $('ro-flip-sub').textContent = 'nearest first, counted in each metric’s own usual daily moves';
    $('ro-flip-words').textContent = k.length < n ? 'Too few metrics stand near their lines to end this call soon.' : 'The ' + n + ' nearest are ' + k.map(function (m) { return m.name; }).join('; ') + '. If all of them changed sides and nothing else did, the call would turn risk ' + (on ? 'off' : 'on') + '. The furthest of them is ' + num(far, 1) + ' usual daily moves away' + (far < 3 ? ', so this could happen within days.' : '.');
    var top = Math.max(4, Math.min(14, far * 1.3));
    var line = function (m, i, back) { return '<tr class="pick" data-id="' + m.id + '"><th class="l">' + esc(m.name) + '<small>' + esc(m.group) + '</small></th><td class="l">' + says(m.vote) + '</td><td class="w">' + esc(must(m)) + '</td><td>' + num(m.moves, 1) + '</td><td class="l"><svg width="120" height="12" aria-hidden="true">' + rect(0, 3, Math.max(2, 116 * Math.min(1, m.moves / top)), 6, back ? GREY : i < n ? BLUE : '#39476e', ' rx="3"') + '</svg></td></tr>'; };
    $('ro-flip').innerHTML = '<table class="ro-t"><thead><tr><th class="l">Metric</th><th class="l">Says now</th><th class="l">Changes sides at</th><th>Usual daily moves away</th><th class="l"></th></tr></thead><tbody><tr class="grp"><th colspan="5">Would help turn it ' + (on ? 'off' : 'on') + '</th></tr>' + A.map(function (m, i) { return line(m, i); }).join('') +
      (Z.length ? '<tr class="grp"><th colspan="5">Would push it back the other way</th></tr>' + Z.map(function (m, i) { return line(m, i, 1); }).join('') : '') + '</tbody></table>';
    $('ro-flip').onclick = pickRow;
  }
  function pickRow(e) { var z = near(e, '[data-id]'); if (z) open(z.getAttribute('data-id'), 1); }

  /* ---------- the table of metrics ---------- */
  function spark(m) {
    var a = m.spark.filter(ok), lo = Math.min.apply(null, a), hi = Math.max.apply(null, a), n = m.spark.length, p = '', pen = 'M';
    m.spark.forEach(function (v, i) { if (!ok(v)) { pen = 'M'; return; } p += pen + f1(2 + 92 * i / (n - 1)) + ' ' + f1(20 - 17 * (v - lo) / ((hi - lo) || 1)); pen = 'L'; });
    return '<svg width="98" height="23" aria-hidden="true"><path d="' + p + '" fill="none" stroke="' + col(m.vote) + '" stroke-width="1.6" stroke-linejoin="round"/></svg>';
  }
  function marks(c) { return !c ? '–' : ['c98', 'c08', 'c20'].map(function (k) { var s = c[k].s; return s === 'held' ? '<span class="ok1">✓</span>' : s === 'failed' ? '<span class="bad1">✗</span>' : '<span class="mut">–</span>'; }).join(' '); }
  function votes() {
    var d = S.d;
    chips('ro-grp', [['all', 'All'], ['v', 'With a vote'], ['w', 'Only watched']].concat(d.groups.map(function (g) { return [g, g]; })), S.grp, function (k) { S.grp = k; votes(); });
    var body = d.groups.map(function (g) {
      var R = d.metrics.filter(function (m) { return m.group === g && (S.grp === 'all' || S.grp === g || (S.grp === 'v' && m.votes) || (S.grp === 'w' && !m.votes)); });
      if (!R.length) return '';
      var v = R.filter(function (m) { return m.votes; }), on = v.filter(function (m) { return m.vote > 0; }).length;
      return '<tr class="grp"><th colspan="11">' + esc(g) + (v.length ? ': ' + on + ' of ' + v.length + ' say risk on' : ': shown, no vote') + '</th></tr>' + R.map(function (m) {
        return '<tr class="pick' + (m.votes ? '' : ' nov') + (m.id === S.id ? ' sel' : '') + '" data-id="' + m.id + '"><th class="l">' + esc(m.name) + '<small>risk on ' + esc(m.side + ' ' + m.line_words) + (m.why ? '. No vote: ' + esc(m.why.charAt(0).toLowerCase() + m.why.slice(1)) : '') + '</small></th><td class="l">' + says(m.vote) + '</td><td>' + day(m.since) + '</td><td>' + (m.unit === 'ratio' ? '–' : val(m.value, m.unit) + '<small>line ' + val(m.line, m.unit) + '</small>') + '</td><td>' + dist(m) + '</td><td>' + yearChg(m) + '</td><td>' + (m.year_ago ? call(m.year_ago.vote > 0) : '–') + '</td><td class="l">' + marks(m.crisis) + '</td><td>' + falls(m.record.early) + '</td><td>' + falls(m.record.late) + '</td><td>' + spark(m) + '</td></tr>';
      }).join('');
    }).join('');
    $('ro-votes').innerHTML = '<table class="ro-t"><thead><tr><th class="l">Metric</th><th class="l">Says</th><th>Since</th><th>Now</th><th>From its line</th><th>Change on a year</th><th>A year ago</th><th class="l">1998, 2008, 2020</th><th>Falls to 2010</th><th>Falls since 2011</th><th>Last year</th></tr></thead><tbody>' + body + '</tbody></table>';
    $('ro-votes').onclick = pickRow;
  }

  /* ---------- one metric ---------- */
  function open(id, scroll) {
    var m = met(id); if (!m) return;
    S.id = id; $('ro-pick').value = id;
    var show = function (o) { if (S.id !== id) return; S.one = o; safe([one]); document.documentElement.setAttribute('data-ro-one', id); };
    if (S.got[id]) show(S.got[id]);
    else fetch('/data/risk-on-off/m/' + id + '.json', { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).then(function (o) { S.got[id] = o; show(o); }).catch(function (e) { $('ro-one-sub').textContent = 'could not be read (' + e.message + ')'; });
    if (scroll && $('s-one').scrollIntoView) $('s-one').scrollIntoView({ behavior: 'smooth' });
  }
  function from(k) { return k === '1996' ? '1996-01-01' : k + '-01-01'; }
  var SPAN = [['1996', '1996'], ['2007', '2007'], ['2016', '2016'], ['2024', '2024']];
  function one() {
    var o = S.one, m = met(o.id), ratio = o.unit === 'ratio';
    $('ro-one-sub').textContent = m.name + ': ' + (m.vote > 0 ? 'risk on' : m.vote < 0 ? 'risk off' : 'on its line') + ' since ' + day(m.since) + (m.votes ? '' : ', no vote') + (m.crisis ? ' · ' + (m.crisis.all3 ? 'held up in 1998, 2008 and 2020' : [['c98', '1998'], ['c08', '2008'], ['c20', '2020']].map(function (k) { var s = m.crisis[k[0]].s; return k[1] + (s === 'held' ? ' held up' : s === 'failed' ? ' failed' : ' too late'); }).join(', ')) : '') + ' · ' + m.source;
    chips('ro-oner', SPAN, S.oner, function (k) { S.oner = k; one(); });
    var all = o.rows.filter(function (r) { return ok(r[1]); }), R = all.filter(function (r) { return r[0] >= from(S.oner); });
    /* a ratio has no number of its own that means anything: it is drawn as a percentage of its line */
    var v = function (r) { return ratio ? (ok(r[2]) ? 100 * r[1] / r[2] : null) : r[1]; }, q = function (r) { return ratio ? (ok(r[2]) ? 100 : null) : r[2]; }, lab = function (x) { return ratio ? num(x, 0) : val(x, o.unit); };
    var a = []; R.forEach(function (r) { if (ok(v(r))) a.push(v(r)); if (ok(q(r))) a.push(q(r)); });
    if (R.length < 2 || !a.length) { box('ro-m', 80)[0].innerHTML = txt(12, 40, 'No history in these years'); box('ro-my', 60)[0].innerHTML = ''; return; }
    var b = box('ro-m', 300), W = b[1], L = 8, Z = 58, T = 14, B = 26, lo = Math.min.apply(null, a), hi = Math.max.apply(null, a), log = o.unit === 'px' && lo > 0 && hi / lo > 4, F = log ? Math.log : function (x) { return x; };
    var pad = (F(hi) - F(lo)) * 0.05 || 1, y0 = F(lo) - pad, y1 = F(hi) + pad, t0 = ms(R[0][0]), t1 = ms(R[R.length - 1][0]), X = function (d) { return L + (W - L - Z) * (ms(d) - t0) / ((t1 - t0) || 1); }, Y = function (x) { return T + (300 - T - B) * (1 - (F(x) - y0) / (y1 - y0)); }, g = '';
    /* the side it was on, as a band under the chart */
    var k = m.side === 'above' ? 1 : -1, i0 = 0, sd = function (r) { return !ok(r[2]) ? null : k * (r[1] - r[2]) > 0 ? 1 : k * (r[1] - r[2]) < 0 ? -1 : 0; };
    for (var i = 1; i <= R.length; i++) if (i === R.length || sd(R[i]) !== sd(R[i0])) { if (sd(R[i0]) !== null) g += rect(X(R[i0][0]), 300 - B - 7, X(R[Math.min(i, R.length - 1)][0]) - X(R[i0][0]), 7, col(sd(R[i0]))); i0 = i; }
    (log ? [1, 2, 5].reduce(function (s, f) { for (var e = -3; e < 7; e++) { var x = f * Math.pow(10, e); if (x >= lo && x <= hi) s.push(x); } return s; }, []) : ticks(lo, hi, 5)).forEach(function (x) { g += hl(Y(x), L, W - Z) + txt(W - Z + 5, Y(x) + 4, lab(x)); });
    years(t0, t1, W - L - Z).forEach(function (y) { g += txt(X(y + '-01-01'), 300 - 7, y, ' text-anchor="middle"'); });
    var path = function (f) { var p = '', pen = 'M'; R.forEach(function (r) { var x = f(r); if (!ok(x)) { pen = 'M'; return; } p += pen + f1(X(r[0])) + ' ' + f1(Y(x)); pen = 'L'; }); return p; };
    g += '<path d="' + path(q) + '" fill="none" stroke="' + BLUE + '" stroke-width="1.6"/><path d="' + path(v) + '" fill="none" stroke="' + INK + '" stroke-width="1.8" stroke-linejoin="round"/>';
    b[0].innerHTML = g + hover(R, X, T, 300 - B, W - Z, function (r) { return '<b>' + day(r[0]) + '</b><br>' + (ratio ? pc(v(r) - 100, 1) + ' from its line' : val(r[1], o.unit) + '<br>line ' + val(r[2], o.unit)) + '<br>' + (sd(r) > 0 ? '▲ risk on' : sd(r) < 0 ? '▼ risk off' : ''); });
    /* change on a year before: % for prices, points for the rest */
    var P = o.unit === 'px' || ratio, at = {}, ds = all.map(function (r) { return r[0]; }), C = R.map(function (r) { var w = iso(ms(r[0]) - 364 * DAY), i = lower(ds, w); return i >= 0 && ms(w) - ms(ds[i]) < 12 * DAY && all[i][1] ? [r[0], P ? 100 * (r[1] / all[i][1] - 1) : r[1] - all[i][1]] : null; }).filter(Boolean);
    bars('ro-my', C, X, W, L, Z, function (x) { return P ? pc(x, 0) : o.unit === 'pct' ? plus(x, 1) : plus(x, Math.abs(x) < 1 ? 2 : 1); }, k, t0, t1);
  }
  function lower(ds, w) { var a = 0, b = ds.length - 1, r = -1; while (a <= b) { var m = (a + b) >> 1; if (ds[m] <= w) { r = m; a = m + 1; } else b = m - 1; } return r; }
  /* thin columns to catch the pointer, at most 260 of them */
  function hover(R, X, T, bot, right, f) {
    var n = Math.min(260, R.length), g = '', st = R.length / n;
    for (var i = 0; i < n; i++) { var r = R[Math.floor(i * st)], x = X(r[0]), z = i + 1 < n ? X(R[Math.floor((i + 1) * st)][0]) : right; g += '<rect x="' + f1(x) + '" y="' + T + '" width="' + f1(Math.max(1, z - x)) + '" height="' + (bot - T) + '" fill="transparent"' + tipAttr(f(r)) + '/>'; }
    return g;
  }
  function bars(id, C, X, W, L, Z, lab, k) {
    var b = box(id, 150), T = 10, B = 10, a = C.map(function (r) { return r[1]; }), hi = Math.max.apply(null, a.concat(0)), lo = Math.min.apply(null, a.concat(0)), g = '';
    if (!C.length) { b[0].innerHTML = txt(12, 40, 'Less than a year of history'); return; }
    var Y = function (v) { return T + (150 - T - B) * (1 - (v - lo) / ((hi - lo) || 1)); }, w = Math.max(1, (X(C[C.length - 1][0]) - X(C[0][0])) / C.length);
    ticks(lo, hi, 3).forEach(function (v) { g += hl(Y(v), L, W - Z, Math.abs(v) < 1e-9 ? 'z' : 'g') + txt(W - Z + 5, Y(v) + 4, lab(v)); });
    var up = '', dn = '';
    C.forEach(function (r) { var p = 'M' + f1(X(r[0])) + ' ' + f1(Y(0)) + 'V' + f1(Y(r[1])); if (r[1] * k >= 0) up += p; else dn += p; });
    g += '<path d="' + up + '" stroke="' + UP + '" stroke-width="' + f1(w) + '" fill="none"/><path d="' + dn + '" stroke="' + DN + '" stroke-width="' + f1(w) + '" fill="none"/>';
    b[0].innerHTML = g + hover(C, X, T, 150 - B, W - Z, function (r) { return '<b>' + day(r[0]) + '</b><br>' + lab(r[1]) + ' on a year before'; });
  }

  /* ---------- the map of votes ---------- */
  function map() {
    var d = S.d, M = d.months, n = M.m.length, R = d.metrics.filter(function (m) { return m.votes; }), el = $('ro-map'), sm = (el.clientWidth || 1000) < 620, rh = sm ? 25 : 17, head = 30, h = head + R.length * rh + 26, b = box('ro-map', h), W = b[1], L = sm ? 8 : 330, Z = 8, w = (W - L - Z) / n, X = function (i) { return L + i * w; }, g = '';
    var strip = function (a, y, hh, c, name) {
      var i0 = 0, o = '';
      for (var i = 1; i <= n; i++) if (i === n || a[i] !== a[i0]) { if (a[i0] != null) o += rect(X(i0), y, X(i) - X(i0), hh, c(a[i0]), tipAttr('<b>' + esc(name) + '</b><br>' + mon(M.m[i0] + '-01') + (i - 1 > i0 ? ' to ' + mon(M.m[i - 1] + '-01') : '') + '<br>' + (a[i0] > 0 ? '▲ risk on' : a[i0] < 0 || a[i0] === 0 && name === 'The call' ? '▼ risk off' : 'on its line'))); i0 = i; }
      return o;
    };
    g += txt(8, sm ? 9 : 17, 'THE CALL', ' class="t"') + strip(M.on, sm ? 13 : 5, 14, function (v) { return v ? UP : DN; }, 'The call');
    R.forEach(function (m, j) { var y = head + j * rh; g += '<g data-id="' + m.id + '">' + txt(8, sm ? y + 10 : y + 12, m.name) + strip(m.months, sm ? y + 13 : y + 2, sm ? 9 : rh - 4, col, m.name) + '</g>'; });
    var step = Math.max(1, Math.ceil(46 / (w * 12))); step = step > 5 ? 10 : step > 2 ? 5 : step;
    M.m.forEach(function (q, i) { if (q.slice(5) === '01' && +q.slice(0, 4) % step === 0) g += vl(X(i), head - 6, h - 20) + txt(X(i), h - 7, q.slice(0, 4), ' text-anchor="' + (i ? 'middle' : 'start') + '"'); });
    b[0].innerHTML = g; b[0].onclick = pickRow;
  }

  /* ---------- every call ---------- */
  function past() {
    var d = S.d, H = S.h, sp = d.spells;
    chips('ro-pastr', SPAN, S.pastr, function (k) { S.pastr = k; past(); });
    chips('ro-pastv', [['score', 'Balance of votes'], ['year', 'Its change on a year']], S.pastv, function (k) { S.pastv = k; past(); });
    var off = sp.filter(function (x) { return !x.on && x.to; }), good = off.filter(function (x) { return x.spx > 0; }).length, bad = off.filter(function (x) { return x.worst <= -7; }).length;
    $('ro-past-sub').textContent = off.length + ' finished risk off spells: the S&P 500 fell 7% or more inside ' + bad + ', and stood higher at the end of ' + good;
    $('ro-spells').innerHTML = '<table class="ro-t"><thead><tr><th class="l">Call</th><th>From</th><th>To</th><th>Trading days</th><th>S&amp;P 500 during it</th><th>Lowest on the way</th><th>Highest on the way</th><th>3 months after the switch</th><th>6 months</th><th>12 months</th></tr></thead><tbody>' + sp.map(function (x) {
      var c = function (v) { return '<td class="' + (v > 0 ? 'on1' : v < 0 ? 'off1' : '') + '">' + pc(v) + '</td>'; };
      return '<tr><th class="l">' + call(x.on) + '</th><td>' + day(x.from) + '</td><td>' + (x.to ? day(x.to) : 'today') + '</td><td>' + x.sessions + '</td>' + c(x.spx) + '<td>' + pc(x.worst) + '</td><td>' + pc(x.best) + '</td>' + c(x.m3) + c(x.m6) + c(x.m12) + '</tr>';
    }).join('') + '</tbody></table>';
    if (!H) return;
    var i0 = lower(H.d, from(S.pastr)) + 1, n = H.d.length, st = Math.max(1, Math.ceil((n - i0) / 1600)), ix = []; for (var i = i0; i < n; i += st) ix.push(i); if (ix[ix.length - 1] !== n - 1) ix.push(n - 1);
    var b = box('ro-spx', 320), W = b[1], L = 8, Z = 58, T = 14, B = 24, lo = Infinity, hi = 0, g = ''; ix.forEach(function (i) { lo = Math.min(lo, H.spx[i]); hi = Math.max(hi, H.spx[i]); });
    var t0 = ms(H.d[i0]), t1 = ms(H.d[n - 1]), X = function (d) { return L + (W - L - Z) * (Math.max(t0, ms(d)) - t0) / (t1 - t0); }, y0 = Math.log(lo * 0.96), y1 = Math.log(hi * 1.04), Y = function (v) { return T + (320 - T - B) * (1 - (Math.log(v) - y0) / (y1 - y0)); };
    sp.forEach(function (x) { var e = x.to || H.d[n - 1]; if (x.on || ms(e) <= t0) return; g += '<rect x="' + f1(X(x.from)) + '" y="' + T + '" width="' + f1(Math.max(1, X(e) - X(x.from))) + '" height="' + (320 - T - B) + '" fill="' + DN + '" fill-opacity=".26"/>'; });
    [500, 700, 1000, 1500, 2000, 3000, 4000, 5000, 6000, 7000, 8000, 10000].forEach(function (v) { if (v >= lo && v <= hi) g += hl(Y(v), L, W - Z) + txt(W - Z + 5, Y(v) + 4, num(v, 0)); });
    years(t0, t1, W - L - Z).forEach(function (y) { g += txt(X(y + '-01-01'), 320 - 7, y, ' text-anchor="middle"'); });
    g += '<path d="M' + ix.map(function (i) { return f1(X(H.d[i])) + ' ' + f1(Y(H.spx[i])); }).join('L') + '" fill="none" stroke="' + INK + '" stroke-width="1.7" stroke-linejoin="round"/>' + txt(L + 6, T + 12, 'S&P 500; shaded: risk off', ' class="t"');
    var Q = ix.map(function (i) { return [H.d[i], i]; });
    b[0].innerHTML = g + hover(Q, X, T, 320 - B, W - Z, function (r) { return '<b>' + day(r[0]) + '</b><br>S&amp;P 500 ' + num(H.spx[r[1]], 0) + '<br>' + (H.on[r[1]] ? '▲ risk on' : '▼ risk off') + ', balance ' + plus(100 * H.score[r[1]], 0); });
    var yr = S.pastv === 'year', A = ix.map(function (i) { var v = yr ? (i >= 252 && ok(H.score[i - 252]) ? H.score[i] - H.score[i - 252] : null) : H.score[i]; return ok(v) ? [H.d[i], 100 * v] : null; }).filter(Boolean), m = yr ? 200 : 100;
    b = box('ro-score', 190); T = 12; B = 12; g = ''; var V = function (v) { return T + (190 - T - B) * (1 - (v + m) / (2 * m)); };
    ticks(-m, m, 4).forEach(function (v) { g += hl(V(v), L, W - Z, v ? 'g' : 'z') + txt(W - Z + 5, V(v) + 4, plus(v, 0)); });
    if (!yr) [30, -30].forEach(function (v) { g += '<line x1="' + L + '" x2="' + f1(W - Z) + '" y1="' + f1(V(v)) + '" y2="' + f1(V(v)) + '" stroke="' + (v > 0 ? UP : DN) + '" stroke-dasharray="5 4"/>'; });
    var pu = '', pd = '', w = Math.max(1, (W - L - Z) / A.length); A.forEach(function (r) { var p = 'M' + f1(X(r[0])) + ' ' + f1(V(0)) + 'V' + f1(V(r[1])); if (r[1] >= 0) pu += p; else pd += p; });
    g += '<path d="' + pu + '" stroke="' + UP + '" stroke-width="' + f1(w) + '"/><path d="' + pd + '" stroke="' + DN + '" stroke-width="' + f1(w) + '"/>' + (yr ? '' : txt(L + 6, V(30) - 5, 'turns on above', ' class="t"') + txt(L + 6, V(-30) + 14, 'turns off below', ' class="t"'));
    b[0].innerHTML = g + hover(A, X, T, 190 - B, W - Z, function (r) { return '<b>' + day(r[0]) + '</b><br>' + (yr ? plus(r[1], 0) + ' against a year before' : 'balance ' + plus(r[1], 0) + ': votes on less votes off, in %'); });
  }

  /* ---------- the markets ---------- */
  function assets() {
    var p = S.assetp, o = S.asseto, A = S.d.assets.filter(function (x) { return x[p]; }), s = A.filter(function (x) { return x.id === 'SPX'; });
    chips('ro-assetp', [['late', 'Since 2011'], ['early', '1996 to 2010'], ['all', 'All']], p, function (k) { S.assetp = k; assets(); });
    chips('ro-asseto', [['on', 'When risk is on'], ['off', 'When risk is off'], ['calm', 'Smallest fall when off']], o, function (k) { S.asseto = k; assets(); });
    A = s.concat(A.filter(function (x) { return x.id !== 'SPX'; }).sort(function (a, b) { return o === 'calm' ? b[p].off.worst - a[p].off.worst : b[p][o].year - a[p][o].year; }));
    $('ro-assets').innerHTML = '<table class="ro-t"><thead><tr><th class="l">Market</th><th>A year, risk on</th><th>A year, risk off</th><th>Worst fall, risk on</th><th>Worst fall, risk off</th><th>Swings a year, on</th><th>Swings, off</th><th>Since this call</th><th>Data from</th></tr></thead><tbody>' + A.map(function (x) {
      var a = x[p].on, z = x[p].off, c = function (v) { return '<td class="' + (v > 0 ? 'on1' : 'off1') + '">' + pc(v) + '</td>'; };
      return '<tr' + (x.id === 'SPX' ? ' class="bench"' : '') + '><th class="l">' + esc(x.name) + '<small>' + esc(x.group) + '</small></th>' + c(a.year) + c(z.year) + '<td>' + pc(a.worst, 0) + '</td><td>' + pc(z.worst, 0) + '</td><td>' + num(a.swing, 0) + '%</td><td>' + num(z.swing, 0) + '%</td><td>' + pc(x.now) + '</td><td>' + x.from.slice(0, 4) + '</td></tr>';
    }).join('') + '</tbody></table>';
    var S1 = s[0] && s[0].late;
    $('ro-assets-note').textContent = 'Growth a year on the days under each call, worked out to a full year. Funds include dividends; metals, oil, currencies and Bitcoin are prices.' + (S1 ? ' Since 2011 the S&P 500 grew ' + num(S1.on.year, 1) + '% a year with risk on and ' + num(S1.off.year, 1) + '% with risk off, but its swings were ' + num(S1.off.swing, 0) + '% against ' + num(S1.on.swing, 0) + '%: risk off has meant a rough road with sharp rebounds, not a market that only falls.' : '');
  }

  /* ---------- the record ---------- */
  function record() {
    var r = S.d.record, e = r.early, l = r.late, F = [['1996 to 2010', e], ['Since 2011', l]], a = S.d.against, q = l.no_covid;
    var o = r.outside || {}, h = r.honest || {}, B0 = r.before;
    $('ro-record-words').textContent = 'From 1996 to 2010, the years used to choose the votes, the S&P 500 fell 7% within three months after ' + num(e.fall_on, 0) + '% of risk on weeks and ' + num(e.fall_off, 0) + '% of risk off weeks. Since 2011 it was ' + num(l.fall_on, 0) + '% and ' + num(l.fall_off, 0) + '%. ' + trust(S.d) + (ok(o.luck) ? ' On weeks that none of the three crises touches it was ' + num(o.fall_on, 0) + '% and ' + num(o.fall_off, 0) + '%.' : '') + ' It does not say which way prices go: since 2011 the average three months after risk off brought ' + pc(l.ret_off) + ', after risk on ' + pc(l.ret_on) + '.';
    $('ro-record-honest').textContent = h.all ? 'What made it better is mostly that more metrics vote, not that they survived the crises: ' + num(h.mixes, 0) + ' of 100 random groups of as many tested metrics did as well, and all ' + h.all[0] + ' together did too. The ' + h.failed[0] + ' that failed a crisis did worse. And the metrics that were added are ones people already know for having worked, which flatters any test of the past.' : '';
    if (B0 && B0.late && l) {
      var tr = function (name, n, x, qn, al, sp, cls) { return '<tr' + (cls ? ' class="' + cls + '"' : '') + '><th class="l">' + name + '<small>' + n + ' votes</small></th><td>' + num(x.fall_on, 0) + '% / ' + num(x.fall_off, 0) + '%</td><td>' + num(x.luck, 0) + ' of 100</td><td>' + (qn ? num(qn.fall_on, 0) + '% / ' + num(qn.fall_off, 0) + '%' : '–') + '</td><td>' + (qn ? num(qn.luck, 0) + ' of 100' : '–') + '</td><td>' + (al ? al['false'] : '–') + '</td><td>' + sp + '</td></tr>'; };
      $('ro-before').innerHTML = '<table class="ro-t"><thead><tr><th class="l">Call</th><th>Falls since 2011, on / off</th><th>By luck</th><th>Without Covid</th><th>By luck</th><th>False alarms since 1997</th><th>Switches since 1996</th></tr></thead><tbody>' + tr('Now', S.d.rule.voters, l, q, r.alarms, S.d.spells.length - 1) + tr('Until Jan 1, 2027', B0.votes, B0.late, B0.no_covid, B0.alarms, B0.spells - 1) + '</tbody></table>';
    }
    var b = box('ro-falls', 250), W = b[1], L = 8, Z = 44, T = 14, B = 44, g = '', w = (W - L - Z) / 2, Y = function (v) { return T + (250 - T - B) * (1 - v / 60); };
    ticks(0, 60, 3).forEach(function (v) { g += hl(Y(v), L, W - Z, v ? 'g' : 'z') + txt(W - Z + 5, Y(v) + 4, num(v, 0) + '%'); });
    F.forEach(function (f, i) {
      [['fall_on', UP, '▲ risk on'], ['fall_off', DN, '▼ risk off']].forEach(function (k, j) { var v = f[1][k[0]], x = L + i * w + w * (0.2 + j * 0.31), bw = w * 0.28, sm = W < 520; g += rect(x, Y(v), bw, Y(0) - Y(v), k[1], ' rx="4"' + tipAttr('<b>' + f[0] + '</b><br>after ' + k[2] + ': ' + num(v, 0) + '% of weeks')) + '<text x="' + f1(x + bw / 2) + '" y="' + f1(Y(v) + 17) + '" text-anchor="middle" style="fill:#000;font-weight:700;font-size:13px" pointer-events="none">' + num(v, 0) + '%</text>' + txt(x + bw / 2, Y(0) + 15, sm ? k[2].replace('risk ', '') : k[2], ' text-anchor="middle"'); });
      g += '<line x1="' + f1(L + i * w + w * 0.12) + '" x2="' + f1(L + i * w + w * 0.87) + '" y1="' + f1(Y(f[1].fall_all)) + '" y2="' + f1(Y(f[1].fall_all)) + '" stroke="' + INK + '" stroke-dasharray="4 4"' + tipAttr('any week: ' + num(f[1].fall_all, 0) + '%') + '/>' + txt(L + i * w + w * 0.5, 250 - 8, W < 520 ? f[0] : f[0] + ' (dashed: any week)', ' class="t" text-anchor="middle"');
    });
    b[0].innerHTML = g;
    var R = []; F.forEach(function (f) { [['hold', 'S&P 500 all the time'], ['call', 'Only while risk is on'], ['even', 'The same share of stocks every day']].forEach(function (k) { var x = f[1].follow[k[0]]; R.push('<tr' + (k[0] === 'hold' ? ' class="bench"' : '') + '><th class="l">' + k[1] + '</th><td>' + f[0] + '</td><td>' + pc(x.year) + '</td><td>' + pc(x.worst, 0) + '</td><td>' + num(x.sharpe, 2) + '</td></tr>'); }); });
    $('ro-follow').innerHTML = '<table class="ro-t"><thead><tr><th class="l">Way</th><th>Years</th><th>A year</th><th>Worst fall</th><th>Return for its risk</th></tr></thead><tbody>' + R.join('') + '</tbody></table><p class="ro-note" style="padding:0 10px 10px">In stocks ' + l.follow['in'] + '% of the time since 2011, ' + num(l.follow.switches, 1) + ' switches a year at 0.05% each, dividends and bill interest included. ' + (l.follow.call.year < l.follow.hold.year ? 'It has cut the worst fall to ' + pc(l.follow.call.worst, 0) + ' from ' + pc(l.follow.hold.worst, 0) + ' and cost return, so it is a brake, not a way to earn more.' : 'It has earned more than holding all the time, with a worst fall of ' + pc(l.follow.call.worst, 0) + ' against ' + pc(l.follow.hold.worst, 0) + '.') + '</p>';
    $('ro-against').textContent = 'Against the old risk reading of Market regime, measured once on ' + day(a.measured) + ': of all pairs of months, one before a fall of 7% and one without, this call puts ' + num(a.late['this'], 0) + ' of 100 in the right order since 2011 and the old one ' + num(a.late.regime, 0) + ' (before 2011: ' + num(a.early['this'], 0) + ' and ' + num(a.early.regime, 0) + '; 50 is a coin). That is why Market regime, Final decisions and Best trades now take this call. ' + a.tried + ' ways of counting the votes were tried and gave the same picture; the plainest was kept.';
  }

  /* ---------- the other engines ---------- */
  function others() {
    var v = S.rv, on = S.d.call.state === 'on' ? 'up' : 'down';
    if (!v) { $('ro-others-words').textContent = 'Reading them…'; return; }
    var R = (v.engines || []).filter(function (x) { return x.lean && x.lean.risk; }), same = R.filter(function (x) { return x.lean.risk === on; }), not = R.filter(function (x) { return x.lean.risk !== on && x.lean.risk !== 'flat'; }), flat = R.length - same.length - not.length;
    var ax = (v.axes || []).filter(function (x) { return x.id === 'risk'; })[0] || {}, b = ax.before;
    $('ro-others-sub').textContent = same.length + ' agree, ' + not.length + ' say the opposite, ' + flat + ' lean neither way';
    $('ro-others-words').textContent = 'They measure other things, over other stretches of time, and most have no record before 2011, so they stand beside this call and don’t change it.' + (b && ok(b.score) ? ' The old risk reading of Market regime, ' + b.n_legs + ' readings of its own, would say ' + ({ up: 'risk on', down: 'risk off', mixed: 'mixed' }[b.call] || 'nothing') + ' today (' + plus(b.score, 2) + ').' : '');
    var ord = { }; ord[on] = 1; ord.flat = 2;
    $('ro-others').innerHTML = '<table class="ro-t"><thead><tr><th class="l">Reading</th><th class="l">Leans</th><th class="l">What it says today</th><th>As of</th></tr></thead><tbody>' + R.slice().sort(function (p, q) { return (ord[p.lean.risk] || 0) - (ord[q.lean.risk] || 0); }).map(function (x) {
      var p = typeof x.page === 'string' && /^\/[\w\-.#=&?]+$/.test(x.page) ? x.page : null;
      return '<tr><th class="l">' + (p ? '<a href="' + esc(p) + '">' + esc(x.engine) + '</a>' : esc(x.engine)) + '</th><td class="l">' + (x.lean.risk === 'up' ? says(1) : x.lean.risk === 'down' ? says(-1) : '<span class="mut">neither</span>') + '</td><td class="w">' + esc(x.reading || x.read || x.text || '') + '</td><td>' + esc(String(x.as_of || '').slice(0, 10)) + '</td></tr>';
    }).join('') + '</tbody></table>';
  }

  function method() {
    var d = S.d, r = d.rule;
    $('ro-method').innerHTML = '<ul>' + [
      'Each metric has one line and nothing else to tune: its own 200-day average for prices, its own one-year average for extra yields and fear gauges, half of the companies for breadth. On the risk on side of the line it counts +1, on the other −1. The balance is the average of the votes.',
      'The call turns risk on when the balance is above +30 and risk off when it is below −30. In between it stays as it was. That keeps it from switching with every small move.',
      r.tried + ' metrics are on this page, and every ticker of your risk lists was tested beside them. A vote takes five things, written down before the results were seen: it held up in 1998, 2008 and 2020 on its own history; luck alone would do that in at most 10 of 100 tries; from 1996 to 2010 it warned of falls of 7% better than luck; it is free, daily and never worked out anew; and it is no copy of a metric that already votes. ' + r.voters + ' passed. The list does not change by itself' + ((d.slipped || []).length ? '; today ' + d.slipped.map(function (k) { return met(k).name; }).join(', ') + ' no longer passes the crises on the newest data.' : '.'),
      'The crises: July 17 to October 8, 1998; October 9, 2007 to March 9, 2009; February 19 to March 23, 2020. A metric held up if it said risk off at the first close at which half of the fall was done, and on at least two thirds of the days from there to the end.',
      'A false alarm is a stretch of five or more days of risk off, outside the three crises, after which the S&P 500 never closed 7% lower, neither in the stretch nor within three months of its start.',
      'A metric that says risk off most of the time passes a crisis by accident. “By luck” counts how often its own votes, moved along the years, would have passed the same crises.',
      'Your lists are picked by their full name and tested again every Saturday, so a change in them is picked up by itself. Each ticker is read under what it really is, with the longest free history there is; one that is read from something similar is marked and never counted as a pass.',
      'Luck is measured by sliding the same calls along the years, every possible distance, and counting how often they do as well by chance.',
      'A day’s votes use only what was public by then: Federal Reserve and bond index numbers come a day later and count a day later, and so does breadth.',
      'Breadth before today uses companies that were in the index at the time. The high beta group before 2012 uses today’s names, which flatters it a little.',
      'Each day’s call is stored as it was said and is never changed: ' + d.said.days + ' day' + (d.said.days === 1 ? '' : 's') + ' so far, from ' + day(d.said.from) + '.' + (d.said.redrawn.length ? ' On ' + d.said.redrawn.length + ' of them later corrections of the data would give another call.' : '')
    ].concat(Object.keys(d.notes || {}).length ? ['Today: ' + Object.keys(d.notes).map(function (k) { return k + ' ' + d.notes[k]; }).join('; ') + '.'] : []).concat(['Sources: FRED (Treasury, ICE BofA, Moody’s, Federal Reserve), Yahoo Finance, Financial Modeling Prep, Cboe, Japan’s Ministry of Finance, BIS, Office of Financial Research, ECB, your TradingView lists, and our own breadth and high beta engines.']).map(function (s) { return '<li>' + esc(s) + '</li>'; }).join('') + '</ul>';
  }

  /* ---------- plumbing ---------- */
  function tip(e) {
    var t = $('ro-tip'), m = near(e, '[data-tip]');
    if (!m) { t.hidden = true; return; }
    t.innerHTML = m.getAttribute('data-tip'); t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > window.innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function safe(list) { list.forEach(function (f) { try { f(); } catch (e) { if (window.console) console.error('risk-on-off', f.name, e); window.__roErr = (window.__roErr || []).concat(f.name + ': ' + e.message); } }); }
  function draw() { safe([now, crises, flip, votes, lists, map, past, assets, record, others, method]); if (S.one) safe([one]); }
  function read(u) { return fetch(u, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }); }
  function go() {
    read('/data/risk-on-off.json').then(function (d) {
      S.d = d;
      $('ro-pick').innerHTML = d.groups.map(function (g) { return '<optgroup label="' + esc(g) + '">' + d.metrics.filter(function (x) { return x.group === g; }).map(function (x) { return '<option value="' + x.id + '">' + esc(x.name) + (x.votes ? '' : ' (watched)') + '</option>'; }).join('') + '</optgroup>'; }).join('');
      $('ro-pick').onchange = function () { open($('ro-pick').value); };
      draw();
      var h = (location.hash || '').slice(1), m = /^m=([a-z0-9_]+)$/.exec(h);
      open(m && met(m[1]) ? m[1] : 'spx', m ? 1 : 0);
      read('/data/regime-verdict.json').then(function (v) { S.rv = v; safe([others]); }).catch(function () { $('ro-others-words').textContent = 'The other readings could not be read just now.'; });
      var got = read('/data/risk-on-off/lists.json').then(function (x) { S.lists = x; safe([lists]); }).catch(function (e) { $('ro-lists-sub').textContent = 'not tested yet, or could not be read (' + e.message + ')'; });
      return read('/data/risk-on-off/history.json').then(function (x) { S.h = x; safe([past, crises]); }).catch(function (e) { $('ro-past-sub').textContent = 'the daily history could not be read (' + e.message + ')'; }).then(function () { return got; }).then(function () {
        document.documentElement.setAttribute('data-ro-ready', '1');
        if (!m && h && $(h) && $(h).scrollIntoView) $(h).scrollIntoView();
      });
    }).catch(function (e) { $('ro-status').textContent = 'The document could not be read (' + e.message + '). Try again in a minute.'; });
    document.addEventListener('pointermove', tip); document.addEventListener('pointerdown', tip);
    var t; window.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.d) draw(); }, 200); });
  }
  window.JHRiskOnOff = { state: S, draw: draw, open: open, must: must, val: val };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', go); else go();
})();
