/* jh-fed-buying.js 1.1.0 — fed-buying.html. Reads data/fed-buying.json and data/fed-buying/history.json (justhodl-fed-buying):
   what the Federal Reserve bought on the day, its running totals beside what it owns, and the New York Fed's own schedule.
   What is said about "today" is worked out from the visitor's clock in New York time, never from the day the file was written;
   nothing past the last published line is shown as planned. The Fed's repo, reverse repo and swaps are drawn by jh-fed-money.js with the kit below.
   jh-reskin-skip: the maturity colours are one hue in even steps and lose that when the site build remaps them. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var C = { blue: '#338ced', orange: '#e76624', green: '#00a888', gold: '#d28e05', grey: '#8a91a0' };
  var RAMP = { '0-1': '#cfe4fb', '1-3': '#a3cbf5', '3-7': '#74aeea', '7-10': '#4990dc', '10-20': '#2b72c0', '20-30': '#1f5a9c' };
  var LEFT = [['0-1', 'A year or less', '#cfe4fb'], ['1-5', '1 to 5 years', '#8bbcf0'], ['5-10', '5 to 10 years', '#4990dc'], ['10+', 'Over 10 years', '#255f9f']];
  var SPAN = { '0-1': 'A year or less', '1-3': '1 to 3 years', '3-7': '3 to 7 years', '7-10': '7 to 10 years', '10-20': '10 to 20 years', '20-30': '20 to 30 years' };
  var WHAT = { bill: 'bills', coupon: 'notes and bonds', tips: 'TIPS', frn: 'floating rate notes' };
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], DAY = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];
  var LINES = [['own', 'All Treasuries'], ['bills', 'Bills only'], ['share', 'Share of US debt'], ['left', 'By years left'], ['res', 'Bank reserves']];
  var S = { doc: null, h: null, now: null, line: 'own', mode: 'level', range: 'all', month: 'month', year: null, per: 'now' };

  /* ---------- words and numbers ---------- */
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function num(v, n) { return !ok(v) ? '–' : (v < 0 && Math.abs(v) >= 0.5 * Math.pow(10, -n) ? '−' : '') + Math.abs(v).toLocaleString('en-US', { minimumFractionDigits: n, maximumFractionDigits: n }); }
  function sg(v, n) { return !ok(v) ? '–' : (v >= 0.5 * Math.pow(10, -n) ? '+' : '') + num(v, n); }
  /* billions in words: "$4.20 billion", "$4.61 trillion", "$152 million" */
  function usd(v) { var a = Math.abs(v); return !ok(v) ? '–' : (v < 0 ? '−' : '') + '$' + (a >= 999.95 ? num(a / 1000, 2) + ' trillion' : a >= 99.95 ? num(a, 1) + ' billion' : a >= 0.9995 ? num(a, 2) + ' billion' : a === 0 ? '0' : num(a * 1000, 0) + ' million'); }
  function short(v) { var a = Math.abs(v), n = a >= 1000 ? num(a / 1000, a % 1000 ? 1 : 0) + 'T' : num(a, a && a < 10 && a % 1 ? 1 : 0) + 'B'; return (v < 0 ? '−' : '') + '$' + (a ? n : '0'); }
  /* an amount the Fed itself rounds: "about $12.4 billion" */
  function about(v) { return 'about $' + num(v, v % 1 ? 1 : 0) + ' billion'; }
  function plus(v) { return !ok(v) ? '–' : (v > 0 ? '+' : '') + usd(v); }
  function pct(v, n) { return ok(v) ? sg(v, n == null ? 1 : n) + '%' : '–'; }
  function cls(v) { return !ok(v) || Math.abs(v) < 0.005 ? 'mut' : v > 0 ? 'fb-up' : 'fb-dn'; }
  function ms(d) { return Date.parse(d.length === 7 ? d + '-15' : d); }
  function addDays(d, n) { return new Date(Date.parse(d + 'T00:00:00Z') + n * 864e5).toISOString().slice(0, 10); }
  function yearAgo(d) { return (+d.slice(0, 4) - 1) + (d.slice(4) === '-02-29' ? '-02-28' : d.slice(4)); }
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : '–'; }
  function dm(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) : '–'; }
  function mon(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4) : '–'; }
  function wd(d) { return DAY[new Date(d + 'T00:00:00Z').getUTCDay()]; }
  function said(d) { return wd(d) + ', ' + (d.slice(0, 4) === S.now.d.slice(0, 4) ? dm(d) : day(d)); }
  function many(n, w) { return (n < 10 ? ['no', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine'][n] : n) + ' ' + w + (n === 1 ? '' : 's'); }
  function cap(s) { return s.charAt(0).toUpperCase() + s.slice(1); }
  function newYork(t) {
    var p = {}; new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' }).formatToParts(t).forEach(function (x) { p[x.type] = x.value; });
    return { d: p.year + '-' + p.month + '-' + p.day, hm: p.hour + ':' + p.minute };
  }
  function near(e, sel) { return e && e.target && e.target.closest ? e.target.closest(sel) : null; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="fb-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function legend(id, list) { $(id).innerHTML = list.map(function (x) { return '<span class="fb-key"><i style="background:' + x[1] + (x[2] ? ';' + x[2] : '') + '"></i>' + esc(x[0]) + '</span>'; }).join(''); }
  function tip(html, e) {
    var t = $('fb-tip');
    if (!html) { t.hidden = true; return; }
    t.innerHTML = html; t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > window.innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function dot(c) { return '<i style="background:' + c + '"></i>'; }

  /* ---------- drawing ---------- */
  function size(svg, h) { var W = Math.max(290, svg.clientWidth || 1000), H = Math.max(90, svg.clientHeight || h); svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H); return [W, H]; }
  function ticks(lo, hi, n) {
    var raw = (hi - lo) / n, e = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), k = raw / e, st = (k > 5 ? 10 : k > 2 ? 5 : k > 1 ? 2 : 1) * e, o = [];
    for (var v = Math.ceil(lo / st - 1e-9) * st; v <= hi + st * 1e-6; v += st) o.push(Math.abs(v) < st * 1e-6 ? 0 : +v.toPrecision(10));
    return o;
  }
  function grid(lo, hi, Y, L, W, R, H, f) { return ticks(lo, hi, H > 260 ? 5 : 3).map(function (v) { var y = Y(v).toFixed(1); return '<line class="' + (v === 0 ? 'z' : 'g') + '" x1="' + L + '" x2="' + (W - R) + '" y1="' + y + '" y2="' + y + '"/><text x="' + (W - R + 6) + '" y="' + (+y + 4) + '">' + esc(f(v)) + '</text>'; }).join(''); }
  /* stacked bars: parts above zero go up, parts below go down. items: {v:[..], tick, tip}; o: colors, f (axis), dot(i), look(i,k), pick(i) */
  function bars(id, items, o) {
    var svg = $(id), wh = size(svg, o.h || 260), W = wh[0], H = wh[1], L = 6, R = 52, T = 12, B = 24, lo = 0, hi = 0, g = '';
    if (!items.length) { svg.innerHTML = '<text x="20" y="40">Nothing to draw here</text>'; return; }
    items.forEach(function (x, i) { var u = 0, d = 0; x.v.forEach(function (v) { if (v > 0) u += v; else d += v || 0; }); if (o.dot && ok(o.dot(i))) { u = Math.max(u, o.dot(i)); d = Math.min(d, o.dot(i)); } if (u > hi) hi = u; if (d < lo) lo = d; });
    if (hi === lo) hi = 1;
    var pad = (hi - lo) * 0.05; hi += hi > 0 ? pad : 0; lo -= lo < 0 ? pad : 0;
    var bw = (W - L - R) / items.length, gap = bw > 9 ? 2 : bw > 4 ? 1 : 0, w = Math.min(o.wide || 46, Math.max(1.4, bw - gap)), Y = function (v) { return T + (H - T - B) * (hi - v) / (hi - lo); }, X = function (i) { return L + bw * i + (bw - w) / 2; };
    g += grid(lo, hi, Y, L, W, R, H, o.f || short);
    var last = -999;
    items.forEach(function (x, i) {
      var u = 0, d = 0, cx = L + bw * (i + 0.5);
      if (x.tick && cx - last > (o.room || 44) && cx < W - R - 4) { last = Math.max(cx, 4 + x.tick.length * 3.5); g += '<text text-anchor="middle" x="' + last.toFixed(1) + '" y="' + (H - 7) + '">' + esc(x.tick) + '</text>'; }
      x.v.forEach(function (v, k) {
        if (!ok(v) || !v) return;
        var a = v > 0 ? u : d, b = a + v, y0 = Y(Math.max(a, b)), y1 = Y(Math.min(a, b)), s = o.look ? o.look(i, k) : '', cut = gap && x.v.length > 1 && y1 - y0 > 3 ? 1 : 0;
        if (v > 0) u = b; else d = b;
        g += '<rect data-b="' + k + '" x="' + X(i).toFixed(1) + '" y="' + (y0 + cut).toFixed(1) + '" width="' + w.toFixed(1) + '" height="' + Math.max(0.8, y1 - y0 - cut).toFixed(1) + '"' + (w > 8 && x.v.length === 1 ? ' rx="3"' : '') + ' ' + (s || 'fill="' + o.colors[k] + '"') + '/>';
      });
      if (o.dot && ok(o.dot(i))) g += '<circle class="m" cx="' + cx.toFixed(1) + '" cy="' + Y(o.dot(i)).toFixed(1) + '" r="' + (bw > 9 ? 4 : 2.2) + '" fill="#fff" stroke="#0b0c0f" stroke-width="' + (bw > 9 ? 2 : 0.8) + '"/>';
      if (x.label) g += '<text class="v" text-anchor="middle" x="' + cx.toFixed(1) + '" y="' + (Y(Math.max(u, 0)) - 5).toFixed(1) + '">' + esc(x.label) + '</text>';
    });
    svg.innerHTML = g + '<rect class="on" x="-9999" y="' + T + '" width="' + Math.max(bw, 2).toFixed(1) + '" height="' + (H - T - B) + '"/>';
    var on = svg.querySelector ? svg.querySelector('rect.on') : null, find = function (e) { var b = svg.getBoundingClientRect(); return Math.max(0, Math.min(items.length - 1, Math.floor(((e.clientX - b.left) * W / b.width - L) / bw))); };
    svg.onpointermove = function (e) { var i = find(e); if (on) on.setAttribute('x', (L + bw * i).toFixed(1)); tip(items[i].tip, e); };
    svg.onpointerleave = function () { if (on) on.setAttribute('x', '-9999'); tip(null); };
    svg.onclick = o.pick ? function (e) { o.pick(find(e)); } : null;
  }

  /* ---------- 1. the answer ---------- */
  /* the published lines as they stand on the visit's own New York day */
  function lines() {
    var first = true;
    return ((S.doc.plan || {}).rows || []).map(function (r) {
      var st = r.done != null ? 'done' : r.d < S.now.d ? 'late' : 'ahead', o = { r: r, st: st, today: r.d === S.now.d };
      if (st === 'ahead' && first) { o.st = 'next'; first = false; }
      return o;
    });
  }
  function what(ops) { var k = {}; ops.forEach(function (o) { k[WHAT[o.k] || o.k] = 1; }); return Object.keys(k).join(' and '); }
  function sector(r) { return r.sector.replace(/^Bill (.*)$/, 'bills with $1 left'); }
  function today() {
    var d = S.doc, L = d.last_day, n = S.now, p = d.plan || {}, due = lines().filter(function (x) { return x.today && x.st !== 'done'; }), wk = new Date(n.d + 'T00:00:00Z').getUTCDay();
    if (L && L.d === n.d) return { big: usd(L.bought || L.sold), t: L.bought ? 'bought today' : 'sold today', s: cap(what(L.ops)) + ', ' + said(L.d) };
    if (due.length) return { big: 'Up to ' + usd(due.reduce(function (a, x) { return a + x.r.max; }, 0)), t: 'being bought today', s: 'The New York Fed buys ' + due[0].r.time.replace(' AM', ' AM New York time') + '. The result shows here later this morning.' };
    var why = wk === 0 || wk === 6 ? 'It’s the weekend.' : p.from && n.d >= p.from && n.d <= p.to ? 'None was scheduled for ' + said(n.d) + '.' : 'No schedule for ' + dm(n.d) + ' has been read yet.';
    return { big: '$0', t: 'bought today', s: why };
  }
  function hero() {
    var d = S.doc, L = d.last_day, p = d.plan, q = lines(), T = {}, o = d.owns, all = o.kinds[0], now = today(), next = q.filter(function (x) { return x.st === 'next'; })[0], ahead = q.filter(function (x) { return x.st === 'ahead' || x.st === 'next'; }), left = ahead.reduce(function (a, x) { return a + x.r.max; }, 0), say = [];
    d.totals.forEach(function (t) { T[t.id] = t; });
    var it = L ? L.ops.reduce(function (a, x) { return a + x.items.length; }, 0) : 0, was = L ? (L.d === S.now.d ? 'Today the Fed ' : 'The last operation was ' + said(L.d) + ': the Fed ') + (L.bought ? 'bought ' + usd(L.bought) : 'sold ' + usd(L.sold)) + ' of ' + what(L.ops) + (it ? ', in ' + many(it, 'issue') : '') + '.' : '';
    say.push((L && L.d === S.now.d ? '' : now.big === '$0' ? 'The Fed bought no Treasuries today. ' : 'A purchase of up to ' + usd(ahead.filter(function (x) { return x.today; }).reduce(function (a, x) { return a + x.r.max; }, 0)) + ' is scheduled today. ') + was);
    say.push('It has bought ' + usd(T.ytd.bought) + ' this year, against ' + usd(T.ytd.year_ago) + ' by this date last year. It owned ' + usd(all.bn) + ' on ' + dm(o.d) + ', ' + usd(Math.abs(all.w52)) + (all.w52 >= 0 ? ' more' : ' less') + ' than a year before.');
    say.push(next ? 'The published plan has ' + many(ahead.length, 'more purchase') + ' through ' + dm(ahead[ahead.length - 1].r.d) + ', up to ' + usd(left) + ' in all. The next is ' + said(next.r.d) + ', up to ' + usd(next.r.max) + ' of ' + esc(sector(next.r)) + '.' : 'Every purchase on the published schedule is done, so nothing more is planned until the next one comes out' + (p && p.release ? ', expected ' + said(p.release.d) : '') + '.');
    $('fb-read').innerHTML = say.map(function (x) { return '<p>' + x + '</p>'; }).join('');
    var box = function (h, big, t, s, more) { return '<div class="fb-card"><div class="h">' + h + '</div><div class="big">' + big + '</div><div class="t">' + t + '</div><div class="s">' + s + '</div>' + (more || '') + '</div>'; };
    var done = q.filter(function (x) { return x.st === 'done'; }), tot = p && p.total;
    $('fb-hero').innerHTML =
      box('The day', now.big, now.t, now.s, L && L.d !== S.now.d ? '<div class="pair"><span>Last: ' + dm(L.d) + '</span><b>' + usd(L.bought || L.sold) + (L.bought ? '' : ' sold') + '</b></div>' : '') +
      box('Bought so far', usd(T.ytd.bought), 'this year, through ' + dm(d.today), 'Purchases only. ' + usd(T.ytd.year_ago) + ' by this date last year.', '<div class="pair"><span>Since ' + day(T.rmp2.from) + '</span><b>' + usd(T.rmp2.bought) + '</b></div><div class="pair"><span>This month</span><b>' + usd(T.month.bought) + '</b></div>') +
      box('Owned now', usd(all.bn), 'on ' + day(o.d) + ', counted every Wednesday', plus(all.w52) + ' on a year (' + pct(all.yoy) + '). The most ever was ' + usd(o.peak[0]) + ' in ' + mon(o.peak[1]) + '.', o.share ? '<div class="pair"><span>Share of US debt held by the public</span><b>' + num(o.share.pct, 1) + '%</b></div>' : '') +
      box('Planned', next ? 'Up to ' + usd(left) : '$0', next ? 'still to buy through ' + dm(ahead[ahead.length - 1].r.d) : 'left on the published schedule', next ? 'Next: ' + said(next.r.d) + ', up to ' + usd(next.r.max) + '.' : 'Next schedule expected ' + (p && p.release ? said(p.release.d) : 'soon') + '.', tot ? '<div class="meter" role="img" aria-label="' + num(100 * p.done / tot, 0) + ' percent of the plan bought"><i style="width:' + Math.min(100, 100 * p.done / tot).toFixed(1) + '%"></i></div><div class="pair"><span>' + usd(p.done) + ' of ' + about(tot) + ' bought</span><b>' + many(done.length, 'day').replace(/^\w+/, done.length) + ' of ' + q.length + '</b></div>' : '');
    $('fb-status').textContent = 'New York time ' + said(S.now.d) + ' · purchases through ' + day(L && L.d) + ' · holdings of ' + day(o.d) + ' · updated once a day · version ' + d.version;
  }

  /* ---------- 2. the last operation ---------- */
  function lastDay() {
    var L = S.doc.last_day; if (!L) return;
    $('fb-day-sub').textContent = said(L.d) + (L.d === S.now.d ? ', today' : ', the newest day with an operation');
    $('fb-day').innerHTML = L.ops.map(function (o) {
      var top = Math.max.apply(null, o.items.map(function (i) { return i.bn; }).concat([0.001]));
      return '<p class="fb-line"><b>' + (o.side > 0 ? 'Bought ' : 'Sold ') + usd(o.bn) + '</b> of ' + (WHAT[o.k] || o.k) + ' due ' + day(o.lo) + ' to ' + day(o.hi) + '. ' + (o.offered ? 'Dealers offered ' + usd(o.offered) + ', ' + num(o.cover, 1) + ' times what it took. ' : '') + 'Paid for on ' + dm(o.settle) + '.' + (o.test ? ' This was a small test of the Fed’s systems.' : '') + '</p>' +
        '<div class="fb-items">' + o.items.map(function (i) { return '<div class="r"><span class="n">' + esc(i.n) + '</span><span class="b"><i style="width:' + (100 * i.bn / top).toFixed(1) + '%"></i></span><b>' + usd(i.bn) + '</b><span class="mut">' + (ok(i.own) ? 'Fed owns ' + num(i.own, 1) + '% of it' : '') + '</span></div>'; }).join('') + '</div>';
    }).join('');
  }

  /* ---------- 3. the plan ---------- */
  function plan() {
    var p = S.doc.plan, q = lines(), a = p ? p.amounts : {}, w = [];
    if (!p) { $('fb-plan-note').textContent = 'The schedule could not be read.'; return; }
    $('fb-plan-sub').textContent = day(p.from) + ' to ' + day(p.to);
    if (a.reinvest) w.push('<b>' + cap(about(a.reinvest)) + ' replaces mortgage money.</b> Mortgage bonds the Fed owns are paying off, and it puts that money into bills. Its Treasuries grow, but all that it owns together does not.');
    if (a.reserve) w.push('<b>' + cap(about(a.reserve)) + ' is new money.</b> It adds to the cash banks keep at the Fed. The Fed calls this reserve management, not a change in policy.');
    else if (a.reserve === 0) w.push('<b>No new money this time.</b> The Fed planned no purchases to add to bank reserves.');
    if (a.buy) w.push('<b>' + cap(about(a.buy)) + ' in purchases.</b>');
    $('fb-plan-why').innerHTML = w.map(function (x) { return '<p>' + x + '</p>'; }).join('');
    bars('fb-plan', q.map(function (x) { var r = x.r; return { v: [r.done != null ? r.done : r.max], tick: dm(r.d), label: (r.done != null ? '' : '≤ ') + '$' + num(r.done != null ? r.done : r.max, 1) + 'B', tip: '<b>' + said(r.d) + '</b><br>' + (r.done != null ? 'bought <b>' + usd(r.done) + '</b>' : x.st === 'late' ? 'no result read yet, up to ' + usd(r.max) : 'planned, up to <b>' + usd(r.max) + '</b>') + '<br><span class="mut">' + esc(r.sector) + '</span>' }; }),
      { colors: [C.blue], h: 220, room: 40, wide: 64, look: function (i) { return q[i].st === 'done' ? 'fill="' + C.blue + '"' : 'fill="' + C.blue + '" fill-opacity=".14" stroke="' + C.blue + '" stroke-width="1.4" stroke-dasharray="4 3"'; } });
    legend('fb-plan-key', [['Bought', C.blue], ['Still planned, largest size', 'rgba(51,140,237,.14)', 'outline:1.4px dashed ' + C.blue]]);
    var ST = { done: 'Bought', next: 'Next', ahead: 'Planned', late: 'No result yet' };
    $('fb-plan-t').innerHTML = '<table class="fb-t"><thead><tr><th class="n d">Day</th><th class="l">State</th><th>Largest size</th><th>Bought</th><th class="l">What</th><th class="l">Falling due</th><th class="l">New York time</th></tr></thead><tbody>' + q.map(function (x) { var r = x.r; return '<tr class="' + x.st + '"><th class="n d">' + wd(r.d).slice(0, 3) + ', ' + dm(r.d) + '</th><td class="l">' + (x.today && x.st !== 'done' ? 'Today' : ST[x.st]) + '</td><td>' + usd(r.max) + '</td><td>' + (r.done != null ? '<b>' + usd(r.done) + '</b>' : '–') + '</td><td class="l">' + esc(r.sector) + '</td><td class="l">' + dm(r.lo) + ' ' + String(r.lo).slice(0, 4) + ' to ' + day(r.hi) + '</td><td class="l">' + esc(r.time) + '</td></tr>'; }).join('') + '</tbody></table>';
    $('fb-plan-note').innerHTML = 'The schedule ends on ' + (p.last ? day(p.last) : '–') + ', and the Fed has published nothing past ' + day(p.to) + '. The next schedule is ' + (p.release.said ? 'due ' + esc(p.release.said) : 'expected around ' + said(p.release.d) + ' at 3 PM New York time, worked out from its rule of the ninth business day of the month') + '. The Fed can change the schedule at any time.';
  }
  function periods() {
    var all = S.doc.periods, q = S.per === 'now' ? all.filter(function (p) { return p.from >= '2025-06'; }) : all, y = '';
    chips('fb-per-r', [['now', 'Since June 2025'], ['all', 'Since August 2019']], S.per, function (k) { S.per = k; periods(); });
    bars('fb-per', q.map(function (p) { var t = p.from.slice(0, 4), k = S.per === 'now' ? mon(p.from).replace(/ 20/, ' ’') : t !== y ? t : ''; y = t; return { v: [p.reserve || 0, p.reinvest || 0, p.asset || 0, p.small || 0], tick: k, tip: '<b>' + day(p.from) + ' to ' + day(p.to) + '</b>' + (p.reserve ? '<br>' + dot(C.blue) + usd(p.reserve) + ' new money for bank reserves' : '') + (p.reinvest ? '<br>' + dot(C.green) + usd(p.reinvest) + ' replacing mortgage money' : '') + (p.asset ? '<br>' + dot(C.orange) + usd(p.asset) + ' pandemic purchases' : '') + (p.small ? '<br>' + usd(p.small) + ' small tests' : '') + (!p.reserve && !p.reinvest && !p.asset && !p.small ? '<br>none planned' : '') + '<br>bought <b>' + usd(p.bought) + '</b>' + (p.open ? ' so far' : '') + (p.overtaken ? '<br><span class="mut">replaced early by a new announcement</span>' : '') }; }),
      { colors: [C.blue, C.green, C.orange, C.grey], h: 260, room: S.per === 'now' ? 52 : 40, dot: function (i) { return q[i].bought; } });
    legend('fb-per-key', [['Planned: new money for bank reserves', C.blue], ['Planned: replacing mortgage money', C.green]].concat(S.per === 'all' ? [['Planned: pandemic purchases', C.orange]] : []).concat([['White dot: what it bought', '#fff']]));
    var u = S.doc.purposes;
    $('fb-per-note').textContent = u ? 'In the ' + u.periods + ' finished plans from ' + day(u.from) + ' to ' + day(u.to) + ' the Fed planned ' + usd(u.reserve) + ' of new money and ' + usd(u.reinvest) + ' replacing mortgage money, and bought ' + usd(u.bought) + '. One bar for each plan: most cover a month, those of 2020 often a week or less. Published in this form since August 2019.' : '';
  }

  /* ---------- 4. running totals ---------- */
  function totals() {
    var d = S.doc, o = d.owns;
    $('fb-tot').innerHTML = '<table class="fb-t"><thead><tr><th class="n">Purchases</th><th class="l">Days covered</th><th>Bought</th><th>Sold</th><th>Operations</th><th>Same time a year before</th></tr></thead><tbody>' + d.totals.map(function (t) { return '<tr><th class="n">' + esc(t.n) + '</th><td class="l">' + day(t.from) + ' to ' + day(t.to) + '</td><td><b>' + usd(t.bought) + '</b></td><td>' + (t.sold ? usd(t.sold) : 'none') + '</td><td>' + num(t.ops, 0) + '</td><td>' + (ok(t.year_ago) ? usd(t.year_ago) : '–') + '</td></tr>'; }).join('') + '</tbody></table>';
    $('fb-own').innerHTML = '<table class="fb-t"><thead><tr><th class="n">Owned on ' + day(o.d) + '</th><th>Amount</th><th>1 week</th><th>4 weeks</th><th>13 weeks</th><th>1 year</th><th>1 year, %</th></tr></thead><tbody>' + o.kinds.map(function (k) { return '<tr' + (k.id === 'total' ? ' class="bench"' : '') + '><th class="n">' + esc(k.n) + '</th><td><b>' + usd(k.bn) + '</b></td>' + ['w1', 'w4', 'w13', 'w52'].map(function (w) { return '<td class="' + cls(k[w]) + '">' + (ok(k[w]) && k[w] ? (k[w] > 0 ? '+' : '') + usd(k[w]) : ok(k[w]) ? '0' : '–') + '</td>'; }).join('') + '<td class="' + cls(k.yoy) + '">' + pct(k.yoy) + '</td></tr>'; }).join('') + '</tbody></table>';
  }

  /* ---------- 5. history ---------- */
  function yoy(d, v, asPct) {
    var out = [], j = 0;
    for (var i = 0; i < d.length; i++) { var w = yearAgo(d[i]); while (j + 1 < i && d[j + 1] <= w) j++; out.push(d[j] <= w && ms(w) - ms(d[j]) < 15 * 864e5 && ok(v[i]) && ok(v[j]) && v[j] ? (asPct ? 100 * (v[i] / v[j] - 1) : v[i] - v[j]) : null); }
    return out;
  }
  function pathOf(d, v, X, Y) { var o = '', pen = false; v.forEach(function (y, i) { if (!ok(y)) { pen = false; return; } o += (pen ? 'L' : 'M') + X(ms(d[i])).toFixed(1) + ' ' + Y(y).toFixed(1); pen = true; }); return o; }
  function hist() {
    var h = S.h, last = h.d[h.d.length - 1], from = S.range === 'all' ? h.d[0] : S.range === '1996' ? '1996-01-01' : addDays(last, -365.25 * +S.range), stack = S.line === 'left', y = S.mode === 'yoy';
    chips('fb-line', LINES.filter(function (l) { return l[0] === 'left' ? h.left && h.left['0-1'] : h[l[0]]; }), S.line, function (k) { S.line = k; hist(); });
    chips('fb-mode', [['level', 'Level'], ['yoy', 'Change on a year']], S.mode, function (k) { S.mode = k; hist(); });
    chips('fb-range', [['all', 'All'], ['1996', 'Since 1996'], ['20', '20Y'], ['10', '10Y'], ['5', '5Y'], ['2', '2Y']], S.range, function (k) { S.range = k; hist(); });
    var pick = function (v) { return (y ? yoy(h.d, v) : v); }, set = stack ? LEFT.map(function (l) { return { n: l[1], c: l[2], v: pick(h.left[l[0]]) }; }) : [{ n: LINES.filter(function (l) { return l[0] === S.line; })[0][1], c: C.blue, v: pick(h[S.line]) }], share = S.line === 'share';
    var i0 = h.d.findIndex(function (d) { return d >= from; }), d = h.d.slice(i0); set.forEach(function (s) { s.v = s.v.slice(i0); });
    var f = share ? function (v) { return num(v, 0) + (y ? '' : '%'); } : short, tell = share ? function (v) { return y ? sg(v, 1) + ' points' : num(v, 1) + '%'; } : y ? plus : usd;
    var svg = $('fb-hist'), wh = size(svg, 340), W = wh[0], H = wh[1], L = 6, R = 56, T = 22, B = 24, g = '', lo = y ? 0 : 1e9, hi = y ? 0 : -1e9, sum = d.map(function (_x, i) { return stack && !y ? set.reduce(function (a, s) { return a + (s.v[i] || 0); }, 0) : null; });
    if (stack && !y) { lo = 0; sum.forEach(function (v) { if (v > hi) hi = v; }); } else set.forEach(function (s) { s.v.forEach(function (v) { if (ok(v)) { if (v < lo) lo = v; if (v > hi) hi = v; } }); });
    if (!y && !stack) lo = 0;
    var pad = (hi - lo) * 0.05 || 1; hi += pad; if (lo < 0) lo -= pad;
    var t0 = ms(d[0]), t1 = ms(d[d.length - 1]), X = function (t) { return L + (W - L - R) * (t - t0) / (t1 - t0 || 1); }, Y = function (v) { return T + (H - T - B) * (hi - v) / (hi - lo); }, end = -99;
    /* when the Fed was adding on purpose (blue) and when it was letting bonds run off (orange) */
    var band = function (a, z, c, n) { var x0 = Math.max(L, X(ms(a))), x1 = Math.min(W - R, X(ms(z || last))); if (x1 - x0 < 1) return; g += '<rect class="band" x="' + x0.toFixed(1) + '" width="' + (x1 - x0).toFixed(1) + '" y="' + T + '" height="' + (H - T - B) + '" fill="' + c + '" opacity=".10"/>'; if (n && x0 > end && x1 - x0 > n.length * 6.2) { g += '<text x="' + (x0 + 3).toFixed(1) + '" y="' + (T - 7) + '">' + n + '</text>'; end = x0 + n.length * 7; } };
    var NM = { qe1: 'QE1', qe2: 'QE2', twist: 'Twist', qe3: 'QE3', rmp1: '', covid: 'Pandemic', rmp2: 'Reserves' };
    S.doc.programmes.concat((S.doc.runoffs || []).map(function (r) { return { id: 'off', from: r[0], to: r[1] }; })).sort(function (a, b) { return a.from < b.from ? -1 : 1; }).forEach(function (p) { if (p.id === 'off') band(p.from, p.to, C.orange, 'Shrinking'); else if (NM[p.id] != null) band(p.from, p.to, C.blue, NM[p.id]); });
    g += grid(lo, hi, Y, L, W, R, H, f) + years(d, X, W, L, R, T, B, H);
    if (stack && !y) { var base = d.map(function () { return 0; }); set.forEach(function (s) { var up = base.map(function (b, i) { return ok(s.v[i]) ? b + s.v[i] : null; }), a = [], z = []; up.forEach(function (v, i) { if (ok(v)) { var x = X(ms(d[i])).toFixed(1); a.push(x + ' ' + Y(v).toFixed(1)); z.unshift(x + ' ' + Y(base[i]).toFixed(1)); } }); if (a.length) g += '<path data-line="' + esc(s.n) + '" d="M' + a.concat(z).join('L') + 'Z" fill="' + s.c + '" stroke="#0b0c0f" stroke-width="1"/>'; base = up.map(function (v, i) { return ok(v) ? v : base[i]; }); }); }
    else set.forEach(function (s) { g += '<path data-line="' + esc(s.n) + '" d="' + pathOf(d, s.v, X, Y) + '" fill="none" stroke="' + s.c + '" stroke-width="1.9" stroke-linejoin="round"/>'; });
    svg.innerHTML = g + '<g class="h"></g>';
    if (stack) legend('fb-hist-key', LEFT.map(function (l) { return [l[1], l[2]]; })); else $('fb-hist-key').innerHTML = '';
    /* the S&P 500 on the same dates, in its own panel */
    var sp = $('fb-spx'), sv = (y ? yoy(h.d, h.spx, true) : h.spx).slice(i0), k = size(sp, 120), HH = k[1], a = 1e9, z = -1e9;
    sv.forEach(function (v) { if (ok(v)) { a = Math.min(a, v); z = Math.max(z, v); } });
    var tr = y ? function (v) { return v; } : Math.log, YY = function (v) { return 20 + (HH - 28) * (tr(z) - tr(v)) / (tr(z) - tr(a) || 1); };
    sp.innerHTML = (y ? [z, 0, a] : [z, Math.exp((Math.log(z) + Math.log(a)) / 2), a]).map(function (v) { var q = YY(v).toFixed(1); return '<line class="' + (y && v === 0 ? 'z' : 'g') + '" x1="' + L + '" x2="' + (W - R) + '" y1="' + q + '" y2="' + q + '"/><text x="' + (W - R + 6) + '" y="' + (+q + 4) + '">' + (y ? pct(v, 0) : num(v, 0)) + '</text>'; }).join('') + '<path data-line="spx" d="' + pathOf(d, sv, X, YY) + '" fill="none" stroke="#c9ced8" stroke-width="1.5"/><text x="' + (L + 4) + '" y="13">S&amp;P 500' + (y ? ', change on a year' : '') + '</text><g class="h"></g>';
    var g1 = svg.querySelector ? svg.querySelector('g.h') : null, g2 = sp.querySelector ? sp.querySelector('g.h') : null, move = function (e) {
      var b = svg.getBoundingClientRect(), t = t0 + ((e.clientX - b.left) * W / b.width - L) / (W - L - R) * (t1 - t0), i = Math.max(0, Math.min(d.length - 1, Math.round((t - t0) / (t1 - t0) * (d.length - 1)))), x = X(ms(d[i])).toFixed(1);
      if (g1) g1.innerHTML = '<line class="z" x1="' + x + '" x2="' + x + '" y1="' + T + '" y2="' + (H - B) + '"/>' + (stack ? '' : ok(set[0].v[i]) ? '<circle cx="' + x + '" cy="' + Y(set[0].v[i]).toFixed(1) + '" r="4" fill="' + C.blue + '" stroke="#0b0c0f" stroke-width="2"/>' : '');
      if (g2) g2.innerHTML = '<line class="z" x1="' + x + '" x2="' + x + '" y1="18" y2="' + (HH - 4) + '"/>';
      tip('<b>' + day(d[i]) + '</b><br>' + dot('#c9ced8') + 'S&amp;P 500 <b>' + (y ? pct(sv[i]) : num(sv[i], 0)) + '</b>' + (sum[i] ? '<br>All <b>' + usd(sum[i]) + '</b>' : '') + set.slice().reverse().map(function (s) { return '<br>' + dot(s.c) + esc(s.n) + ' <b>' + (ok(s.v[i]) ? tell(s.v[i]) : 'not published yet') + '</b>'; }).join(''), e);
    }, off = function () { if (g1) g1.innerHTML = ''; if (g2) g2.innerHTML = ''; tip(null); };
    svg.onpointermove = sp.onpointermove = move; svg.onpointerleave = sp.onpointerleave = off;
    var v = h[S.line === 'left' ? 'own' : S.line], fl = v.findIndex(ok);
    $('fb-hist-note').textContent = { own: 'Every Wednesday, at face value.', bills: 'Bills, every Wednesday.', share: 'The Fed’s Treasuries as a share of US government debt held by the public, which counts the Fed.', left: 'By how long the bonds have left to run.', res: 'The cash banks keep at the Fed. Purchases raise it, other things pull on it too.' }[S.line] + ' First figure ' + mon(h.d[S.line === 'left' ? h.left['0-1'].findIndex(ok) : fl]) + '. Blue bands: the Fed was buying on purpose. Orange bands: it was letting its Treasuries run off.';
  }
  function years(d, X, W, L, R, T, B, H) {
    var y0 = +d[0].slice(0, 4), y1 = +d[d.length - 1].slice(0, 4), n = Math.max(2, Math.floor((W - L - R) / 64)), st = [1, 2, 5, 10].filter(function (s) { return (y1 - y0) / s <= n; })[0] || 10, o = '';
    for (var y = Math.ceil((y0 + 0.2) / st) * st; y <= y1; y += st) { var x = X(ms(y + '-01-01')); if (x > L && x < W - R - 20) o += '<line class="g" x1="' + x.toFixed(1) + '" x2="' + x.toFixed(1) + '" y1="' + T + '" y2="' + (H - B) + '"/><text x="' + (x + 3).toFixed(1) + '" y="' + (H - 8) + '">' + y + '</text>'; }
    return o;
  }

  /* ---------- 6. month by month, day by day ---------- */
  function months() {
    var M = S.h.months, ks = Object.keys(SPAN), n = M.m.length, tot = M.m.map(function (_m, i) { return ks.reduce(function (a, k) { return a + (M.buy[k][i] || 0); }, 0); }), y = '';
    var run = M.m.map(function (_m, i) { if (i < 11) return null; var a = 0; for (var j = i - 11; j <= i; j++) a += tot[j] - M.sell[j]; return a; });
    chips('fb-mon-m', [['month', 'Each month'], ['sum', 'Twelve months together'], ['yoy', 'Change on a year']], S.month, function (k) { S.month = k; months(); });
    var tick = function (m) { var t = m.slice(0, 4), o = t !== y ? t : ''; y = t; return o; };
    if (S.month === 'month') {
      bars('fb-mon', M.m.map(function (m, i) { return { v: ks.map(function (k) { return M.buy[k][i]; }).concat([-M.sell[i]]), tick: tick(m), tip: '<b>' + mon(m) + (i === n - 1 ? ', so far' : '') + '</b><br>bought <b>' + usd(tot[i]) + '</b>' + ks.slice().reverse().map(function (k) { return M.buy[k][i] ? '<br>' + dot(RAMP[k]) + SPAN[k] + ' ' + usd(M.buy[k][i]) : ''; }).join('') + (M.sell[i] ? '<br>' + dot(C.orange) + 'sold ' + usd(M.sell[i]) : '') }; }), { colors: ks.map(function (k) { return RAMP[k]; }).concat([C.orange]), h: 300, pick: function (i) { S.year = M.m[i].slice(0, 4); days(); } });
      legend('fb-mon-key', ks.map(function (k) { return [SPAN[k], RAMP[k]]; }).concat([['Sold', C.orange]]));
    } else {
      var v = S.month === 'sum' ? run : run.map(function (x, i) { return i >= 23 ? x - run[i - 12] : null; });
      bars('fb-mon', M.m.map(function (m, i) { return { v: [v[i]], tick: tick(m), tip: '<b>Twelve months to ' + mon(m) + '</b><br>' + (ok(v[i]) ? (S.month === 'sum' ? 'bought less sold <b>' : 'against the year before <b>') + (S.month === 'sum' ? usd : plus)(v[i]) + '</b>' : 'the record is too short') }; }), { h: 300, look: function (i) { return 'fill="' + (v[i] >= 0 ? C.blue : C.orange) + '"'; }, pick: function (i) { S.year = M.m[i].slice(0, 4); days(); } });
      legend('fb-mon-key', S.month === 'sum' ? [['Bought more than it sold', C.blue], ['Sold more', C.orange]] : [['Buying speeding up', C.blue], ['Buying slowing', C.orange]]);
    }
  }
  function days() {
    var all = S.h.days, ys = [], by = {};
    for (var y = +all[0][0].slice(0, 4); y <= +S.now.d.slice(0, 4); y++) ys.push(String(y));
    if (!S.year || ys.indexOf(S.year) < 0) S.year = all[all.length - 1][0].slice(0, 4);
    $('fb-year').innerHTML = ys.slice().reverse().map(function (x) { return '<option' + (x === S.year ? ' selected' : '') + '>' + x + '</option>'; }).join('');
    $('fb-year').onchange = function () { S.year = $('fb-year').value; days(); };
    all.forEach(function (x) { if (x[0].slice(0, 4) === S.year) by[x[0]] = x; });
    var q = [], d = S.year + '-01-01', m = '', b = 0, s = 0, n = 0, top = [0, ''];
    while (d.slice(0, 4) === S.year) { var w = new Date(d + 'T00:00:00Z').getUTCDay(), x = by[d]; if (w && w < 6) { q.push({ v: x ? [x[1], -x[2]] : [0, 0], tick: d.slice(5, 7) !== m ? MON[+d.slice(5, 7) - 1] : '', tip: '<b>' + wd(d) + ', ' + day(d) + '</b><br>' + (x ? (x[1] ? 'bought <b>' + usd(x[1]) + '</b>' : '') + (x[1] && x[2] ? '<br>' : '') + (x[2] ? 'sold <b>' + usd(x[2]) + '</b>' : '') : d > S.now.d ? 'still to come' : 'no operation') }); m = d.slice(5, 7); } if (x) { b += x[1]; s += x[2]; n++; if (x[1] > top[0]) top = [x[1], d]; } d = addDays(d, 1); }
    bars('fb-days', q, { colors: [C.blue, C.orange], h: 200, room: 32 });
    $('fb-days-note').textContent = S.year + ': ' + (n ? 'bought ' + usd(b) + (s ? ' and sold ' + usd(s) : '') + ' on ' + many(n, 'day') + '.' + (top[0] ? ' The biggest day was ' + dm(top[1]) + ', ' + usd(top[0]) + '.' : '') : 'no operations.');
    var M = S.h.months, at = {}; M.m.forEach(function (k, i) { at[k] = Object.keys(SPAN).reduce(function (a, z) { return a + (M.buy[z][i] || 0); }, 0) - M.sell[i]; });
    $('fb-heat').innerHTML = '<table class="fb-t fb-years"><thead><tr><th class="n">Year</th>' + MON.map(function (x) { return '<th>' + x + '</th>'; }).join('') + '<th>Year</th></tr></thead><tbody>' + ys.slice().reverse().map(function (y) { var t = 0; return '<tr data-y="' + y + '"' + (y === S.year ? ' class="on"' : '') + '><th class="n">' + y + '</th>' + MON.map(function (_x, i) { var v = at[y + '-' + (i < 9 ? '0' : '') + (i + 1)]; if (v == null) return '<td></td>'; t += v; return '<td style="background:' + heat(v, 200) + '" title="' + mon(y + '-' + (i < 9 ? '0' : '') + (i + 1)) + ': ' + esc(plus(v)) + '">' + (Math.abs(v) >= 0.5 ? num(v, 0) : v ? '·' : '') + '</td>'; }).join('') + '<td><b>' + num(t, 0) + '</b></td></tr>'; }).join('') + '</tbody></table>';
    $('fb-heat').onclick = function (e) { var t = near(e, '[data-y]'); if (t) { S.year = t.getAttribute('data-y'); days(); } };
  }
  function heat(v, c) { if (!v) return '#111318'; var a = Math.sqrt(Math.min(1, Math.abs(v) / c)), m = [35, 38, 46], p = v > 0 ? [31, 111, 196] : [196, 80, 15]; return 'rgb(' + m.map(function (x, i) { return Math.round(x + (p[i] - x) * a); }).join(',') + ')'; }

  /* ---------- 7. why holdings moved ---------- */
  function flows() {
    var q = S.doc.years, P = [['bought', 'Bought in the market', C.blue, 1], ['rolled', 'Rolled into new issues at auction', C.green, 1], ['infl', 'Inflation added to TIPS', C.gold, 1], ['sold', 'Sold', C.orange, -1], ['due', 'Fell due', '#767d8c', -1]];
    if (!q.length) { $('fb-flow-note').textContent = 'The auction figures could not be read today.'; return; }
    bars('fb-flow', q.map(function (r) { return { v: P.map(function (p) { return p[3] * r[p[0]]; }), tick: r.y, tip: '<b>' + r.y + (r.part ? ', through ' + dm(r.to) : '') + '</b><br>holdings <b>' + plus(r.chg) + '</b>' + P.map(function (p) { return r[p[0]] ? '<br>' + dot(p[2]) + p[1] + ' ' + usd(r[p[0]]) : ''; }).join('') }; }), { colors: P.map(function (p) { return p[2]; }), h: 300, room: 34, wide: 40, dot: function (i) { return q[i].chg; } });
    legend('fb-flow-key', P.map(function (p) { return [p[1], p[2]]; }).concat([['White dot: change in what it owns', '#fff']]));
    var r = q[q.length - 1];
    $('fb-flow-note').textContent = 'Buying is only one part. ' + (r.part ? 'So far in ' : 'In ') + r.y + ' (Wednesdays, ' + day(r.from) + ' to ' + day(r.to) + ') the Fed bought ' + usd(r.bought) + ', rolled ' + usd(r.rolled) + ' into new issues, and ' + usd(r.due) + ' fell due, so what it owns changed by ' + plus(r.chg) + '. What fell due is worked out from the other parts.';
  }

  /* ---------- 8. what falls due ---------- */
  function due() {
    var u = S.doc.due; if (!u) { $('fb-due-note').textContent = 'The list of what the Fed owns could not be read.'; return; }
    var by = {}, wk = [], was = '', d = u.weeks[0][0], end = u.weeks[u.weeks.length - 1][0]; u.weeks.forEach(function (w) { by[w[0]] = w; });
    for (; d <= end; d = addDays(d, 7)) wk.push(by[d] || [d, 0, 0]);
    var month = function (d) { var m = d.slice(0, 7), o = m === was ? '' : MON[+m.slice(5) - 1] + (m.slice(5) === '01' ? ' ’' + m.slice(2, 4) : ''); was = m; return o; };
    bars('fb-due', wk.map(function (w) { return { v: [w[1], w[2]], tick: month(w[0]), tip: '<b>Week of ' + day(w[0]) + '</b><br>' + dot(C.blue) + 'bills ' + usd(w[1]) + '<br>' + dot(C.gold) + 'notes, bonds and TIPS ' + usd(w[2]) }; }), { colors: [C.blue, C.gold], h: 240, room: 46 });
    legend('fb-due-key', [['Bills', C.blue], ['Notes, bonds and TIPS', C.gold]]);
    $('fb-due-note').textContent = usd(u.d30) + ' of the Fed’s own Treasuries falls due in the next 30 days, ' + usd(u.d90) + ' in 13 weeks and ' + usd(u.d365) + ' in a year. Its standing order is to roll all of it into new issues at auction, outside the purchases above, so it keeps what it owns steady rather than adding to it. From the holdings of ' + day(u.as_of) + '; bills bought or rolled later will add to the later weeks.';
  }

  /* ---------- 9. how much of each issue ---------- */
  function issues() {
    var u = S.doc.issues; if (!u) return;
    bars('fb-band', u.bands.map(function (b) { return { v: [b[2]], tick: b[0] === 60 ? '60 to 70%' : b[0] + ' to ' + (b[0] + 10) + '%', label: num(b[1], 0), tip: '<b>' + b[0] + ' to ' + (b[0] + 10) + '% owned</b><br>' + num(b[1], 0) + ' issues, <b>' + usd(b[2]) + '</b>' }; }), { colors: [C.blue], h: 220, room: 50, wide: 80 });
    $('fb-top').innerHTML = '<table class="fb-t"><thead><tr><th class="n">Issue</th><th>Owned by the Fed</th><th>Amount</th></tr></thead><tbody>' + u.top.map(function (i) { return '<tr><th class="n">' + esc(i.n) + '</th><td><span class="fb-sh"><i style="width:' + (100 * i.own / 70).toFixed(0) + '%"></i></span> ' + num(i.own, 1) + '%</td><td>' + usd(i.bn) + '</td></tr>'; }).join('') + '</tbody></table>';
    $('fb-iss-note').textContent = 'The Fed limits itself to 70% of any one issue. It is at that limit in ' + u.near + ' of the ' + u.count + ' issues it owns, so it cannot buy more of those. Bars show the amount, the number above each is how many issues. By kind it owns ' + u.kinds.map(function (k) { return num(k[1], 1) + '% of the ' + k[0].toLowerCase().replace('tips', 'TIPS'); }).join(', ') + ' it holds any of.';
  }

  /* ---------- 10. programmes, 11. tests ---------- */
  function progs() {
    var q = S.doc.programmes, top = Math.max.apply(null, q.map(function (p) { return Math.max(p.bought, p.sold); }));
    if (!q.length) return;
    $('fb-prog').innerHTML = '<table class="fb-t"><thead><tr><th class="n">Programme</th><th class="l">Dates</th><th>S&amp;P 500</th><th>Its low</th><th>Six months after</th><th>10-year yield</th><th class="l">Bought</th><th>Biggest day</th><th>Owned, start to end</th></tr></thead><tbody>' + q.slice().reverse().map(function (p) { return '<tr title="' + esc(p.t) + '"><th class="n">' + esc(p.n) + '</th><td class="l">' + mon(p.from) + ' to ' + (p.to ? mon(p.to) : 'now') + '</td><td class="' + cls(p.spx) + '"><b>' + pct(p.spx) + '</b></td><td class="' + cls(p.spx_low) + '">' + pct(p.spx_low) + '</td><td class="' + cls(p.spx_after) + '">' + (ok(p.spx_after) ? pct(p.spx_after) : 'too early') + '</td><td>' + sg(p.y10, 2) + '</td><td class="l"><span class="fb-sh w"><i style="width:' + (100 * p.bought / top).toFixed(1) + '%"></i></span> ' + (p.bought ? usd(p.bought) : '') + (p.sold >= 0.5 ? (p.bought ? ', sold ' : 'sold ') + usd(p.sold) : '') + '</td><td>' + (p.big ? usd(p.big[1]) + ' <span class="mut">' + day(p.big[0]) + '</span>' : '–') + '</td><td>' + usd(p.own0) + ' to ' + usd(p.own1) + '</td></tr>'; }).join('') + '</tbody></table>';
    $('fb-prog-t').innerHTML = q.slice().reverse().map(function (p) { return '<li><b>' + esc(p.n) + ':</b> ' + esc(p.t) + '</li>'; }).join('');
  }
  function tests() {
    var q = S.doc.tests; if (!q.length) return;
    var f = function (t, v) { return t.unit === '%' ? pct(v, Math.abs(v) < 0.3 ? 2 : 1) : sg(v, 2) + ' points'; };
    $('fb-test').innerHTML = '<table class="fb-t"><thead><tr><th class="n">What came next</th><th class="l">Years</th><th>Fed adding or buying</th><th>Fed not adding</th><th class="l">Reliable difference?</th></tr></thead><tbody>' + q.map(function (t) { return t.halves.map(function (h, i) { return '<tr><th class="n">' + (i ? '' : esc(t.n)) + '</th><td class="l">' + esc(h.n) + '</td><td>' + f(t, h.up) + ' <span class="mut">' + num(h.n_up, 0) + '</span></td><td>' + f(t, h.dn) + ' <span class="mut">' + num(h.n_dn, 0) + '</span></td><td class="l">' + (Math.abs(h.t || 0) >= 2 ? 'Yes' : 'No') + ' <span class="mut">(t ' + num(h.t, 1) + ')</span></td></tr>'; }).join(''); }).join('') + '</tbody></table>';
    var win = q.filter(function (t) { return t.holds; });
    $('fb-test-note').textContent = (win.length ? cap(many(win.length, 'test')) + ' held in both halves of the record.' : 'None of the tests held in both halves of the record, so don’t treat Fed buying as a signal to buy or sell.') + ' Its largest purchases came in crises, when prices were already falling or had just turned, so the good returns during those programmes don’t show that the buying caused them. A difference counts as reliable when t is 2 or more. Small numbers are how many months or days were counted.';
  }

  /* ---------- 12. method ---------- */
  function method() {
    var d = S.doc, li = function (x) { return '<li>' + x + '</li>'; }, m = Object.keys(d.notes || {}), h = '<ul>';
    h += li('<b>These are the Fed’s purchases, not the Treasury’s buybacks.</b> The Fed buys Treasuries from dealers with money it creates. In a buyback the US Treasury buys back its own old bonds and retires them. The buybacks are on <a href="/auctions.html">Treasury auctions</a>.');
    h += li('<b>Purchases.</b> All ' + num(d.count.ops, 0) + ' outright Treasury operations the New York Fed has published since ' + day(d.count.first) + ', by the day they were held and at face value. Securities lending and agency bonds are left out; repo is a loan, not a purchase, and has its own parts of the page.');
    h += li('<b>What it owns</b> is the New York Fed’s own count, every Wednesday at face value plus the inflation added to TIPS. Before July 2003 it is the Federal Reserve’s weekly report of the same line; the two agree wherever both exist.');
    h += li('<b>The plan</b> is the New York Fed’s schedule file and the amounts it announces. Sizes are the most it will buy on that day. Nothing past the last published line is guessed, and only the day of the next schedule is worked out, from its ninth business day rule.');
    h += li('<b>New money or replacement?</b> The split is the one the New York Fed announces for each period. It does not split single operations, so neither does this page.');
    h += li('<b>Not covered:</b> single operations before August 2005 are not in the New York Fed’s public data, so buying before then shows only through what the Fed owned.');
    h += '</ul>' + (m.length ? '<p class="fb-note">Today: ' + m.map(function (k) { return esc(k.replace(/_/g, ' ') + ' ' + d.notes[k]); }).join('; ') + '.</p>' : '');
    h += '<p class="fb-note">Sources: ' + d.sources.map(function (s) { return '<a href="' + esc(s[1]) + '" target="_blank" rel="noopener">' + esc(s[0]) + '</a>'; }).join(' · ') + '</p>';
    $('fb-method').innerHTML = h;
  }

  function get(u) { return fetch(u, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error(u + ' ' + r.status); return r.json(); }); }
  function charts() { plan(); periods(); hist(); months(); days(); flows(); due(); issues(); }
  function start() {
    Promise.all([get('/data/fed-buying.json'), get('/data/fed-buying/history.json')]).then(function (a) {
      S.doc = a[0]; S.h = a[1]; S.now = newYork(new Date());
      hero(); lastDay(); totals(); charts(); progs(); tests(); method();
      var sec = /^#(s-[a-z]+)$/.exec(location.hash || ''); if (sec && $(sec[1]) && $(sec[1]).scrollIntoView) $(sec[1]).scrollIntoView({ block: 'start' });      // the page was empty when the browser looked for it
      document.documentElement.setAttribute('data-fb-ready', '1');
    }).catch(function (e) { $('fb-status').textContent = 'The figures could not be read (' + (e && e.message) + '). Reload in a minute.'; });
    var t; window.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.h) charts(); }, 150); });
    window.addEventListener('hashchange', function () { var s = /^#(s-[a-z]+)$/.exec(location.hash || ''); if (s && $(s[1]) && $(s[1]).scrollIntoView) $(s[1]).scrollIntoView({ block: 'start' }); });
  }
  window.JHFedBuying = { state: function () { return S; }, usd: usd, yoy: yoy, newYork: newYork, today: today, lines: lines, sector: sector, set: function (k, v) { S[k] = v; if (k === 'now') { hero(); lastDay(); } charts(); },
    kit: { C: C, esc: esc, ok: ok, num: num, sg: sg, usd: usd, short: short, plus: plus, pct: pct, cls: cls, ms: ms, addDays: addDays, day: day, dm: dm, mon: mon, wd: wd, cap: cap, many: many, near: near, chips: chips, legend: legend, tip: tip, dot: dot, size: size, grid: grid, years: years, pathOf: pathOf, bars: bars } };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
