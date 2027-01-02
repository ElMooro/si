/* jh-where-to-hide.js 1.0.0 — where-to-hide.html. Reads data/where-to-hide.json (justhodl-where-to-hide, daily) and
   data/where-to-hide/record.json (monthly record since 1998) and, when a name is looked up, data/where-to-hide/all.json.
   Khalid, 2026-12-30: "where to hide for stocks and etfs and asset classes that are the least volatile and they dump the least during any crisis".
   jh-reskin-skip: blue for a gain and orange for a fall were chosen for colour-blind readers and lose that when remapped. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var BASE = '/data/where-to-hide', C1 = '#338ced', C2 = '#e76624', SPC = '#e8ebf1';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var S = { doc: null, rec: null, all: null, mode: 'fall', kind: 'best', sec: '', more: false, group: 'stock', rule: 'calm', cost: 'stock', cmode: 'grown', vmode: 'level', past: null };

  /* ---------- words and numbers ---------- */
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function pct(v, n, plain) { if (!ok(v)) return '–'; n = n == null ? 1 : n; var a = Math.abs(v).toFixed(n), z = +a === 0; return (z || plain && v >= 0 ? '' : v < 0 ? '−' : '+') + a + '%'; }
  function cls(v) { return !ok(v) || Math.abs(v) < 0.05 ? 'mut' : v > 0 ? 'up' : 'dn'; }
  function pc(v, n) { return '<span class="' + cls(v) + '">' + pct(v, n) + '</span>'; }
  function num(v, n) { return ok(v) ? v.toFixed(n || 0) : '–'; }
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : '–'; }
  function mon(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4) : '–'; }
  function many(n) { return ok(n) ? n.toLocaleString('en-US') : '–'; }
  function cents(v) { return ok(v) ? Math.round(v) + '¢' : '–'; }
  function link(t) { return '<a href="/chart.html?s=' + encodeURIComponent(t) + '">' + esc(t) + '</a>'; }
  function near(e, sel) { return e && e.target && e.target.closest ? e.target.closest(sel) : null; }
  function crisisCols(from) { return S.doc.crises.slice(from || 0); }
  /* a crisis in a few letters: its years, with the month when a year had two */
  function heads(cs) {
    var y = cs.map(function (c) { var a = c.d.slice(0, 4), b = c.low.slice(0, 4); return a === b ? a : a + '–' + b.slice(2); });
    return y.map(function (t, k) { return y.filter(function (u) { return u === t; }).length > 1 ? MON[+cs[k].d.slice(5, 7) - 1] + ' ’' + cs[k].d.slice(2, 4) : t; });
  }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="wh-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function keys(id, list) { $(id).innerHTML = list.map(function (x) { return '<span class="wh-key"><i style="background:' + x[1] + '"></i>' + esc(x[0]) + '</span>'; }).join(''); }
  function tip(html, e) {
    var t = $('wh-tip');
    if (!html) { t.hidden = true; return; }
    t.innerHTML = html; t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > window.innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }

  /* ---------- the heat table ---------- */
  function mix(a, b, t) { return 'rgb(' + a.map(function (v, k) { return Math.round(v + (b[k] - v) * t); }).join(',') + ')'; }
  function heat(v) { var z = [22, 25, 31]; if (!ok(v)) return 'transparent'; return mix(z, v > 0 ? [31, 106, 188] : [184, 74, 14], Math.pow(Math.min(1, Math.abs(v) / 50), .6)); }
  function cell(x, c) {
    if (!x) return '<td class="h"><i class="mut" data-c="' + esc(c.id) + '">·</i></td>';
    var v = S.mode === 'dip' ? x[1] : x[0];
    return '<td class="h"><i data-c="' + esc(c.id) + '" data-f="' + x[0] + '" data-p="' + x[1] + '" style="background:' + heat(v) + ';color:#fff">' + (ok(v) ? (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(Math.abs(v) < 9.95 ? 1 : 0) : '–') + '</i></td>';
  }
  function heatTable(rows, cs, o) {
    var hs = heads(cs), h = '<table class="wh-t" data-heat="1"><thead><tr><th class="n">' + esc(o.name) + '</th><th>Score</th><th>Per $1</th><th>Swings</th><th>Ten years</th>' + cs.map(function (c, k) { return '<th class="h' + (c.big ? ' big' : '') + '" title="' + esc(c.name + ': S&P 500 ' + pct(c.fall) + ', ' + day(c.d) + ' to ' + day(c.low)) + '">' + esc(hs[k]) + (c.open ? '*' : '') + '</th>'; }).join('') + '<th>Swings a year ago</th><th>Last year</th></tr></thead><tbody>';
    rows.forEach(function (x) {
      if (x.head) { h += '<tr class="grp"><th>' + esc(x.head) + '</th><td colspan="' + (cs.length + 6) + '"></td></tr>'; return; }
      h += '<tr' + (x.bench ? ' class="bench"' : '') + ' data-n="' + esc(x.n) + '"><th class="n">' + x.name + '</th><td>' + num(x.score) + '</td><td>' + cents(x.pain) + '</td><td>' + pct(x.swing, 0, true) + '</td><td>' + (ok(x.ann10) ? pct(x.ann10, 1) : '–') + '</td>' + cs.map(function (c, k) { return cell(x.cr && x.cr[k], c); }).join('') + '<td class="mut">' + pct(x.was, 0, true) + '</td><td>' + pc(x.y1, 0) + '</td></tr>';
    });
    return h + '</tbody></table>';
  }
  function row(x, bench) {
    var o = {}; Object.keys(x).forEach(function (k) { o[k] = x[k]; });
    o.bench = bench; o.name = (bench ? 'S&amp;P 500' : link(x.t)) + '<small>' + esc(bench ? 'SPY' : x.n) + lived(x) + '</small>';
    return o;
  }
  function lived(x) { return ok(x.lived) ? ' · ' + x.lived + ' falls' : ''; }
  function sp() { return row(S.doc.sp500, true); }

  /* ---------- 1. today ---------- */
  function mini(title, list) {
    return '<div class="wh-card"><h3>' + title + '</h3><table><thead><tr><th></th><th>Per $1 of S&amp;P dips</th><th>Deepest dip</th><th>A year</th></tr></thead><tbody>' + list.map(function (x) {
      return '<tr' + (x.b ? ' class="bench"' : '') + '><td>' + x.h + '<small>' + esc(x.s) + '</small></td><td>' + cents(x.pain) + '</td><td>' + pct(x.deep, 0) + '</td><td>' + pct(x.a, 1) + '</td></tr>';
    }).join('') + '</tbody></table></div>';
  }
  function kindBest() {
    return S.doc.kinds.map(function (k) { var x = k.rows[0], o = {}; Object.keys(x).forEach(function (q) { o[q] = x[q]; }); o.k = k.k; o.kn = k.n; return o; });
  }
  function today() {
    var d = S.doc, a = d.assets.filter(function (x) { return !x.gone; }), s5 = a[0], by = {}, open = d.crises.filter(function (c) { return c.open; })[0], say = [], kb = kindBest();
    a.forEach(function (x) { by[x.id] = x; });
    var best = a.slice(1), bonds = by.LONG, gold = by.GOLD, i22 = d.crises.map(function (c) { return c.d.slice(0, 7); }).indexOf('2022-01');
    say.push('<b>Nothing here is safe for certain, but ' + (best[0].id === 'BILLS' ? 'cash in Treasury bills' : esc(low(best[0].n))) + ' came closest: ' + (best[0].held === best[0].lived ? 'it lost nothing in any of the ' + best[0].lived + ' falls' : 'it held or rose in ' + best[0].held + ' of ' + best[0].lived + ' falls') + ' of the S&amp;P 500 since 1987.</b>');
    if (bonds && i22 >= 0 && bonds.cr[i22]) say.push('The hiding place changes with the crisis. Long Treasuries rose in ' + bonds.rose + ' of ' + bonds.lived + ' falls, but lost ' + Math.abs(bonds.cr[i22][0]).toFixed(0) + '% in 2022, more than the S&amp;P 500’s ' + Math.abs(s5.cr[i22][0]).toFixed(0) + '%.' + (gold ? ' Gold rose in ' + gold.rose + ' of ' + gold.lived + '.' : ''));
    if (open) say.push('A fall is open now: the S&amp;P 500 dropped ' + Math.abs(open.fall).toFixed(1) + '% from ' + day(open.d) + ' to ' + day(open.low) + ' and has not made a new one-year high since. ' + inside(a, d.crises.length - 1));
    $('wh-read').innerHTML = say.map(function (x) { return '<p>' + x + '</p>'; }).join('');
    $('wh-today-sub').textContent = 'closing prices of ' + day(d.as_of);
    $('wh-status').textContent = 'Closing prices of ' + day(d.as_of) + ' · ' + many(d.counts.stocks_ranked) + ' stocks, ' + many(d.counts.funds_ranked) + ' ETFs and ' + a.length + ' asset classes ranked · ' + d.crises.length + ' falls of the S&P 500 since 1987';
    var bench = { h: 'S&amp;P 500', s: 'the yardstick', b: true };
    var ta = [{ h: bench.h, s: bench.s, b: true, pain: 100, deep: s5.deep, a: s5.ann }].concat(best.slice(0, 5).map(function (x) { return { h: esc(x.n), s: x.buy + lived(x), pain: x.pain, deep: x.deep, a: x.ann }; }));
    var one = function (l) { return kb.filter(function (x) { return l.indexOf(x.k) >= 0; })[0]; }, pick = [['cash'], ['tshort'], ['ig', 'muni', 'tips', 'tlong'], ['guard', 'alt'], ['lowvol', 'staples', 'utilities', 'health', 'dividend']].map(one).filter(Boolean);
    var tf = [{ h: bench.h, s: 'SPY', b: true, pain: 100, deep: d.sp500.deep, a: d.sp500.ann10 }].concat(pick.map(function (x) { return { h: link(x.t), s: x.kn + lived(x), pain: x.pain, deep: x.deep, a: x.ann10 }; }));
    var ts = [tf[0]].concat(d.stocks.slice(0, 5).map(function (x) { return { h: link(x.t), s: x.n + lived(x), pain: x.pain, deep: x.deep, a: x.ann10 }; }));
    $('wh-top').innerHTML = mini('Asset classes <span class="mut">· a year since 1998</span>', ta) + mini('ETFs, the best of five kinds <span class="mut">· a year, last ten</span>', tf) + mini('Stocks <span class="mut">· a year, last ten</span>', ts);
    $('wh-today-note').innerHTML = '“Per $1” adds up how deep a thing dipped in every fall it lived through: 40¢ means it dipped 40 cents for each dollar of the S&amp;P 500’s dips. The score is the average of that, its single deepest dip and its swings of the last year, each against the S&amp;P 500; 100 is the S&amp;P 500 and lower hides better.';
  }
  /* what held in the fall that is still open, from the high to the low so far */
  function inside(a, k) {
    var v = a.slice(1).filter(function (x) { return x.cr[k]; }).sort(function (p, q) { return q.cr[k][0] - p.cr[k][0]; }), up = v.filter(function (x) { return x.cr[k][0] > 0; }).slice(0, 3), gold = v.filter(function (x) { return x.id === 'GOLD'; })[0], w = function (x) { return esc(low(x.n.replace(/, .*years/, ''))) + ' ' + pct(x.cr[k][0], 0); };
    if (!up.length) return 'Nothing on this list rose on the way down.';
    return 'On the way down ' + up.map(w).join(', ').replace(/, ([^,]*)$/, ' and $1') + ' held up best' + (gold && gold.cr[k][0] < 0 ? '; gold did not, ' + pct(gold.cr[k][0], 0) : '') + '.';
  }
  function low(s) { return /^(US |Treas|Swiss|Japan|S&P)/.test(s) ? s : s.charAt(0).toLowerCase() + s.slice(1); }

  /* ---------- 2. asset classes ---------- */
  function drawAssets() {
    var d = S.doc, a = d.assets.filter(function (x) { return !x.gone; });
    chips('wh-a-mode', [['fall', 'From the S&P 500’s high to its low'], ['dip', 'Deepest dip on the way']], S.mode, function (k) { S.mode = k; drawAssets(); drawFunds(); drawStocks(); find(); });
    $('wh-a-key').innerHTML = '<span>−50%</span><i style="background:linear-gradient(90deg,' + [-50, -25, -8, 0, 8, 25, 50].map(heat).join(',') + ')"></i><span>+50%</span><span>· not trading yet, * still open</span>';
    $('wh-assets').innerHTML = heatTable(a.map(function (x, k) { var o = {}; Object.keys(x).forEach(function (q) { o[q] = x[q]; }); o.bench = !k; o.name = esc(x.n) + '<small>' + esc(x.buy) + lived(x) + '</small>'; return o; }), d.crises, { name: 'Asset class' });
    var gone = d.assets.filter(function (x) { return x.gone; });
    $('wh-a-note').innerHTML = 'Each column is one fall of 10% or more of the S&amp;P 500; the name of the crisis and its dates show when you point at a cell. “Swings” is how much a thing moves in a usual year, now and a year ago. Before a fund existed its line is an older fund or index of the same kind.' + (gone.length ? ' No data today for ' + gone.map(function (x) { return esc(low(x.n)); }).join(', ') + '.' : '');
  }

  /* ---------- 3. what each paid ---------- */
  function box(id) { var el = $(id), w = Math.max(300, el.clientWidth || 900), h = Math.max(220, el.clientHeight || 340); el.setAttribute('viewBox', '0 0 ' + w + ' ' + h); return { el: el, w: w, h: h }; }
  function steps(a, b, n) { var s = (b - a) / n, p = Math.pow(10, Math.floor(Math.log(s) / Math.LN10)), m = s / p, q = (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * p, o = []; for (var v = Math.ceil(a / q) * q; v <= b + 1e-9; v += q) o.push(Math.round(v * 1e6) / 1e6); return o; }
  function dots() {
    var b = box('wh-dots'), v = S.doc.assets.filter(function (x) { return !x.gone && ok(x.pain) && ok(x.ann) && x.pain <= 170 && x.from <= '2003-12-31'; }), L = 44, R = 16, T = 18, B = 40;
    var x1 = Math.max.apply(null, v.map(function (z) { return z.pain; })) * 1.06, ys = v.map(function (z) { return z.ann; }), y0 = Math.min(0, Math.min.apply(null, ys)) - .6, y1 = Math.max.apply(null, ys) + 1;
    var X = function (z) { return L + z / x1 * (b.w - L - R); }, Y = function (z) { return T + (y1 - z) / (y1 - y0) * (b.h - T - B); }, h = '', put = [];
    steps(y0, y1, 5).forEach(function (t) { h += '<line class="g" x1="' + L + '" x2="' + (b.w - R) + '" y1="' + Y(t) + '" y2="' + Y(t) + '"/><text x="' + (L - 6) + '" y="' + (Y(t) + 4) + '" text-anchor="end">' + t + '%</text>'; });
    steps(0, x1, 6).forEach(function (t) { h += '<text x="' + X(t) + '" y="' + (b.h - B + 18) + '" text-anchor="middle">' + t + '¢</text>'; });
    h += '<text x="' + (L + (b.w - L - R) / 2) + '" y="' + (b.h - 6) + '" text-anchor="middle">Dipped, for each dollar the S&amp;P 500 dipped</text><text x="' + L + '" y="11">Earned a year since 1998</text>';
    v.forEach(function (z) { put.push([X(z.pain) - 6, Y(z.ann) - 6, 12, 12]); });
    v.slice().sort(function (p, q) { return p.pain - q.pain; }).forEach(function (z) {
      var spx = z.id === 'SP500', cx = X(z.pain), cy = Y(z.ann), t = z.n.replace(/ \(.*| in one fund|US real estate.*/g, function (m) { return /^US real/.test(m) ? 'Real estate' : ''; }).replace('Investment-grade company bonds', 'Company bonds').replace('Inflation-protected Treasuries', 'Inflation bonds').replace('Government-backed mortgages', 'Mortgages').replace('Developed markets outside the US', 'Stocks abroad').replace('US dollar against big currencies', 'Dollar').replace('Gold, bonds, cash and stocks', 'Permanent mix').replace(/, .*years/, '').replace('Cash: Treasury bills', 'Cash'), w = t.length * 6.7, spot = null;
      [[9, 4], [-9 - w, 4], [-w / 2, -9], [-w / 2, 19], [0, -9], [0, 19], [-w, -9], [-w, 19], [9, -5], [9, 13]].some(function (p) {
        var r = [cx + p[0], cy + p[1] - 10, w, 13];
        if (r[0] < L || r[0] + w > b.w || put.some(function (q) { return r[0] < q[0] + q[2] && q[0] < r[0] + r[2] && r[1] < q[1] + q[3] && q[1] < r[1] + r[3]; })) return false;
        spot = r; return true;
      });
            h += '<circle data-a="' + z.id + '" cx="' + cx + '" cy="' + cy + '" r="5.5" fill="' + (spx ? SPC : C1) + '" stroke="#0b0c0f" stroke-width="2"/><circle data-a="' + z.id + '" cx="' + cx + '" cy="' + cy + '" r="13" fill="transparent"/>';
      if (spot) { put.push(spot); h += '<text class="v" x="' + spot[0] + '" y="' + (spot[1] + 10) + '" pointer-events="none">' + esc(t) + '</text>'; }
    });
    b.el.innerHTML = h;
    $('wh-dots-note').innerHTML = 'The best place to be is the upper left: small dips and good pay. ' + S.doc.assets.filter(function (x) { return !x.gone && x.from > '2003-12-31'; }).map(function (x) { return esc(x.n); }).join(', ') + ' are left out: their record starts after 2003.';
  }
  function goodBad() {
    var a = S.doc.assets.filter(function (x) { return !x.gone && ok(x.good) && ok(x.bad) && x.n_bad === S.doc.assets[0].n_bad; }), lo = -30, hi = 35, s5 = S.doc.assets[0];
    a = [a[0]].concat(a.slice(1).sort(function (p, q) { return q.bad - p.bad; }));
    $('wh-gb-sub').textContent = 'average of the ' + s5.n_good + ' years the S&P 500 gained 10% or more, and of the ' + s5.n_bad + ' it lost money, since 1998';
    keys('wh-gb-key', [['S&P 500 up 10% or more', C1], ['S&P 500 down', C2]]);
    a.forEach(function (x) { lo = Math.min(lo, x.bad - 4); hi = Math.max(hi, x.good + 4); });
    $('wh-gb').innerHTML = a.map(function (x) {
      var P = function (v) { return (100 * (v - lo) / (hi - lo)).toFixed(2) + '%'; }, l = Math.min(x.good, x.bad), r = Math.max(x.good, x.bad), g = x.good >= x.bad;
      return '<div class="wh-row" data-gb="' + x.id + '"><div><b' + (x.id === 'SP500' ? ' style="color:var(--acc)"' : '') + '>' + esc(x.n) + '</b></div><svg role="img" aria-label="' + esc(x.n + ': good years ' + pct(x.good) + ', bad years ' + pct(x.bad)) + '"><line x1="' + P(0) + '" x2="' + P(0) + '" y1="0" y2="24" stroke="#3a404c"/><line x1="' + P(l) + '" x2="' + P(r) + '" y1="12" y2="12" stroke="#3a404c" stroke-width="2"/><circle cx="' + P(x.good) + '" cy="12" r="5" fill="' + C1 + '"/><circle cx="' + P(x.bad) + '" cy="12" r="5" fill="' + C2 + '"/><text x="' + P(l) + '" dx="-9" y="16" text-anchor="end">' + pct(g ? x.bad : x.good, 0) + '</text><text x="' + P(r) + '" dx="9" y="16">' + pct(g ? x.good : x.bad, 0) + '</text></svg></div>';
    }).join('');
  }

  /* ---------- 4. ETFs, 5. stocks ---------- */
  function drawFunds() {
    var d = S.doc, cs = crisisCols(d.names_from), list = [['best', 'Best of each kind']].concat(d.kinds.map(function (k) { return [k.k, k.n + ' ' + k.count]; }));
    chips('wh-f-kind', list, S.kind, function (k) { S.kind = k; drawFunds(); });
    $('wh-f-sub').textContent = many(d.counts.funds_ranked) + ' ranked; each lived through at least ' + d.need + ' falls, Covid and 2022 among them';
    var rows = S.kind === 'best' ? kindBest().map(function (x) { var o = row(x); o.name = link(x.t) + '<small>' + esc(x.kn) + lived(x) + ' · ' + esc(x.n) + '</small>'; return o; }) : d.kinds.filter(function (k) { return k.k === S.kind; })[0].rows.map(function (x) { return row(x); });
    $('wh-funds').innerHTML = heatTable([sp()].concat(rows), cs, { name: 'ETF' });
    $('wh-f-note').innerHTML = 'Funds that bet on a fall or borrow to move faster are set aside: they are trades, not places to wait. The kind is read from the fund’s name, so a few may sit in the wrong group.';
  }
  function drawStocks() {
    var d = S.doc, cs = crisisCols(d.names_from), secs = d.sectors.map(function (x) { return x.n; }).filter(function (n) { return d.stocks.some(function (x) { return x.sector === n; }); });
    chips('wh-s-sec', [['', 'All sectors']].concat(secs.map(function (n) { return [n, n]; })), S.sec, function (k) { S.sec = k; drawStocks(); });
    $('wh-s-sub').textContent = many(d.counts.stocks_ranked) + ' worth $1 billion or more that lived through at least ' + d.need + ' falls; ' + many(d.counts.stocks_calmer) + ' hide better than the S&P 500';
    var v = d.stocks.filter(function (x) { return !S.sec || x.sector === S.sec; }), n = S.more ? v.length : 15;
    $('wh-stocks').innerHTML = heatTable([sp()].concat(v.slice(0, n).map(function (x) { var o = row(x); return o; })), cs, { name: 'Stock' });
    var m = $('wh-s-more'); m.hidden = v.length <= 15; m.textContent = S.more ? 'Show 15' : 'Show all ' + v.length; m.onclick = function () { S.more = !S.more; drawStocks(); };
    $('wh-sectors').innerHTML = '<table class="wh-t"><thead><tr><th class="n">Sector</th><th>Score</th><th>Per $1</th><th>Swings</th><th>Ten years, a year</th><th>Better than the S&amp;P 500</th><th>Best hider</th></tr></thead><tbody><tr class="bench"><th class="n">S&amp;P 500</th><td>100</td><td>100¢</td><td>' + pct(d.sp500.swing, 0, true) + '</td><td>' + pct(d.sp500.ann10) + '</td><td>–</td><td>–</td></tr>' + d.sectors.map(function (x) { return '<tr><th class="n">' + esc(x.n) + '</th><td>' + num(x.med.score) + '</td><td>' + cents(x.med.pain) + '</td><td>' + pct(x.med.swing, 0, true) + '</td><td>' + pct(x.med.ann10) + '</td><td>' + x.top + ' of ' + x.count + '</td><td>' + link(x.best) + '</td></tr>'; }).join('') + '</tbody></table>';
  }

  /* ---------- 6. look up ---------- */
  function find() {
    var q = $('wh-q').value.trim().toUpperCase(), el = $('wh-found');
    if (!q) { el.innerHTML = ''; return; }
    if (!S.all) { el.innerHTML = '<p class="wh-note">Reading every name…</p>'; get('/all.json').then(function (d) { S.all = d; find(); }, function () { el.innerHTML = '<p class="wh-note">The full list could not be read just now.</p>'; }); return; }
    var c = {}; S.all.cols.forEach(function (k, i) { c[k] = i; });
    var hit = S.all.rows.filter(function (x) { return x[0] === q; }).concat(S.all.rows.filter(function (x) { return x[0] !== q && (x[0].indexOf(q) === 0 || String(x[c.n]).toUpperCase().indexOf(q) >= 0); })).slice(0, 12);
    if (!hit.length) { el.innerHTML = '<p class="wh-note">No match. Stocks under $1 billion, funds that hardly trade, funds that borrow or bet on falls, and names listed for less than a year are not here.</p>'; return; }
    var idx = S.all.crises, cs = S.doc.crises.filter(function (x) { return idx.indexOf(x.id) >= 0; });
    el.innerHTML = '<div class="wh-scroll">' + heatTable([sp()].concat(hit.map(function (x) { var o = {}; S.all.cols.forEach(function (k, i) { o[k] = x[i]; }); o = row(o); if (!o.ranked) o.name = link(o.t) + '<small>' + esc(o.n) + ' · too young to rank</small>'; return o; })), cs, { name: 'Name' }) + '</div>';
  }

  /* ---------- 7. the test ---------- */
  function pair(t, k) { return t.crises.filter(function (x) { return x.rules && x.rules[k]; }); }
  function test() {
    var r = S.rec, st = r.test.stock, say = [], v = pair(st, 'calm'), closed = v.filter(function (x) { return !crisis(x.id).open; }), won = closed.filter(function (x) { return x.rules.calm.med > x.all.med; }), covid = v.filter(function (x) { return x.id.slice(0, 7) === '2020-02'; })[0], late = r.chosen.stock, sx = {};
    r.crises.forEach(function (c, k) { sx[c.id] = r.spx[k][0]; });
    var beat = closed.filter(function (x) { return x.rules.calm.med > sx[x.id]; });
    say.push('<b>' + (won.length > .7 * closed.length ? 'So far, yes.' : 'Not reliably.') + ' The calmest fifth of large stocks, picked on the day of the high, fell less than the middle stock in ' + won.length + ' of ' + closed.length + ' crises, and less than the S&amp;P 500 in ' + beat.length + '.</b>');
    if (late) say.push('The rule was chosen on the crises up to 2011. Since then its picks fell ' + num(late.late[late.rule]) + ' points less than the middle stock on average.');
    if (covid) say.push('It nearly failed in Covid: the calm stocks lost ' + Math.abs(covid.rules.calm.med).toFixed(0) + '% against ' + Math.abs(covid.all.med).toFixed(0) + '%, and only ' + num(covid.rules.calm.less) + ' in 100 fell less than the S&amp;P 500. When everything was sold at once, cash, Treasuries and the dollar held.');
    $('wh-test-read').innerHTML = say.map(function (x) { return '<p style="margin:0 0 6px;font-size:14px;line-height:1.55;max-width:1040px">' + x + '</p>'; }).join('');
    drawTest();
    var g = [['stock', 'Stocks'], ['stockfund', 'Stock ETFs'], ['fund', 'All ETFs']].filter(function (x) { return r.chosen[x[0]]; });
    $('wh-rules').innerHTML = '<table class="wh-t"><thead><tr><th class="n">Rule, known on the day of the high</th>' + g.map(function (x) { return '<th>' + x[1] + ', to 2011</th><th>since</th>'; }).join('') + '</tr></thead><tbody>' + r.rules.map(function (q) {
      return '<tr><th class="n" style="white-space:normal">' + esc(q[1]) + '</th>' + g.map(function (x) { var c = r.chosen[x[0]], b = c.rule === q[0]; return '<td>' + (b ? '<b>' : '') + num(c.early[q[0]], 1) + (b ? ' ✓</b>' : '') + '</td><td>' + num(c.late[q[0]], 1) + '</td>'; }).join('') + '</tr>';
    }).join('') + '</tbody></table><p class="wh-note" style="padding:0 10px 10px">✓ is the rule that did best on the early crises. Every rule helped; none stands far ahead, so the score on this page uses the same three things as the average rule: swings, dips in past crises and the worst of them.</p>';
  }
  function crisis(id) { return S.doc.crises.filter(function (c) { return c.id === id; })[0] || S.rec.crises.filter(function (c) { return c.id === id; })[0]; }
  function drawTest() {
    var r = S.rec, t = r.test[S.group], rows = pair(t, S.rule), lo = -5, hi = 5;
    chips('wh-t-group', Object.keys(r.test).map(function (k) { return [k, r.test[k].name]; }), S.group, function (k) { S.group = k; drawTest(); });
    chips('wh-t-rule', r.rules.map(function (x) { return [x[0], { calm: 'Lowest swings', bad: 'Best on bad days', past: 'Best in past crises', floor: 'Smallest fall in 3 years', mix: 'Average of three' }[x[0]]]; }), S.rule, function (k) { S.rule = k; drawTest(); });
    keys('wh-t-key', [['Picked beforehand: the best fifth by this rule', C1], ['Everything in the group', C2], ['S&P 500', SPC]]);
    var spx = {}; r.crises.forEach(function (c, k) { spx[c.id] = r.spx[k][0]; });
    rows.forEach(function (x) { lo = Math.min(lo, x.rules[S.rule].med, x.all.med, spx[x.id]); hi = Math.max(hi, x.rules[S.rule].med, x.all.med); });
    lo -= 5; hi += 6;
    var P = function (v) { return (100 * (v - lo) / (hi - lo)).toFixed(2) + '%'; };
    $('wh-test').innerHTML = rows.map(function (x) {
      var a = x.rules[S.rule], c = crisis(x.id), l = Math.min(a.med, x.all.med), h = Math.max(a.med, x.all.med);
      return '<div class="wh-row" data-t="' + esc(x.id) + '"><div><b>' + esc(c.name) + '</b>' + (c.open ? '<small>still open</small>' : '') + '</div><svg role="img" aria-label="' + esc(c.name + ': picked ' + pct(a.med) + ', all ' + pct(x.all.med)) + '"><line x1="' + P(0) + '" x2="' + P(0) + '" y1="0" y2="24" stroke="#3a404c"/><line x1="' + P(l) + '" x2="' + P(h) + '" y1="12" y2="12" stroke="#3a404c" stroke-width="2"/><rect x="' + P(spx[x.id]) + '" y="4" width="2" height="16" fill="' + SPC + '"/><circle cx="' + P(x.all.med) + '" cy="12" r="5" fill="' + C2 + '"/><circle cx="' + P(a.med) + '" cy="12" r="5" fill="' + C1 + '"/><text x="' + P(h) + '" dx="9" y="16">' + pct(h, 0) + '</text></svg></div>';
    }).join('');
    $('wh-t-note').innerHTML = 'Each dot is the middle name of its group, from the S&amp;P 500’s high to its low, dividends counted. Names that stopped trading on the way are in, at their last price.';
  }

  /* ---------- 8. cost, 9. calm: lines ---------- */
  function lines(id, xs, sets, o) {
    var b = box(id), L = 50, R = 64, T = 12, B = 24, all = []; sets.forEach(function (s) { s.v.forEach(function (v) { if (ok(v)) all.push(v); }); });
    var y0 = Math.min.apply(null, all), y1 = Math.max.apply(null, all), f = o.log ? Math.log : function (v) { return v; };
    if (!o.log) { var pad = (y1 - y0) * .06; y0 = o.zero ? Math.min(0, y0) : y0 - pad; y1 += pad; }
    var X = function (i) { return L + i / Math.max(1, xs.length - 1) * (b.w - L - R); }, Y = function (v) { return T + (f(y1) - f(v)) / (f(y1) - f(y0)) * (b.h - T - B); }, h = '';
    (o.log ? [50, 100, 200, 400, 800, 1600, 3200].filter(function (v) { return v >= y0 && v <= y1; }) : steps(y0, y1, 5)).forEach(function (t) { h += '<line class="' + (t === 0 ? 'z' : 'g') + '" x1="' + L + '" x2="' + (b.w - R) + '" y1="' + Y(t) + '" y2="' + Y(t) + '"/><text x="' + (L - 6) + '" y="' + (Y(t) + 4) + '" text-anchor="end">' + o.fmt(t) + '</text>'; });
    var seen = {}, every = b.w < 560 ? 8 : 4;
    xs.forEach(function (m, i) { var y = m.slice(0, 4); if (seen[y]) return; seen[y] = 1; if (+y % every === 0) h += '<text x="' + X(i) + '" y="' + (b.h - 7) + '" text-anchor="middle">' + y + '</text>'; });
    S.doc.crises.forEach(function (c) { if (!c.big) return; var i = at(xs, c.d), j = at(xs, c.low); if (i >= 0 && c.d.slice(0, 7) >= xs[0]) h += '<rect x="' + X(i) + '" y="' + T + '" width="' + Math.max(2, X(j) - X(i)) + '" height="' + (b.h - T - B) + '" fill="#ffffff" opacity=".055"/>'; });
    var ends = [];
    sets.forEach(function (s) { var p = '', pen = 'M'; s.v.forEach(function (v, i) { if (!ok(v)) { pen = 'M'; return; } p += pen + X(i).toFixed(1) + ' ' + Y(v).toFixed(1); pen = 'L'; }); h += '<path d="' + p + '" fill="none" stroke="' + s.c + '" stroke-width="2" stroke-linejoin="round"/>'; var k = s.v.length - 1; while (k > 0 && !ok(s.v[k])) k--; ends.push([Y(s.v[k]), o.fmt(s.v[k]), s.c]); });
    ends.sort(function (p, q) { return p[0] - q[0]; }); ends.forEach(function (e, i) { if (i && e[0] < ends[i - 1][0] + 13) e[0] = ends[i - 1][0] + 13; h += '<circle cx="' + (b.w - R + 7) + '" cy="' + e[0] + '" r="3" fill="' + e[2] + '"/><text class="v" x="' + (b.w - R + 13) + '" y="' + (e[0] + 4) + '">' + e[1] + '</text>'; });
    b.el.innerHTML = h + '<line class="z" id="' + id + '-x" y1="' + T + '" y2="' + (b.h - B) + '" visibility="hidden"/>';
    b.el.onpointermove = function (e) {
      var q = b.el.getBoundingClientRect(), i = Math.max(0, Math.min(xs.length - 1, Math.round(((e.clientX - q.left) * b.w / q.width - L) / (b.w - L - R) * (xs.length - 1)))), m = $(id + '-x');
      m.setAttribute('x1', X(i)); m.setAttribute('x2', X(i)); m.setAttribute('visibility', 'visible');
      tip('<b>' + mon(xs[i]) + '</b><br>' + sets.map(function (s) { return '<i style="background:' + s.c + '"></i>' + esc(s.n) + ' ' + (ok(s.v[i]) ? o.fmt(s.v[i]) : '–'); }).join('<br>'), e);
    };
    b.el.onpointerleave = function () { $(id + '-x').setAttribute('visibility', 'hidden'); tip(null); };
  }
  function at(xs, d) { var m = d.slice(0, 7), k = -1; xs.forEach(function (x, i) { if (x <= m) k = i; }); return k; }
  function yoy(v, n) { return v.map(function (x, i) { return i >= n && ok(x) && ok(v[i - n]) ? x - v[i - n] : null; }); }
  function cost() {
    var r = S.rec, c = r.cost[S.cost], s = c.sum, n = S.cost === 'stock' ? 'large stocks' : 'stock ETFs';
    chips('wh-c-group', [['stock', 'Stocks'], ['stockfund', 'Stock ETFs']].filter(function (x) { return r.cost[x[0]]; }), S.cost, function (k) { S.cost = k; cost(); });
    chips('wh-c-mode', [['grown', 'What $100 became'], ['year', 'Return over the last 12 months']], S.cmode, function (k) { S.cmode = k; cost(); });
    var tail = s.late ? ' Since 2011 the calm ones made ' + pct(s.late[0], 1, true) + ' a year and the S&amp;P 500 ' + pct(s.late[2], 1, true) + '.' : '';
    $('wh-c-read').innerHTML = '<b style="color:var(--tx)">In the ' + s.n_good + ' years the S&amp;P 500 gained 10% or more, the calmest fifth of ' + n + ' made ' + pct(s.good[0], 0) + ' against its ' + pct(s.good[2], 0) + '. In the ' + s.n_bad + ' losing years it ' + (s.bad[0] >= 0 ? 'made ' : 'lost ') + pct(Math.abs(s.bad[0]), 0, true) + ' against a loss of ' + pct(Math.abs(s.bad[2]), 0, true) + '.</b> Over the whole time since ' + mon(s.from) + ' it made ' + pct(s.ann[0], 1, true) + ' a year, the S&amp;P 500 ' + pct(s.ann[2], 1, true) + '.' + tail + ' Picked again every month in equal parts, without trading costs.';
    var xs = c.line.map(function (x) { return x[0]; }), col = function (k) { return c.line.map(function (x) { return x[k]; }); }, yr = function (v) { return v.map(function (x, i) { return i >= 12 ? 100 * (x / v[i - 12] - 1) : null; }); }, f = S.cmode === 'year' ? yr : function (v) { return v; };
    keys('wh-c-key', [['Calmest fifth', C1], ['All of the group', C2], ['S&P 500', SPC]]);
    lines('wh-cost', xs, [{ n: 'All of the group', c: C2, v: f(col(2)) }, { n: 'S&P 500', c: SPC, v: f(col(3)) }, { n: 'Calmest fifth', c: C1, v: f(col(1)) }], S.cmode === 'year' ? { fmt: function (v) { return pct(v, 0); } } : { log: true, fmt: function (v) { return '$' + Math.round(v).toLocaleString('en-US'); } });
  }
  function calm() {
    var r = S.rec, d = S.doc, v = r.calm.slice(), now = d.calm_now, m = d.as_of.slice(0, 7);
    if (now && v[v.length - 1][0] < m) v.push([m, now.best, now.stocks, now.sp500]);
    chips('wh-v-mode', [['level', 'Level'], ['yoy', 'Change on a year']], S.vmode, function (k) { S.vmode = k; calm(); });
    keys('wh-v-key', [['Calmest fifth of large stocks', C1], ['Middle of all large stocks', C2], ['S&P 500', SPC]]);
    var col = function (k) { var a = v.map(function (x) { return x[k]; }); return S.vmode === 'yoy' ? yoy(a, 12) : a; };
    lines('wh-calm', v.map(function (x) { return x[0]; }), [{ n: 'Middle of all', c: C2, v: col(2) }, { n: 'S&P 500', c: SPC, v: col(3) }, { n: 'Calmest fifth', c: C1, v: col(1) }], { zero: S.vmode !== 'yoy', fmt: function (x) { return S.vmode === 'yoy' ? (x > 0 ? '+' : x < 0 ? '−' : '') + Math.abs(x).toFixed(0) : Math.round(x) + '%'; } });
    var a = v[v.length - 1], b = v[Math.max(0, v.length - 13)];
    $('wh-v-note').innerHTML = 'The calmest fifth swings at ' + num(a[1]) + '% a year now, ' + num(b[1]) + '% a year ago. Shaded: the big falls. When the blue line jumps, the hiding places are being sold too.';
    var t = function (list, w) { return !list.length ? '<p class="wh-note" style="padding:0 10px 10px">None today.</p>' : '<table class="wh-t"><thead><tr><th class="n">Name</th><th>' + w[0] + '</th><th>' + w[1] + '</th><th>Score</th></tr></thead><tbody><tr class="bench"><th class="n">S&amp;P 500</th><td>' + pct(d.sp500[w[2]], 0, true) + '</td><td>' + pct(d.sp500[w[3]], 0, true) + '</td><td>100</td></tr>' + list.map(function (x) { return '<tr><th class="n">' + link(x.t) + '<small>' + esc(x.n) + '</small></th><td>' + pct(x[w[2]], 0, true) + '</td><td>' + pct(x[w[3]], 0, true) + '</td><td>' + num(x.score) + '</td></tr>'; }).join('') + '</tbody></table>'; };
    $('wh-restless').innerHTML = t(d.restless, ['Last 3 months', 'The year', 'quick', 'swing']);
    $('wh-calmer').innerHTML = t(d.calmer, ['This year', 'A year ago', 'swing', 'was']);
  }

  /* ---------- 10. the past, 11. the young ---------- */
  function past() {
    var r = S.rec, cs = r.crises.slice().reverse(), hs = heads(r.crises).reverse();
    if (!S.past) S.past = cs.filter(function (c) { return !c.open; })[0].id;
    chips('wh-p-crisis', cs.map(function (c, k) { return [c.id, hs[k]]; }), S.past, function (k) { S.past = k; past(); });
    var k = r.crises.map(function (c) { return c.id; }).indexOf(S.past), c = r.crises[k], t = function (q, name) {
      var b = r.best.filter(function (x) { return x.id === S.past && x.k === q; })[0];
      return '<table class="wh-t"><thead><tr><th class="n">' + name + '</th><th>At the low</th><th>Deepest dip</th><th class="l">Today</th></tr></thead><tbody><tr class="bench"><th class="n">S&amp;P 500<small>' + esc(c.name) + '</small></th><td>' + pc(r.spx[k][0]) + '</td><td>' + pct(r.spx[k][1]) + '</td><td></td></tr>' + b.rows.map(function (x) { return '<tr><th class="n">' + (x.gone ? esc(x.t) : link(x.t)) + '<small>' + esc(x.n) + '</small></th><td>' + pc(x.fall) + '</td><td>' + pct(x.dip) + '</td><td class="l mut">' + (x.gone ? 'gone since ' + mon(x.until) : 'trading') + '</td></tr>'; }).join('') + '</tbody></table>';
    };
    $('wh-p-stock').innerHTML = t('stock', 'Large US stocks'); $('wh-p-fund').innerHTML = t('fund', 'ETFs that move with stocks');
    var br = r.broke.filter(function (x) { return x.id === S.past; });
    $('wh-broke').innerHTML = '<table class="wh-t"><thead><tr><th class="n">' + esc(c.name) + '</th><th>Swings before</th><th>At the low</th><th>Deepest dip</th><th class="l">Sector</th><th class="l">Today</th></tr></thead><tbody><tr class="bench"><th class="n">S&amp;P 500</th><td>–</td><td>' + pc(r.spx[k][0], 0) + '</td><td>' + pct(r.spx[k][1], 0) + '</td><td></td><td></td></tr>' + (br.length ? br.map(function (x) { return '<tr><th class="n">' + (x.gone ? esc(x.t) : link(x.t)) + '<small>' + esc(x.n) + '</small></th><td>' + pct(x.swing, 0, true) + '</td><td>' + pc(x.fall, 0) + '</td><td>' + pct(x.dip, 0) + '</td><td class="l mut">' + esc(x.sector || '–') + '</td><td class="l mut">' + (x.gone ? 'gone since ' + mon(x.until) : 'trading') + '</td></tr>'; }).join('') : '<tr><th class="n mut">No record: stock prices start in 1998</th><td colspan="5"></td></tr>') + '</tbody></table>';
  }
  function young() {
    var d = S.doc, cs = crisisCols(d.names_from);
    $('wh-young').innerHTML = heatTable([sp()].concat(d.young.map(function (x) { return row(x); })), cs, { name: 'ETF' });
    $('wh-y-note').innerHTML = 'These funds look calm but have not been through ' + d.need + ' falls with Covid and 2022 among them. A short life is the easiest way to look safe.';
  }

  /* ---------- 12. method ---------- */
  function method() {
    var d = S.doc, r = S.rec, u = r && r.universe;
    $('wh-method').innerHTML = '<ul>' + [
      '<b>A crisis</b> is every fall of 10% or more of the S&amp;P 500 from its highest close of the past year to the lowest close before the next such high. Nobody picks them. There are ' + d.crises.length + ' since 1987.',
      '<b>Score</b>: the average of three figures against the S&amp;P 500’s own: all dips added up, the single deepest dip, and swings of the last year. 100 is the S&amp;P 500.',
      '<b>Dips and falls</b> count dividends. A dip is measured from the thing’s own best close inside the crisis, so a crash that healed before the low still shows.',
      '<b>Ranked</b>: stocks worth $1 billion or more trading $3 million a day, ETFs trading $0.5 million a day, that lived through at least ' + d.need + ' falls, Covid and 2022 among them. ' + many(d.counts.pinned) + ' stocks that hardly move because someone is buying the company are left out.',
      u ? '<b>The test</b> uses ' + many(u.stock) + ' stocks and ' + many(u.fund) + ' funds that ever traded since 1998, of which ' + many(u.stock - u.stock_live) + ' and ' + many(u.fund - u.fund_live) + ' are gone, so the failures are in it. Stocks are the 1,500 largest of that day.' : '',
      '<b>Limits</b>: today’s lists hold only names that survived, which flatters them; the test does not have that fault. Few big crises exist, and each was different: bonds hid people in 2008 and hurt them in 2022. Spreads and taxes are not counted.',
      '<b>Sources</b>: Sharadar (stocks and ETFs, dead ones included), Financial Modeling Prep (older funds, gold, indexes), Federal Reserve through FRED (Treasury yields, bills, yen, franc, oil). The daily list is redone after each close; the record behind the test once a month' + (r ? ', last on ' + day(r.built) : '') + '.',
      'Past crises only. This is information, not advice.'].filter(Boolean).map(function (x) { return '<li>' + x + '</li>'; }).join('') + '</ul>';
  }

  /* ---------- hover ---------- */
  function hover(e) {
    var i = near(e, 'td.h i[data-c]'), a = near(e, '[data-a]'), t = near(e, '[data-t]'), g = near(e, '[data-gb]');
    if (i) {
      var c = crisis(i.getAttribute('data-c')), n = i.parentNode.parentNode.getAttribute('data-n');
      tip('<b>' + esc(n) + '</b><br>' + esc(c.name) + '<br><span class="mut">' + day(c.d) + ' to ' + day(c.low) + (c.open ? ', still open' : '') + '</span><br>' + (i.hasAttribute('data-f') ? 'From high to low ' + pct(+i.getAttribute('data-f')) + '<br>Deepest dip ' + pct(+i.getAttribute('data-p')) + '<br>' : 'Not trading then<br>') + 'S&amp;P 500 ' + pct(c.fall), e); return;
    }
    if (a) { var x = S.doc.assets.filter(function (q) { return q.id === a.getAttribute('data-a'); })[0]; tip('<b>' + esc(x.n) + '</b><br>Dipped ' + cents(x.pain) + ' for each dollar of the S&amp;P 500<br>Earned ' + pct(x.ann) + ' a year since 1998<br>Rose in ' + x.rose + ' of ' + x.lived + ' falls' + (x.note ? '<br><span class="mut">' + esc(x.note) + '</span>' : ''), e); return; }
    if (t && S.rec) {
      var y = S.rec.test[S.group].crises.filter(function (q) { return q.id === t.getAttribute('data-t'); })[0], z = y.rules[S.rule];
      tip('<b>' + esc(crisis(y.id).name) + '</b><br><i style="background:' + C1 + '"></i>Picked ' + pct(z.med) + ' <span class="mut">' + z.n + ' names</span><br><i style="background:' + C2 + '"></i>All ' + pct(y.all.med) + ' <span class="mut">' + y.all.n + ' names</span><br>Fell less than the S&amp;P 500: ' + num(z.less) + ' in 100, all ' + num(y.all.less) + '<br>Lost half or more: ' + num(z.half) + ' in 100, all ' + num(y.all.half), e); return;
    }
    if (g) { var w = S.doc.assets.filter(function (q) { return q.id === g.getAttribute('data-gb'); })[0]; tip('<b>' + esc(w.n) + '</b><br><i style="background:' + C1 + '"></i>Good years ' + pct(w.good) + '<br><i style="background:' + C2 + '"></i>Losing years ' + pct(w.bad), e); return; }
    if (!near(e, 'svg.wh-svg')) tip(null);
  }

  function get(p) { return fetch(BASE + p + (p.indexOf('?') < 0 ? '?t=' + Math.floor(Date.now() / 3e5) : '')).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
  function draw() {
    today(); drawAssets(); dots(); goodBad(); drawFunds(); drawStocks(); young(); method();
    if (S.rec) { test(); cost(); calm(); past(); }
  }
  function start() {
    Promise.all([get('.json'), get('/record.json').then(null, function () { return null; })]).then(function (x) {
      S.doc = x[0]; S.rec = x[1];
      if (!S.rec) ['s-test', 's-cost', 's-calm', 's-past'].forEach(function (id) { $(id).hidden = true; });
      draw();
      document.documentElement.setAttribute('data-wh-ready', '1');
      if (location.hash) { var el = document.querySelector(location.hash); if (el) el.scrollIntoView(); }
    }, function (e) { $('wh-status').textContent = 'The hiding places could not be read just now (' + e.message + '). They are tried again when you reload.'; document.documentElement.setAttribute('data-wh-ready', 'error'); });
    document.addEventListener('pointermove', hover); document.addEventListener('scroll', function () { tip(null); }, true);
    var q = $('wh-q'), timer; q.addEventListener('input', function () { clearTimeout(timer); timer = setTimeout(find, 180); });
    var w = window.innerWidth, late; window.addEventListener('resize', function () { if (window.innerWidth === w || !S.doc) return; w = window.innerWidth; clearTimeout(late); late = setTimeout(function () { dots(); if (S.rec) { cost(); calm(); } }, 200); });
  }
  window.JHWhereToHide = { state: S, heads: heads, heat: heat, pct: pct };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
