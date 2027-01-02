/* jh-investor-styles.js 1.0.0 — investor-styles.html. Reads data/investor-styles.json, data/investor-styles/record.json and, on request,
   data/investor-styles/trades.json (justhodl-investor-styles): what thirteen famous investors' published rules own today, the
   principle behind every purchase and sale, and how the same rules did since 2000. Styles, never the investors' own picks.
   jh-reskin-skip: the asset-class colours were checked for colour-blind readers in this order and lose that when remapped. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var CLASSES = [['US stocks', '#338ced'], ['World stocks', '#e76624'], ['Bonds', '#00a888'], ['Gold and silver', '#d28e05'], ['Commodities', '#d55f9b'], ['Currencies', '#5a9e1f'], ['Bitcoin', '#9085e9'], ['Bets on falls', 'repeating-linear-gradient(135deg,#c9ced8 0 3px,#2a2f3a 3px 7px)'], ['Cash (Treasury bills)', '#3a404c']];
  var HOW = { own: 'His own words', quoted: 'His own words, read in someone else’s book or article', reported: 'Told by others, not in his own words', ours: 'Our own translation' };
  var VERDICT = { beat: ['Beat the S&P 500', 'good', 'More than the S&P 500 over the whole time and since 2011, and hardly by chance'], ahead: ['Ahead, but not since 2011', '', 'More than the S&P 500 since 2000, less since 2011'], safer: ['Less return, smaller falls', '', 'Behind the S&P 500 in return, ahead for the risk taken, with much smaller falls'], weak: ['Weak', 'bad', 'Behind the S&P 500 and not safer enough to make up for it'], untested: ['Not tested', '', ''] };
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var S = { doc: null, rec: null, trades: null, one: 'buffett', line: 'grown', all: false };

  /* ---------- words and numbers ---------- */
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function pct(v, n, plain) { if (!ok(v)) return '–'; n = n == null ? 1 : n; var a = Math.abs(100 * v).toFixed(n), z = +a === 0; return (z || plain && v >= 0 ? '' : v < 0 ? '−' : '+') + a + '%'; }
  function cls(v) { return !ok(v) || Math.abs(v) < 0.0005 ? 'mut' : v > 0 ? 'up' : 'dn'; }
  function pc(v, n) { return '<span class="' + cls(v) + '">' + pct(v, n) + '</span>'; }
  function usd(v) { return !ok(v) ? '–' : '$' + v.toLocaleString('en-US', v < 1000 ? { minimumFractionDigits: 2, maximumFractionDigits: 2 } : { maximumFractionDigits: 0 }); }
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : '–'; }
  function mon(d) { return MON[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4); }
  function many(n, w) { return (n === 0 ? 'no' : n) + ' ' + w + (n === 1 ? '' : 's'); }
  function sym(t) { return t === 'BTCUSD' ? 'Bitcoin' : t; }
  function link(t) { return '<a href="/chart.html?s=' + encodeURIComponent(t) + '">' + esc(sym(t)) + '</a>'; }
  function near(e, sel) { return e && e.target && e.target.closest ? e.target.closest(sel) : null; }
  function st(id) { return S.doc.styles[id]; }
  function rec(id) { return S.rec && S.rec.styles[id]; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="is-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function tip(html, e) {
    var t = $('is-tip');
    if (!html) { t.hidden = true; return; }
    t.innerHTML = html; t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > window.innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  /* the styles in the order of their long record, best first; without the record, the engine's order */
  function order() {
    var o = S.doc.order.slice();
    return S.rec ? o.sort(function (a, b) { return rec(b).whole.ann - rec(a).whole.ann; }) : o;
  }

  /* ---------- the money by asset class ---------- */
  function stack(mix, words) {
    return '<div class="is-stack" data-mix="1">' + CLASSES.filter(function (c) { return (mix[c[0]] || 0) >= 0.005; }).map(function (c) {
      var v = mix[c[0]], dark = c[0] === 'Cash (Treasury bills)' || c[0] === 'Bets on falls';
      return '<i data-c="' + esc(c[0]) + '" data-v="' + v + '" style="flex:' + v + ' 1 0;background:' + c[1] + '">' + (words && v >= 0.07 && c[0] !== 'Bets on falls' ? '<em' + (dark ? ' style="color:#e8ebf1"' : '') + '>' + pct(v, 0, true) + '</em>' : '') + '</i>';
    }).join('') + '</div>';
  }
  var SPMIX = { 'US stocks': 1 };

  /* ---------- 1. today ---------- */
  function owns(d) {
    var h = d.holdings.slice().sort(function (a, b) { return b.weight - a.weight; }).slice(0, 3);
    if (!h.length) return '<span class="mut">Nothing: all in Treasury bills</span>';
    return h.map(function (x) { return (x.side === 'short' ? 'short ' : '') + esc(x.kind === 'stock' ? x.t : x.name) + ' <span class="mut">' + pct(x.weight, 0, true) + '</span>'; }).join(', ') + (d.holdings.length > 3 ? ' <span class="mut">and ' + (d.holdings.length - 3) + ' more</span>' : '');
  }
  function tag(v) { var x = VERDICT[v]; return x ? '<span class="is-tag ' + x[1] + '" title="' + esc(x[2]) + '">' + esc(x[0]) + '</span>' : '–'; }
  function today() {
    var d = S.doc, n = 0, who = [], most = d.board.filter(function (x) { return x.long.length > 1; })[0], empty = [], r = S.rec, say = [];
    d.order.forEach(function (id) { var x = st(id); var k = real(x).length; if (k) { n += k; who.push(x.name); } if (!x.holdings.length) empty.push(x.name); });
    var t = d.together.mix, m = CLASSES.map(function (c) { return [c[0], t[c[0]] || 0]; }).sort(function (a, b) { return b[1] - a[1]; });
    say.push('<b>Put together, the thirteen styles hold ' + pct(m[0][1], 0, true) + ' in ' + lower(m[0][0]) + ' and ' + pct(m[1][1], 0, true) + ' in ' + lower(m[1][0]) + '.</b> ' + (n ? (n === 1 ? 'One order waits' : n + ' orders wait') + ' for the next close, from ' + list(who) + '.' : 'No order waits for the next close.'));
    say.push((most ? 'The most shared position is ' + esc(most.name) + ', owned by ' + list(most.long.map(function (s) { return st(s).name; })) + '. ' : '') + (empty.length ? list(empty) + (empty.length === 1 ? ' owns' : ' own') + ' nothing today; open the style to see why.' : ''));
    if (r) {
      var a = order().filter(function (s) { return rec(s).whole.ann > r.bench.sp.whole.ann; }), late = order().filter(function (s) { return rec(s).late.ann > r.bench.sp.late.ann; });
      say.push('In the test since 2000, ' + (a.length ? list(a.map(function (s) { return st(s).name; })) : 'none') + ' did better than the S&amp;P 500’s ' + pct(r.bench.sp.whole.ann, 1, true) + ' a year. Since 2011 ' + (late.length ? 'only ' + list(late.map(function (s) { return st(s).name; })) + ' did' : 'none did') + '.');
    }
    $('is-read').innerHTML = say.filter(Boolean).map(function (x) { return '<p>' + x + '</p>'; }).join('');
    $('is-today-sub').textContent = 'closing prices of ' + day(d.as_of);
    $('is-status').textContent = 'Closing prices of ' + day(d.as_of) + ' · ' + d.quality.companies.toLocaleString('en-US') + ' largest US companies and 44 funds, metals, currencies and bitcoin · live record since ' + day(d.live_from);
    var row = function (id, name, small, o, mix, ord, live, x, b) {
      return '<tr' + (id ? ' data-s="' + id + '" tabindex="0"' : '') + (b ? ' class="bench"' : '') + '><th class="n">' + name + (small ? '<small>' + small + '</small>' : '') + '</th><td class="l o">' + o + '</td><td>' + stack(mix) + '</td><td>' + ord + '</td><td>' + (d.days_live ? pc(live) : '<span class="mut">starts now</span>') + '</td><td>' + (x ? pct(x.whole.ann, 1, true) : '–') + '</td><td>' + (x ? pct(x.fall, 0) : '–') + '</td><td class="l">' + (b ? '<span class="mut">' + b + '</span>' : tag(x && x.verdict)) + '</td></tr>';
    };
    var h = '<table class="is-t"><thead><tr><th class="n">Style</th><th class="l">Owns most</th><th class="l">Money by asset class</th><th>Orders</th><th>Since ' + esc(day(d.live_from).split(',')[0]) + '</th><th>A year since 2000</th><th>Worst fall</th><th class="l">In the test</th></tr></thead><tbody>';
    h += row('', 'S&amp;P 500', 'the yardstick', 'The 500 largest US companies', SPMIX, '–', d.sp500.live, r && r.bench.sp, 'The yardstick');
    h += row('', 'All thirteen, equal parts', '', '<span class="mut">a thirteenth of the money in each</span>', d.together.mix, '–', d.together.live, r && r.together, r ? VERDICT[r.together.verdict][0] : '–');
    order().forEach(function (id) { var x = st(id); h += row(id, esc(x.name), esc(famname(x.family)), owns(x), x.mix, real(x).length || '<span class="mut">none</span>', x.live.result, rec(id)); });
    $('is-sum').innerHTML = h + '</tbody></table>';
    $('is-sum').onclick = function (e) { var t = near(e, 'tr[data-s]'); if (t) { choose(t.getAttribute('data-s')); $('s-style').scrollIntoView({ block: 'start' }); } };
    $('is-sum').onkeydown = function (e) { if (e.key === 'Enter') $('is-sum').onclick(e); };
    $('is-sum-note').textContent = 'Sorted by return a year in the test since 2000, after costs. Tap a style to see what it owns and why.';
  }
  function lower(n) { return n === 'Cash (Treasury bills)' ? 'Treasury bills' : n === 'Gold and silver' ? 'gold and silver' : n === 'US stocks' || n === 'Bitcoin' ? n : n.toLowerCase(); }
  function list(a) { return a.length < 2 ? a.join('') : a.slice(0, -1).join(', ') + ' and ' + a[a.length - 1]; }
  function famname(f) { var x = S.doc.families.filter(function (y) { return y[0] === f; })[0]; return x ? x[1] : ''; }

  /* ---------- 2. orders and exits ---------- */
  function sized(o) { return o.do === 'trim' ? 'sells ' + pct(o.size, 0, true) + ' of the position' : o.do === 'sell' || o.do === 'cover' ? 'the whole position' + (ok(o.result) ? ', ' + pct(o.result, 0) + ' so far' : '') : o.gets === 0 ? 'no money free, so it stays a signal' : pct(gets(o), gets(o) < 0.0995 ? 1 : 0, true) + ' of its money'; }
  function gets(o) { return ok(o.gets) ? o.gets : o.size; }
  function real(d) { return d.orders.filter(function (o) { return o.gets !== 0; }); }
  function verb(o) { return { buy: 'Buy', add: 'Add to', 'sell short': 'Bet against', 'add to the short': 'Add to the bet against', sell: 'Sell', trim: 'Trim', cover: 'Close the bet against' }[o.do] || o.do; }
  function ocard(id, o, named) { return '<div class="is-card" data-o="1"><div class="t"><b>' + esc(verb(o)) + ' ' + (o.t.length < 6 || o.t === 'BTCUSD' ? link(o.t) : esc(o.t)) + '</b><span>' + (named ? esc(st(id).name) + ' · ' : '') + esc(sized(o)) + '</span></div><p><b>' + esc(o.principle) + '.</b> ' + esc(o.why) + '</p><p class="mut">' + esc(o.name) + ' · ' + usd(o.px) + ' at the close of ' + day(o.decided) + '</p></div>'; }
  function orders() {
    var d = S.doc, all = [];
    d.order.forEach(function (id) { st(id).orders.forEach(function (o) { all.push([id, o]); }); });
    all.sort(function (a, b) { return (a[1].gets === 0) - (b[1].gets === 0) || (a[1].t !== 'SPY') - (b[1].t !== 'SPY'); });
    var sig = all.filter(function (x) { return x[1].gets === 0; }).length;
    $('is-ord-sub').textContent = all.length ? many(all.length - sig, 'order') + (sig ? ' and ' + many(sig, 'signal') + ' without free money' : '') + ', decided at the close of ' + day(d.as_of) : '';
    $('is-ord').innerHTML = all.length ? '<div class="is-o">' + all.map(function (x) { return ocard(x[0], x[1], true); }).join('') + '</div>' : '<div class="is-card"><p>No style changes anything at the next close. Eight of them decide once a month, at the last close of the month; the other five look every day.</p></div>';
    var out = [];
    d.order.forEach(function (id) { st(id).exits.forEach(function (x) { out.push([id, x]); }); });
    out.sort(function (a, b) { return a[1].out < b[1].out ? 1 : a[1].out > b[1].out ? -1 : 0; });
    $('is-out').innerHTML = exits(out.slice(0, 10), true);
  }
  function exits(rows, named) {
    if (!rows.length) return '<div class="is-card"><p>Nothing sold yet.</p></div>';
    return '<table class="is-t"><thead><tr><th class="n">Sold</th>' + (named ? '<th class="l">Style</th>' : '') + '<th class="l">Held</th><th>Result</th><th class="l">What made it leave</th><th class="l">What had made it enter</th></tr></thead><tbody>' + rows.map(function (r) {
      var x = r[1];
      return '<tr><th class="n">' + (x.side === 'short' ? 'Bet against ' : '') + esc(sym(x.t)) + '<small>' + esc(x.name) + '</small></th>' + (named ? '<td class="l">' + esc(st(r[0]).name) + '</td>' : '') + '<td class="l">' + day(x.in) + '<br><span class="mut">to ' + day(x.out) + (x.rebuilt ? ' · rebuilt' : '') + '</span></td><td>' + pc(x.result) + '</td><td class="l w"><b style="color:var(--tx)">' + esc(x.principle) + '.</b> ' + esc(x.why) + '</td><td class="l w">' + esc((x.entry || {}).principle) + '</td></tr>';
    }).join('') + '</tbody></table>';
  }

  /* ---------- 3. one style ---------- */
  function ladder(h) {
    var p = h.plan, a = [['cut', p.stop], ['bought', h.px_in], ['now', h.px], ['goal', p.target]].filter(function (x) { return ok(x[1]) && x[1] > 0; }), v = a.map(function (x) { return x[1]; }), now = h.px;
    /* a goal far away would squeeze everything else: it is drawn at the edge and says its price */
    var hi = Math.max.apply(null, v.filter(function (x) { return x <= now * 1.8 || x === h.px_in; })), lo = Math.min.apply(null, v), W = 220, far = ok(p.target) && p.target > hi;
    hi = Math.max(hi, h.px_in * (ok(p.target) && !far ? 1 : 1.25)); if (!ok(p.stop)) lo = Math.min(lo, h.px_in * 0.75);      /* a small move must look small */
    if (hi <= lo) hi = lo * 1.01;
    var X = function (x) { return 8 + (W - 16) * (Math.min(x, hi) - lo) / (hi - lo); }, y = 10, g = '<line x1="8" x2="' + (W - 8) + '" y1="' + y + '" y2="' + y + '" stroke="#2a2f3a" stroke-width="3" stroke-linecap="round"/>';
    var good = h.result >= 0;
    g += '<line x1="' + X(h.px_in).toFixed(1) + '" x2="' + X(now).toFixed(1) + '" y1="' + y + '" y2="' + y + '" stroke="' + (good ? '#338ced' : '#e76624') + '" stroke-width="3"/>';
    if (ok(p.stop)) g += '<line x1="' + X(p.stop).toFixed(1) + '" x2="' + X(p.stop).toFixed(1) + '" y1="3" y2="17" stroke="#ff9458" stroke-width="2.5"/>';
    if (ok(p.target) && !far) g += '<line x1="' + X(p.target).toFixed(1) + '" x2="' + X(p.target).toFixed(1) + '" y1="3" y2="17" stroke="#6fb2ff" stroke-width="2.5"/>';
    g += '<circle cx="' + X(h.px_in).toFixed(1) + '" cy="' + y + '" r="3.5" fill="#0b0c0f" stroke="#a6acb8" stroke-width="2"/><circle cx="' + X(now).toFixed(1) + '" cy="' + y + '" r="4.5" fill="#fff" stroke="#0b0c0f" stroke-width="1.5"/>';
    if (ok(p.stop)) { var r = X(p.stop) > W / 2; g += '<text x="' + (r ? W - 4 : 4) + '" y="28" text-anchor="' + (r ? 'end' : 'start') + '">exit ' + usd(p.stop) + '</text>'; }
    if (ok(p.target)) g += '<text x="' + (ok(p.stop) && X(p.stop) > W / 2 ? 4 : W - 4) + '" y="28" text-anchor="' + (ok(p.stop) && X(p.stop) > W / 2 ? 'start' : 'end') + '">goal ' + usd(p.target) + (far ? ' →' : '') + '</text>';
    return '<svg class="is-lad" viewBox="0 0 ' + W + ' 30" preserveAspectRatio="xMinYMid meet" role="img" aria-label="' + esc('Bought at ' + usd(h.px_in) + ', now ' + usd(now) + (ok(p.stop) ? ', leaves at ' + usd(p.stop) : '') + (ok(p.target) ? ', goal ' + usd(p.target) : '')) + '">' + g + '</svg>';
  }
  function holding(h) {
    var p = h.plan;
    return '<details class="is-h" data-t="' + esc(h.t) + '"><summary><span><b>' + (h.side === 'short' ? 'Short ' : '') + esc(sym(h.t)) + '</b><small>' + esc(h.name) + '</small></span><span class="v">' + pct(h.weight, h.weight < 0.0995 ? 1 : 0, true) + '</span><span class="v">' + pc(h.result) + '</span><span class="lad">' + ladder(h) + '</span><span class="p">' + esc(h.principle) + '</span><span class="c" aria-hidden="true">›</span></summary><div class="in">'
      + '<div><b>Why it was ' + (h.side === 'short' ? 'sold short' : 'bought') + ' on ' + day(h.since) + ' at ' + usd(h.px_in) + '</b>' + esc(h.why) + (h.adds.length ? ' Added ' + h.adds.slice(-3).map(function (a) { return day(a.date) + ' at ' + usd(a.px); }).join(', ') + (h.adds.length > 3 ? ' and ' + (h.adds.length - 3) + ' times before' : '') + '.' : '') + '</div>'
      + '<div><b>What makes it sell</b>' + esc(p.exit) + '</div><div><b>What would make it add</b>' + esc(p.add) + '</div><div><b>What would prove it wrong</b>' + esc(p.wrong) + '</div>'
      + '<div class="src">Rule from: ' + esc(h.source) + '. ' + esc(HOW[h.how]) + '.' + (h.rebuilt ? ' The purchase date comes from running the rules over past prices.' : '') + '</div><div class="src">' + link(h.t) + ' on the chart' + (h.kind === 'stock' ? ' · ' + esc(h.sector || '') + (h.industry ? ', ' + esc(h.industry) : '') : '') + '</div></div></details>';
  }
  function filing(f, d) {
    if (!f) return '';
    return '<div class="is-card"><p><b>What the real investor’s firm reported</b> (' + esc(f.manager) + ', holdings of ' + day(f.period) + ', filed ' + day(f.filed) + '). Such filings come up to 45 days late and show only long positions in US-listed shares.</p><p>Largest: ' + f.top.map(function (x) { return esc(x.t || x.name) + ' ' + (ok(x.pct) ? x.pct.toFixed(1) + '%' : ''); }).join(', ') + '.</p><p>' + (f.shared.length ? 'In both that filing and this style: ' + f.shared.map(function (x) { return '<b>' + esc(x.t) + '</b>' + (ok(x.pct) ? ' (' + x.pct.toFixed(1) + '% of the filing)' : ''); }).join(', ') + '.' : f.checked ? 'Not one name is in both. The rules are his, the choices are not.' : '') + '</p></div>';
  }
  function one() {
    var id = S.one, d = st(id), x = rec(id), h = '';
    chips('is-pick', order().map(function (s) { return [s, st(s).name]; }), id, choose);
    h += '<div class="is-two"><div class="is-card"><p><b style="font-size:15px">' + esc(d.idea) + '</b></p><p>' + esc(d.note) + ' <span class="mut">Looked at the close of ' + day(d.note_day) + '.</span></p>' + (x ? '<p>' + tag(x.verdict) + ' ' + pct(x.whole.ann, 1, true) + ' a year since 2000 against ' + pct(S.rec.bench.sp.whole.ann, 1, true) + ' for the S&amp;P 500, worst fall ' + pct(x.fall, 0) + '; since 2011 ' + pct(x.late.ann, 1, true) + ' against ' + pct(S.rec.bench.sp.late.ann, 1, true) + '.</p>' : '') + '</div>'
      + '<div class="is-card"><div class="is-facts">' + [['Buys', d.assets], ['Positions', d.holds], ['Holds for', d.time], ['Cash', d.cash], ['Bets on falls', d.falls], ['Not copied', d.cannot]].map(function (z) { return '<div' + (z[0] === 'Not copied' ? ' class="two"' : '') + '><span>' + z[0] + '</span>' + esc(z[1]) + '</div>'; }).join('') + '</div></div></div>';
    if (d.orders.length) h += '<h3>For the next close</h3><div class="is-o">' + d.orders.map(function (o) { return ocard(id, o); }).join('') + '</div>';
    h += '<h3>What it owns <span>' + many(d.holdings.length, 'position') + '; size, result so far, price against its exit and goal, and the principle. Open one for the reason</span></h3>';
    var cut = !S.all && d.holdings.length > 12 ? 10 : 99;
    h += d.holdings.length ? d.holdings.slice(0, cut).map(holding).join('') + (d.holdings.length > cut ? '<button type="button" class="is-more" data-all="1">Show all ' + d.holdings.length + '</button>' : '') : '<div class="is-card"><p>It owns nothing and waits in Treasury bills. ' + esc(d.note) + '</p></div>';
    if (d.filing) h += '<h3>Beside the real thing</h3>' + filing(d.filing, d);
    h += '<h3>Sold lately <span>' + many(d.exits_n, 'finished position') + ' since the end of 2022. The result counts costs and the day between decision and sale</span></h3><div class="is-scroll">' + exits(d.exits.map(function (z) { return [id, z]; })) + '</div>' + (d.exits_n > d.exits.length ? '<button type="button" class="is-more" data-tr="1">Show every finished position</button>' : '');
    h += '<h3>Its rules and where they come from</h3><div class="is-scroll"><table class="is-t"><thead><tr><th class="n">Principle</th><th class="l">Source</th><th class="l">Whose words</th></tr></thead><tbody>' + d.rules.map(function (r) { return '<tr><th class="n" style="white-space:normal;max-width:340px">' + esc(r.principle) + '</th><td class="l w">' + esc(r.source) + '</td><td class="l w">' + esc(HOW[r.how]) + '</td></tr>'; }).join('') + '</tbody></table></div><p class="is-note"><b style="color:var(--tx)">What we had to decide ourselves:</b> ' + esc(d.ours) + '</p>';
    $('is-one').innerHTML = h;
    $('is-one').onclick = function (e) {
      if (near(e, '[data-all]')) { S.all = true; one(); return; }
      var b = near(e, '[data-tr]'); if (!b) return;
      b.textContent = 'Reading…';
      (S.trades ? Promise.resolve(S.trades) : get('/data/investor-styles/trades.json')).then(function (t) { S.trades = t; var box = b.previousElementSibling; box.style.maxHeight = '620px'; box.innerHTML = exits(t.styles[id].map(function (z) { return [id, z]; })); b.remove(); }).catch(function () { b.textContent = 'Could not be read. Try again'; });
    };
  }
  function choose(id) { if (!st(id)) return; S.one = id; S.all = false; one(); if (S.rec) line(); if (window.history && window.history.replaceState) window.history.replaceState(null, '', '#style=' + id); }

  /* ---------- 4. the mixes ---------- */
  function mixes() {
    var d = S.doc;
    $('is-mix-key').innerHTML = CLASSES.map(function (c) { return '<span class="is-key"><i style="background:' + c[1] + '"></i>' + esc(c[0]) + '</span>'; }).join('');
    $('is-mix').innerHTML = '<div class="r bench"><b>S&amp;P 500</b>' + stack(SPMIX, 1) + '</div><div class="r"><b>All thirteen, equal parts</b>' + stack(d.together.mix, 1) + '</div>' + order().map(function (id) { return '<div class="r" data-s="' + id + '"><b>' + esc(st(id).name) + '</b>' + stack(st(id).mix, 1) + '</div>'; }).join('');
    $('is-mix-note').textContent = 'Shares of each style’s money at the close of ' + day(d.as_of) + '. Nothing is bought with borrowed money. A bet on a fall ties up as much money as a purchase.';
  }

  /* ---------- 5. agree, disagree ---------- */
  function agree() {
    var b = S.doc.board, n = function (a) { return a.length ? esc(list(a.map(function (s) { return st(s).name; }))) : '<span class="mut">none</span>'; }, sp = b.filter(function (x) { return x.split; });
    if (!b.length) { $('is-agree').innerHTML = '<div class="is-card"><p>No name is held by more than one style today.</p></div>'; return; }
    $('is-agree').innerHTML = '<table class="is-t"><thead><tr><th class="n">Name</th><th class="l">Kind</th><th class="l">Owned by</th><th class="l">Bet against by</th><th class="l">Read</th></tr></thead><tbody>' + b.map(function (x) {
      return '<tr><th class="n">' + link(x.t) + '<small>' + esc(x.name) + '</small></th><td class="l">' + esc(x.class) + '</td><td class="l w">' + n(x.long) + '</td><td class="l w">' + n(x.short) + '</td><td class="l">' + (x.split ? '<span class="is-tag bad">They disagree</span>' : x.families > 1 ? '<span class="is-tag good">Agree for different reasons</span>' : '<span class="is-tag">Agree, same school</span>') + '</td></tr>';
    }).join('') + '</tbody></table>';
    $('is-agree-note').textContent = (sp.length ? '' : 'No style bets against something another one owns today. ') + 'Styles of one school often agree because they measure the same things. Agreement was not tested as a signal by itself.';
  }

  /* ---------- 6. the test ---------- */
  function score() {
    var r = S.rec, s = r.bench.sp, m = r.bench.mix, sp0 = ok(r.starts_sp) ? r.starts_sp : null;
    $('is-test-sub').textContent = mon(r.first_month) + ' to ' + day(r.to) + ', after costs';
    var better = order().filter(function (id) { return rec(id).verdict === 'ahead' || rec(id).verdict === 'beat'; }).map(function (i) { return st(i).name; }), safe = order().filter(function (i) { return rec(i).verdict === 'safer'; }).map(function (i) { return st(i).name; }), weak = order().filter(function (i) { return rec(i).verdict === 'weak'; }).map(function (i) { return st(i).name; });
    $('is-test-read').innerHTML = 'The same code, run over ' + r.test.companies_ever.toLocaleString('en-US') + ' companies as they were, ' + r.test.dead.toLocaleString('en-US') + ' of them since taken over or gone, using only what was known on each day. <b style="color:var(--tx)">Ahead since 2000:</b> ' + esc(list(better)) + '. <b style="color:var(--tx)">Smaller falls for less return:</b> ' + esc(list(safe)) + '. <b style="color:var(--tx)">Weak:</b> ' + esc(list(weak)) + '.';
    var row = function (n, x, z, b) { return '<tr' + (b ? ' class="bench"' : '') + '><th class="n">' + n + '</th><td>' + pct(x.whole.ann, 1, true) + '</td><td>' + pct(x.fall, 0) + '</td><td>' + (ok(x.whole.sharpe) ? x.whole.sharpe.toFixed(2) : '–') + '</td><td>' + pct(x.late.ann, 1, true) + '</td><td>' + (z || '–') + '</td><td>' + (x.trades && x.trades.n ? x.trades.n.toLocaleString('en-US') : '–') + '</td><td>' + (x.trades && ok(x.trades.won) ? pct(x.trades.won, 0, true) : '–') + '</td><td class="l">' + (b === 1 ? '<span class="mut">The yardstick</span>' : b === 2 ? '<span class="mut">The simple mix</span>' : tag(x.verdict)) + '</td></tr>'; };
    var h = '<table class="is-t"><thead><tr><th class="n">Style</th><th>A year since 2000</th><th>Worst fall</th><th>Return for the risk</th><th>A year since 2011</th><th>Begun on other days</th><th>Positions closed</th><th>Ended in profit</th><th class="l">Verdict</th></tr></thead><tbody>';
    h += row('S&amp;P 500', s, sp0 == null ? '' : pct(sp0, 1, true), 1) + row('60% S&amp;P 500, 40% Treasuries', m, '', 2) + '<tr class="bench"><th class="n">The average company</th><td>' + pct(r.bench.field.ann, 1, true) + '</td><td>–</td><td>–</td><td>' + pct(r.bench.field.late, 1, true) + '</td><td>–</td><td>–</td><td>–</td><td class="l"><span class="mut">All 1,500 in equal parts</span></td></tr>' + row('All thirteen, equal parts', r.together, '');
    order().forEach(function (id) { var x = rec(id), z = x.starts; h += row(esc(st(id).name), x, z ? pct(z.low, 1, true) + ' to ' + pct(z.high, 1, true) : ''); });
    $('is-score').innerHTML = h + '</tbody></table>';
  }
  function line() {
    var r = S.rec, id = S.one, x = rec(id), svg = $('is-line'), W = Math.max(290, svg.clientWidth || 1000), H = Math.max(220, svg.clientHeight || 340), yoy = S.line === 'yoy', L = 8, R = 56, T = 14, B = 24;
    chips('is-line-s', order().map(function (s) { return [s, st(s).name]; }), id, function (k) { choose(k); });
    chips('is-line-m', [['grown', '$1 grown'], ['yoy', 'Change on a year']], S.line, function (k) { S.line = k; line(); });
    var set = [['S&P 500', yoy ? r.bench.sp.yoy : r.bench.sp.line, '#a6acb8', 1.6], ['60/40 mix', yoy ? r.bench.mix.yoy : r.bench.mix.line, '#d28e05', 1.6], [st(id).name, yoy ? x.yoy : x.line, '#338ced', 2.4]];
    var n = r.months.length, off = yoy ? 0 : 1, lab = yoy ? r.months : [r.first_month].concat(r.months), lo = Infinity, hi = -Infinity;
    set.forEach(function (s) { s[1].forEach(function (v) { if (ok(v)) { if (v < lo) lo = v; if (v > hi) hi = v; } }); });
    var f = yoy ? function (v) { return v; } : Math.log, a = f(lo), b = f(hi), pad = (b - a) * 0.04; a -= pad; b += pad;
    var X = function (i) { return L + (W - L - R) * i / (n + off - 1); }, Y = function (v) { return T + (H - T - B) * (b - f(v)) / (b - a); }, g = '';
    (yoy ? [-0.4, -0.2, 0, 0.2, 0.4, 0.6, 0.8] : [0.25, 0.5, 1, 2, 4, 8, 16, 32]).forEach(function (v) { if (v < (yoy ? a : lo * 0.98) || v > (yoy ? b : hi * 1.02)) return; var y = Y(v).toFixed(1); g += '<line class="' + (yoy && v === 0 ? 'z' : 'g') + '" x1="' + L + '" x2="' + (W - R) + '" y1="' + y + '" y2="' + y + '"/><text x="' + (W - R + 6) + '" y="' + (+y + 4) + '">' + (yoy ? pct(v, 0) : '$' + v) + '</text>'; });
    lab.forEach(function (m, i) { if (m.slice(5) === '01' && (+m.slice(0, 4)) % (W < 600 ? 8 : 4) === 0) g += '<text text-anchor="middle" x="' + Math.max(18, X(i)).toFixed(1) + '" y="' + (H - 7) + '">' + m.slice(0, 4) + '</text>'; });
    set.forEach(function (s) { var d = '', pen = 'M'; s[1].forEach(function (v, i) { if (!ok(v)) { pen = 'M'; return; } d += pen + X(i).toFixed(1) + ' ' + Y(v).toFixed(1); pen = 'L'; }); g += '<path data-line="1" d="' + d + '" fill="none" stroke="' + s[2] + '" stroke-width="' + s[3] + '" stroke-linejoin="round"/>'; });
    svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H); svg.innerHTML = g + '<line id="is-cross" y1="' + T + '" y2="' + (H - B) + '" x1="-9" x2="-9" stroke="#79808f" stroke-width="1"/>';
    $('is-line-key').innerHTML = [set[0], set[1], set[2]].map(function (s) { return '<span class="is-key"><i style="background:' + s[2] + '"></i>' + esc(s[0]) + '</span>'; }).join('');
    svg.onpointermove = function (e) { var q = svg.getBoundingClientRect(), i = Math.max(0, Math.min(n + off - 1, Math.round(((e.clientX - q.left) * W / q.width - L) / (W - L - R) * (n + off - 1)))), c = $('is-cross'); if (c && c.setAttribute) { c.setAttribute('x1', X(i)); c.setAttribute('x2', X(i)); } tip('<b>' + mon(lab[i]) + '</b><br>' + set.map(function (s) { return '<i style="background:' + s[2] + '"></i>' + esc(s[0]) + ' ' + (yoy ? pct(s[1][i], 0) : ok(s[1][i]) ? '$' + s[1][i].toFixed(2) : '–'); }).join('<br>'), e); };
    svg.onpointerleave = function () { tip(null); };
    $('is-line-note').textContent = (yoy ? 'Change over the twelve months before each date. ' : 'What $1 became, dividends included and costs taken off, on a scale where equal steps are equal percentages. ') + 'The test starts in 2000 because the fifteen years of company figures some rules need are complete only from then.';
  }
  function shade(v, w) { if (!ok(v)) return ''; var a = Math.min(1, Math.abs(v) / w); return a < 0.04 ? 'background:#15181e' : 'background:rgba(' + (v > 0 ? '51,140,237' : '231,102,36') + ',' + (0.14 + 0.66 * a).toFixed(2) + ')'; }
  function heat() {
    var r = S.rec, ys = Object.keys(r.bench.sp.years).sort().filter(function (y) { return y > '1999'; }), rows = [['S&amp;P 500', r.bench.sp, 1], ['60/40 mix', r.bench.mix, 1], ['All thirteen', r.together]].concat(order().map(function (id) { return [esc(st(id).name), rec(id)]; }));
    $('is-years').innerHTML = '<table class="is-t is-heat"><thead><tr><th class="n">Style</th>' + ys.slice().reverse().map(function (y) { return '<th>' + y + '</th>'; }).join('') + '</tr></thead><tbody>' + rows.map(function (x) { return '<tr' + (x[2] ? ' class="bench"' : '') + '><th class="n">' + x[0] + '</th>' + ys.slice().reverse().map(function (y) { var v = x[1].years[y]; return '<td style="' + shade(v, 0.5) + '">' + (ok(v) ? pct(v, 0) : '–') + '</td>'; }).join('') + '</tr>'; }).join('') + '</tbody></table>';
    var c = r.crises;
    $('is-crises').innerHTML = '<table class="is-t is-heat"><thead><tr><th class="n">Style</th>' + c.map(function (z) { return '<th>' + esc(z.name) + '<br><span class="mut">' + mon(z.from) + ' to ' + mon(z.to) + '</span></th>'; }).join('') + '</tr></thead><tbody>' + rows.map(function (x) { return '<tr' + (x[2] ? ' class="bench"' : '') + '><th class="n">' + x[0] + '</th>' + x[1].crises.map(function (v) { return '<td style="' + shade(v, 0.5) + '">' + pct(v, 0) + '</td>'; }).join('') + '</tr>'; }).join('') + '</tbody></table>';
    var fit = order().filter(function (id) { return (rec(id).suits || []).indexOf(r.state_now) >= 0; });
    $('is-state').innerHTML = '<b style="color:var(--tx)">Does one style suit markets like today’s?</b> ' + (fit.length ? 'In months like this one (' + esc(r.state_names[r.state_now] || r.state_now) + ') ' + esc(list(fit.map(function (s) { return st(s).name; }))) + ' beat the S&amp;P 500 both before and after 2011.' : 'The test looked at every style in four kinds of markets, by trend and by whether money was getting easier. None beat the S&amp;P 500 reliably in any of them both before and after 2011, so this page names no style for today.');
  }

  /* ---------- 7. the live record ---------- */
  function track() {
    var d = S.doc, k = d.track, n = d.days_live, h = '<p class="is-note" style="margin-bottom:8px">It starts at the close of ' + day(d.live_from) + '. Every order is written to a file on the day it is decided and that file cannot be written again. What a style owned before that day was rebuilt by running its rules from the end of 2022 over today’s companies: it explains the holdings and is not counted as a record.</p>';
    if (!n) { $('is-track').innerHTML = h + '<div class="is-card"><p>The first live results show after the next close.</p></div>'; return; }
    var row = function (nm, v, dd, b) { return '<tr' + (b ? ' class="bench"' : '') + '><th class="n">' + nm + '</th><td>' + pc(v, 2) + '</td><td>' + (b === 1 ? '–' : pc(v - d.sp500.live, 2)) + '</td><td>' + dd + '</td></tr>'; };
    h += '<div class="is-scroll"><table class="is-t"><thead><tr><th class="n">Style</th><th>Since ' + day(d.live_from) + '</th><th>Against the S&amp;P 500</th><th>Positions closed live</th></tr></thead><tbody>' + row('S&amp;P 500', d.sp500.live, '–', 1) + row('All thirteen, equal parts', d.together.live, '–', 2)
      + d.order.slice().sort(function (a, b) { return st(b).live.result - st(a).live.result; }).map(function (id) { return row(esc(st(id).name), st(id).live.result, st(id).live.closed); }).join('') + '</tbody></table></div><p class="is-note">' + many(n, 'market day') + ' so far. ' + (n < 250 ? 'Too short to judge any style: that takes years.' : '') + '</p>';
    $('is-track').innerHTML = h;
  }

  /* ---------- 8. method ---------- */
  function method() {
    var d = S.doc, r = S.rec, li = function (a, b) { return '<li><b>' + a + '</b> ' + b + '</li>'; }, h = '<ul>';
    h += li('Styles, not people.', 'Each rule comes from what the investor wrote or said, named beside it, in our words. Buffett, Druckenmiller, Soros, Dalio, Greenblatt and Tudor Jones or their firms are active today and may own something quite different; their own filings stand beside the style where there are any.');
    h += li('Added to the six you named:', esc(d.added.map(function (x) { return x[0] + ' (' + x[1] + ')'; }).join('; ')) + '.');
    h += li('Left out:', esc(d.left_out.map(function (x) { return x[0] + ' (' + x[1] + ')'; }).join('; ')) + '.');
    h += li('How it decides.', 'At each close, with that day’s figures. The order is carried out at the next close. Company figures count from the day after they were filed; where a second source is far apart, the dearer ratio and the larger debt count. The figures in the rules were fixed before the first test and not tuned to it. One definition was corrected after it: O’Neil’s “market in correction” was true six days out of ten, so five days of heavy selling now count only while the S&amp;P 500 is under its 50-day average.');
    h += li('Costs.', 'Each purchase and sale pays 0.08% for a stock, 0.03% for a fund and 0.25% for bitcoin today, more in earlier years. Money not in use earns the 3-month Treasury bill. No borrowing.');
    h += li('Results of open positions', 'include dividends and compare with the average price paid when a position was built in steps. Finished positions count the costs too.');
    if (r) h += li('The test', 'runs on the 1,500 largest US companies of each month since 2000, failed ones included, and on funds since they exist (their index, metal or Treasury yield before that). It is run again each month. “Begun on other days” starts each style on six different dates and counts from the same day: a wide range means luck decided much of the result.');
    h += li('What it can’t do.', 'It can’t read a manager’s character, footnotes, a chart pattern or a coming change of policy, which is much of what made these people famous. It holds no single foreign shares, no options and no futures, bets on falls only through funds, and never borrows, so the macro styles earn less than the real ones did.');
    h += '</ul><p class="is-note">Sources: closing prices banked each night, the companies’ own SEC filings, Treasury and Federal Reserve series (FRED), quarterly 13F filings, and for the test alone a licensed history of US companies. This is a tool for ideas, not advice.</p>';
    $('is-method').innerHTML = h;
  }

  function get(u) { return fetch(u, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error(u + ' ' + r.status); return r.json(); }); }
  function jump() {
    var h = location.hash || '', s = /^#style=([a-z]+)$/.exec(h), x = /^#(s-[a-z]+)$/.exec(h), at = null;
    if (s && st(s[1])) { S.one = s[1]; one(); if (S.rec) line(); at = $('s-style'); } else if (x) at = $(x[1]);
    if (at && at.scrollIntoView) at.scrollIntoView({ block: 'start' });
  }
  function start() {
    Promise.all([get('/data/investor-styles.json'), get('/data/investor-styles/record.json').catch(function () { return null; })]).then(function (a) {
      S.doc = a[0]; S.rec = a[1] && a[0].order.every(function (id) { return a[1].styles[id]; }) ? a[1] : null; S.one = order()[0];
      today(); orders(); one(); mixes(); agree(); track(); method();
      if (S.rec) { score(); line(); heat(); } else $('s-test').hidden = true;
      jump();
      document.documentElement.setAttribute('data-is-ready', '1');
    }).catch(function (e) { $('is-status').textContent = 'The books could not be read (' + (e && e.message) + '). Reload in a minute.'; });
    var over = function (e) { var t = near(e, '.is-stack i'); tip(t ? '<b>' + esc(t.getAttribute('data-c')) + '</b> ' + pct(+t.getAttribute('data-v'), 0, true) : null, e); };
    ['is-mix', 'is-sum'].forEach(function (id) { $(id).onpointermove = over; $(id).onpointerleave = function () { tip(null); }; });
    var t; window.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.rec) line(); }, 150); });
    window.addEventListener('hashchange', jump);
  }
  window.JHInvestorStyles = { state: function () { return S; }, choose: choose, ladder: ladder, set: function (k, v) { S[k] = v; if (S.rec) line(); } };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
