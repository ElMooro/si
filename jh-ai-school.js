/* jh-ai-school.js 1.1.0 - ai-progress.html, tab "Predicting markets" (Khalid, 2026-12-27 17:47 UTC: "it should grade its work and make
   predictions and learn when it gets the predictions wrong what went wrong and why"; 17:51 UTC: "the key is to test against justhodl
   charts to make sure its learning the right stuff"). Reads data/market-ai/school.json, written by scripts/market_ai/school.py.
   Where it knows nothing beyond the usual odds, it says so. */
(function () {
  'use strict';
  var DOC = '/data/market-ai/school.json', HIST = '/data/market-ai/school-history.json', S = { d: null, h: 'day', id: null, cls: 'all', kind: 'all', cl: 'held', br: 'often', hist: null, more: 0 };
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], EP = 0;
  var HZ = [['day', 'Next trading day'], ['week', 'A week'], ['month', 'Four weeks']], SUB = [['market', 'Markets'], ['risk', 'Risk'], ['conditions', 'Financial conditions'], ['plumbing', 'Financial plumbing']];
  var ST = { firm: ['Proven edge', 'ok'], weak: ['Small edge', ''], none: ['No edge', 'no'] };
  var VD = { unlucky: ['Unlucky', ''], wrong: ['Wrong', 'no'], 'rare': ['Rare move', ''], guess: ['It didn’t know', 'no'] };
  var WV = { works: ['Works', 'ok'], safer: ['Smaller falls', 'ok'], hint: ['Hint only', ''], short: ['Too short to judge', ''], no: ['Doesn’t beat holding', 'no'] };
  var CL = { held: ['Held up', 'ok'], failed: ['Failed', 'no'], open: ['Can’t be tested', ''] }, FROM = { note: 'your notes', video: 'a video', web: 'the web' };
  var CHG = { "your notes' links weigh more": 'give what your notes link to it up to three times the weight', 'only what your notes link to it': 'look only at what your notes link to it', 'half as sure': 'be half as sure', 'say the usual odds in storms': 'say the usual odds in stormy markets', 'learn from the last 8 years only': 'learn from the last 8 years only', 'its own past': 'look only at its own past', 'all core readings': 'weigh all main readings in a straight line', 'small trees': 'use small decision trees', 'both together': 'mix both methods' };
  function $(i) { return document.getElementById(i); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function num(v) { return ok(v) ? v.toLocaleString('en-US') : '–'; }
  function pc(v, n) { return ok(v) ? (v * 100).toFixed(n || 0) + '%' : '–'; }
  function sg(v, n) { return ok(v) ? (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v * 100).toFixed(n == null ? 1 : n) + '%' : '–'; }
  function dm(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) : '–'; }
  function many(n, w, ws) { return num(n) + ' ' + (n === 1 ? w : ws || w + 's'); }
  function list(a) { return a.length < 2 ? a.join('') : a.slice(0, -1).join(', ') + ' and ' + a[a.length - 1]; }
  function lower(s) { return /^(S&P|VIX|Fed |US |UK |ETF|Bitcoin|Ether|Treasur|Nasdaq|Japan|Germany|Hong)/.test(s) ? s : s.charAt(0).toLowerCase() + s.slice(1); }
  function chg(w) { return CHG[w] || (/^without /.test(w) ? 'leave out ' + w.slice(8).split(' or ').map(lower).join(' and ') : /^only /.test(w) ? 'use only ' + lower(w.slice(5)) : w); }
  function pill(x) { return x ? '<span class="ap-p ' + x[1] + '">' + x[0] + '</span>' : ''; }
  function row(a, b, small) { return '<div class="ap-r"><span>' + a + (small ? '<small>' + small + '</small>' : '') + '</span>' + (b == null ? '' : '<b>' + b + '</b>') + '</div>'; }
  function chips(id, l, cur, cb) {
    $(id).innerHTML = l.map(function (x) { return '<button type="button" class="ap-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    $(id).onclick = function (e) { var t = e.target.closest('[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function tip(html, e) { var t = $('ap-tip'); if (!html) { t.hidden = true; return; } t.innerHTML = html; t.hidden = false; t.style.left = Math.max(6, Math.min(e.clientX + 14, innerWidth - t.offsetWidth - 8)) + 'px'; t.style.top = Math.max(6, Math.min(e.clientY + 14, innerHeight - t.offsetHeight - 8)) + 'px'; }

  /* ---- what it expects next */
  function calls() { return ((S.d.short || {}).calls || []); }
  function next() {
    var C = calls(), q = S.d.short || {}, firm = C.filter(function (c) { return c.standing === 'firm'; }), dir = C.filter(function (c) { return /^up_/.test(c.id); }), dirFirm = dir.filter(function (c) { return c.standing === 'firm'; });
    if (!C.length) { $('sc-n-say').textContent = 'Its first short predictions come with the next lesson.'; return; }
    var areas = SUB.filter(function (s) { return firm.some(function (c) { return c.subject === s[0]; }); }).map(function (s) { return lower(s[1]); });
    $('sc-n-say').textContent = firm.length ? 'It has a proven edge in ' + firm.length + ' of ' + C.length + ' short predictions: ' + list(areas) + '.' : 'None of its ' + C.length + ' short predictions has a proven edge.';
    $('sc-n-why').innerHTML = (dirFirm.length ? '' : 'On which way a market goes next, it knows nothing the usual odds don’t. ') + 'Made on the closes of ' + dm(q.for) + ', before the market opened again, and never changed after.';
    chips('sc-n-c', HZ, S.h, function (k) { S.h = k; S.id = null; next(); });
    var D = C.filter(function (c) { return c.h === S.h; });
    $('sc-n').innerHTML = SUB.map(function (s) {
      var R = D.filter(function (c) { return c.subject === s[0]; }); if (!R.length) return '';
      return '<div class="sc-h">' + s[1] + '</div>' + R.map(function (c) {
        var st = c.rests ? ['Resting', 'no'] : ST[c.standing];
        return '<button type="button" class="sc-c' + (c.standing === 'none' ? ' dim' : '') + (c.id === S.id ? ' on' : '') + '" data-id="' + c.id + '" aria-expanded="' + (c.id === S.id) + '"><span>' + esc(c.name) + '</span><div><i style="width:' + (c.odds * 100).toFixed(1) + '%"></i><u style="left:' + (c.base * 100).toFixed(1) + '%"></u></div><b>' + pc(c.odds) + '</b>' + pill(st) + '</button>' + (c.id === S.id ? '<div class="ap-card sc-d" id="sc-d"></div>' : '');
      }).join('');
    }).join('');
    $('sc-n').onclick = function (e) { var t = e.target.closest('[data-id]'); if (t) { var k = t.getAttribute('data-id'); S.id = S.id === k ? null : k; next(); } };
    if (S.id) detail(C.filter(function (c) { return c.id === S.id; })[0]);
  }
  function detail(c) {
    var r = c.record || {}, w = (c.why || {}).readings || [], up = w.filter(function (x) { return x[1] > 0; }).slice(0, 3).map(function (x) { return esc(lower(x[0])); }), dn = w.filter(function (x) { return x[1] < 0; }).slice(0, 3).map(function (x) { return esc(lower(x[0])); }), L = c.live || [0, 0, 0];
    $('sc-d').innerHTML = row('Checked on ' + dm(c.until), pc(c.odds), 'usual odds ' + pc(c.base) + (ok(c.year_ago) ? ', a year ago it said ' + pc(c.year_ago) : '')) +
      (c.rests ? row('Resting', '', 'its live grades were clearly worse than the usual odds, so it says those until it recovers') : '') +
      row('Since 2011, when it leaned', ok(r.right) ? pc(r.right) + ' right' : '–', ok(r.usual) ? 'the usual odds alone: ' + pc(r.usual) + ', on ' + num(r.leans) + ' days' : '') +
      row('Graded live', num(L[0]), L[1] ? L[2] + ' of ' + L[1] + ' leans came right' : 'none yet') +
      (up.length ? row('Pushed the odds up: ' + up.join('; ')) : '') + (dn.length ? row('Pushed them down: ' + dn.join('; ')) : '') +
      '<svg class="ap-svg sc-svg" id="sc-line" role="img" aria-label="What it would have said every week since 2002, against the usual odds"></svg><div class="ap-keys"><span><i style="background:#338ced"></i>Its odds, week by week, each from what was known then</span><span><i style="background:#79808f"></i>Usual odds</span></div>';
    if (S.hist) line(c.id); else if (!S.asked) { S.asked = 1; fetch(HIST, { cache: 'no-cache' }).then(function (x) { return x.ok ? x.json() : null; }).then(function (h) { S.hist = h; if (S.id && $('sc-line')) line(S.id); }).catch(function () { S.asked = 0; }); }
  }
  function day0(n) { return new Date((n + EP) * 864e5).toISOString().slice(0, 10); }
  function line(id) {
    var H0 = S.hist && S.hist.of[id], s = $('sc-line'); if (!H0) { s.innerHTML = '<text x="14" y="30">No history yet.</text>'; return; }
    var W = Math.max(280, s.clientWidth || 860), H = s.clientHeight || 220, R = 44, T = 12, B = 26, I = []; S.hist.days.forEach(function (d, i) { if (ok(H0.p[i])) I.push(i); });
    if (!I.length) { s.innerHTML = '<text x="14" y="30">No history yet.</text>'; return; }
    var v = I.map(function (i) { return H0.p[i]; }).concat(I.map(function (i) { return H0.b[i]; })).filter(ok), hi = Math.min(1, Math.max.apply(null, v) + .03), lo = Math.max(0, Math.min.apply(null, v) - .03), d0 = S.hist.days[I[0]], d1 = S.hist.days[I[I.length - 1]];
    function X(d) { return 8 + (W - R - 8) * (d - d0) / Math.max(1, d1 - d0); } function Y(p) { return T + (H - T - B) * (hi - p) / Math.max(.01, hi - lo); }
    s.setAttribute('viewBox', '0 0 ' + W + ' ' + H); var g = '', q = hi - lo > .5 ? .2 : hi - lo > .2 ? .1 : .05;
    for (var a = Math.ceil(lo / q) * q; a <= hi + 1e-9; a += q) g += '<line class="g" x1="8" x2="' + (W - R) + '" y1="' + Y(a) + '" y2="' + Y(a) + '"/><text x="' + (W - R + 6) + '" y="' + (Y(a) + 4) + '">' + Math.round(a * 100) + '%</text>';
    var y0 = +day0(d0).slice(0, 4) + 1, y1 = +day0(d1).slice(0, 4), ev = Math.max(1, Math.ceil((y1 - y0 + 1) / Math.max(2, Math.floor(W / 70))));
    for (var y = y0; y <= y1; y += ev) g += '<text text-anchor="middle" x="' + X(Date.UTC(y, 0, 1) / 864e5 - EP) + '" y="' + (H - 8) + '">' + y + '</text>';
    function P(k, c, w) { return '<path fill="none" stroke="' + c + '" stroke-width="' + w + '" d="' + I.map(function (i, j) { return (j ? 'L' : 'M') + X(S.hist.days[i]).toFixed(1) + ' ' + Y(H0[k][i]).toFixed(1); }).join('') + '"/>'; }
    s.innerHTML = g + P('p', '#338ced', 1.3) + P('b', '#79808f', 2);
    s.onpointermove = s.onpointerdown = function (e) { var r = s.getBoundingClientRect(), d = d0 + ((e.clientX - r.left) * W / r.width - 8) / (W - R - 8) * (d1 - d0), j = I[0]; I.forEach(function (i) { if (Math.abs(S.hist.days[i] - d) < Math.abs(S.hist.days[j] - d)) j = i; }); tip('<b>' + dm(day0(S.hist.days[j])) + ', ' + day0(S.hist.days[j]).slice(0, 4) + '</b><br>It would have said ' + pc(H0.p[j]) + '<br>Usual odds ' + pc(H0.b[j]) + '<br>' + (H0.y[j] == null ? 'not known yet' : H0.y[j] ? 'It happened' : 'It didn’t happen'), e); };
    s.onpointerleave = function () { tip(null); };
  }

  /* ---- the report card */
  function grades() {
    var q = S.d.short || {}, R = q.report || [], f = q.against_first || {}, n = q.graded || 0;
    $('sc-g-say').textContent = !n ? 'The first grades come on ' + dm(q.next_grade) + '.' : f.answer === 'better' ? 'Yes: measurably better than the copy from its first day.' : f.answer === 'worse' ? 'No: worse than the copy from its first day.' : many(n, 'prediction') + ' graded so far.';
    $('sc-g-why').innerHTML = (f.answer === 'better' || f.answer === 'worse' ? 'Both predicted the same ' + f.days + ' days. ' : 'Whether it’s getting better can be said after ' + (f.need || 40) + ' graded days beside the copy kept from its first day' + (f.days ? '; it has ' + f.days : '') + '. ') + 'One day is mostly chance, so short grades are noisy.';
    $('sc-g').innerHTML = '<table class="ap-tb"><thead><tr><th class="n">What it predicts</th>' + HZ.map(function (h) { return '<th>' + h[1] + '</th>'; }).join('') + '</tr></thead><tbody>' + SUB.map(function (s) {
      return '<tr><td class="n">' + s[1] + '</td>' + HZ.map(function (h) { var r = R.filter(function (x) { return x.subject === s[0] && x.h === h[0]; })[0] || {}; return '<td>' + (r.leans ? r.right + ' of ' + r.leans + ' right<br><span class="mut">usual ' + pc(r.usual) + '</span>' : r.n ? r.n + ' graded<br><span class="mut">no lean</span>' : '<span class="mut">not yet</span>') + '</td>'; }).join('') + '</tr>';
    }).join('') + '</tbody></table>';
    var K = q.checked || [], D = K.map(function (x) { return x.until; }).filter(function (x, i, a) { return a.indexOf(x) === i; }), d = D.indexOf(S.gd) < 0 ? D[0] : S.gd;
    if (!$('sc-g-l')) return;
    var L = K.filter(function (x) { return x.until === d; });
    $('sc-g-l').innerHTML = !L.length ? '' : '<div class="sc-h">What happened to the ones checked on ' + dm(d) + '</div><div class="ap-chips" id="sc-g-d"></div>' + L.map(function (x) {
      return '<div class="ap-r"><span>' + esc(x.name) + '<small>' + did(x) + '. It said ' + pc(x.odds) + (Math.round(x.odds * 100) === Math.round(x.base * 100) ? ', the usual odds' : ', the usual odds are ' + pc(x.base)) + (x.h === 'day' ? '' : ', on ' + dm(x.made)) + '.</small></span>' + pill(x.call == null ? ['No call', ''] : x.call ? ['Right', 'ok'] : ['Wrong', 'no']) + '</div>';
    }).join('') + '<p class="ap-note">No call: its odds stayed within 2 points of the usual ones, so there was nothing to be right or wrong about.</p>';
    if (D.length > 1) chips('sc-g-d', D.slice(0, 6).map(function (x) { return [x, dm(x)]; }), d, function (k) { S.gd = k; grades(); });
  }

  /* ---- what went wrong */
  function did(m) {
    if (!m.x) return 'It didn’t move';
    var up = m.x > 0, a = Math.abs(m.x), t = m.unit === '%' ? (a * 100).toFixed(1) + '%' : m.unit === 'points of yield' ? a.toFixed(2) + ' points' : m.unit === 'points' ? a.toFixed(1) + ' points' : '';
    return 'It ' + (up ? 'rose' : 'fell') + (t ? ' ' + t : '') + (ok(m.z) ? ', ' + Math.abs(m.z).toFixed(1) + ' times its usual move' : '');
  }
  function misses() {
    var q = S.d.short || {}, M = q.misses || [], n = q.miss_count || {}, c = q.changes || {}, tot = Object.keys(n).reduce(function (a, k) { return a + n[k]; }, 0);
    var calld = !q.graded ? 0 : (q.report || []).reduce(function (a, r) { return a + (r.leans || 0); }, 0);
    $('sc-m-say').textContent = tot ? many(tot, 'miss', 'misses') + ' taken apart: ' + list([['wrong', 'wrong'], ['guess', 'where it knew nothing'], ['unlucky', 'unlucky'], ['rare', 'hit by a rare move']].filter(function (k) { return n[k[0]]; }).map(function (k) { return n[k[0]] + ' ' + k[1]; })) + '.' : calld ? 'No misses yet: ' + (calld === 1 ? 'its one real call was right.' : 'all ' + calld + ' of its real calls were right.') : 'No misses to explain yet.';
    $('sc-m-why').innerHTML = (tot ? '' : calld ? (q.graded > calld ? 'The other ' + (q.graded - calld) + ' stayed at the usual odds, so they called nothing. ' : '') : 'The first can be explained on ' + dm(q.next_grade) + '. ') + 'It has tested ' + many(c.tested || 0, 'change') + ' to its own methods on past years; ' + (c.helped_history ? c.helped_history + ' helped clearly and ' + (c.helped_history === 1 ? 'is' : 'are') + ' on trial.' : 'none helped clearly enough to go on trial.') + ' A change is used only after ' + 40 + ' live days ahead.';
    $('sc-m').innerHTML = M.slice(0, 8 + S.more).map(function (m) {
      var v = VD[m.verdict] || [m.verdict, ''], t = m.tested;
      return '<div class="ap-card sc-m"><div class="sc-t">' + esc(m.name) + ' ' + pill(v) + '</div><p>On ' + dm(m.made) + ' it said ' + pc(m.odds) + ' by ' + dm(m.until) + ', against a usual ' + pc(m.base) + '. ' + did(m) + '.</p><p>' + esc(m.why.charAt(0).toUpperCase() + m.why.slice(1)) + '.</p>' +
        (m.misled.length ? row('Misled it: ' + m.misled.map(function (x) { return esc(lower(x)); }).join('; ')) : '') + (m.right.length ? row('Pointed the right way: ' + m.right.map(function (x) { return esc(lower(x)); }).join('; ')) : '') +
        (m.moved.length ? row('Moved far at the same time: ' + m.moved.map(function (x) { return esc(lower(x.what)) + ' ' + (x.by > 0 ? '+' : '−') + Math.abs(x.by) + x.unit; }).join('; '), null, 'that doesn’t show it was the cause') : '') +
        row('Change it tested: ' + esc(chg(m.change)), t ? { trial: 'on trial', hint: 'a hint', out: 'didn’t help' }[t] || 'tested' : 'in line') + '</div>';
    }).join('') + (M.length > 8 + S.more ? '<button type="button" class="ap-chip" id="sc-m-more">Show more</button>' : '');
    var b = $('sc-m-more'); if (b) b.onclick = function () { S.more += 12; misses(); };
    var T = c.trials || [];
    $('sc-t').innerHTML = T.length ? '<div class="sc-h">Changes on trial</div>' + T.map(function (t) { var k = calls().filter(function (x) { return x.id === t.id; })[0] || {}; return row(esc((k.name || t.id) + ({ day: ' the next day', week: ' in a week', month: ' in four weeks' }[k.h] || '') + ': ' + chg(t.what)), t.live + ' of 40 days', 'better on past years, in both halves'); }).join('') : '';
  }

  /* ---- risk to reward */
  function reward() {
    var r = S.d.reward; if (!r) return;
    var R = r.rows.slice().sort(function (a, b) { return b.ratio - a.ratio; }), t = (r.tests[r.shown || r.way] || {}).unseen || {}, spy = R.filter(function (x) { return x.id === 'SPY'; });
    $('sc-r-say').textContent = 'Most for the danger now: ' + list(R.slice(0, 3).map(function (x) { return x.id === 'DXY' ? 'the US dollar' : lower(x.name); })) + '.';
    $('sc-r-why').innerHTML = (t.list ? (t.list.sharpe > t.all.sharpe && t.luck < .05 ? '' : 'Take the order lightly. ') + 'Since 2011 its first five earned ' + t.list.sharpe.toFixed(2) + '% a year for every 1% it swung. Holding every market at equal danger earned ' + t.all.sharpe.toFixed(2) + '%, and the S&amp;P 500 ' + (ok(r.spy.sharpe) ? r.spy.sharpe.toFixed(2) + '%' : '–') + '. ' : '') + (!t.list || t.list.sharpe <= t.all.sharpe ? 'Spreading wide has paid better than picking.' : t.luck < .05 ? 'That lead was too clear for luck.' : 'That lead could be luck.');
    var CLS = {}; r.rows.forEach(function (x) { CLS[x.cls] = 1; });
    chips('sc-r-c', [['all', 'All']].concat(['stocks', 'sectors', 'bonds', 'currencies', 'commodities', 'crypto'].filter(function (k) { return CLS[k]; }).map(function (k) { return [k, k.charAt(0).toUpperCase() + k.slice(1)]; })), S.cls, function (k) { S.cls = k; reward(); });
    var L = spy.concat(R.filter(function (x) { return x.id !== 'SPY' && (S.cls === 'all' || x.cls === S.cls); })), mx = Math.max.apply(null, L.map(function (x) { return -x.loss; })), mg = Math.max(mx, Math.max.apply(null, L.map(function (x) { return x.gain; })));
    $('sc-r').innerHTML = '<div class="sc-rr sc-rh"><span>Next four weeks</span><div><em>bad month</em><em>expected</em></div><b>gain per 1% of danger</b></div>' + L.map(function (x) {
      return '<div class="sc-rr' + (x.id === 'SPY' ? ' ref' : '') + '" title="Chance it beats bills: ' + pc(x.odds) + '. A good month: ' + sg(x.good) + '"><span>' + esc(x.name) + '</span><div><i class="dn" style="width:' + (40 * -x.loss / mg).toFixed(1) + '%"></i><i class="up" style="width:' + (40 * Math.max(0, x.gain) / mg).toFixed(1) + '%"></i><em style="right:' + (50 + 40 * -x.loss / mg).toFixed(1) + '%">' + sg(x.loss, 0) + '</em><em style="left:' + (50 + 40 * Math.max(0, x.gain) / mg).toFixed(1) + '%">' + sg(x.gain) + '</em></div><b>' + (ok(x.ratio) ? (x.ratio).toFixed(2) + '%' : '–') + '</b></div>';
    }).join('');
    $('sc-r-note').innerHTML = '<b>Bad month:</b> the average of the worst tenth of four-week outcomes, sized to how much it swings now. <b>Expected</b> includes the yield on bills. For single stocks and ETFs, see <a href="/best-trades.html">Best trades</a> and <a href="/proven-tools.html">Proven tools</a>.' + ((r.live || []).length ? ' Live so far: its first five ' + sg(avg(r.live, 'list')) + ' a month, all ' + sg(avg(r.live, 'all')) + ', S&amp;P 500 ' + sg(avg(r.live, 'spy')) + '.' : ' Its first live grade comes on ' + dm(r.next_grade) + '.');
  }
  function avg(a, k) { var z = a.map(function (x) { return x[k]; }).filter(ok); return z.length ? z.reduce(function (p, q) { return p + q; }, 0) / z.length : null; }

  /* ---- ways of making money */
  function ways() {
    var w = S.d.ways; if (!w) return; var R = w.rows, g = R.filter(function (x) { return x.verdict === 'works'; }), s = R.filter(function (x) { return x.verdict === 'safer'; }), K = {};
    $('sc-w-say').textContent = 'Of ' + R.length + ' ways tested, ' + (g.length || 'none') + ' beat luck and ' + (s.length || 'none') + ' cut the falls.';
    $('sc-w-why').innerHTML = 'Each was tested on 1996 to 2010 and again since 2011, after costs, against simply holding the same thing.' + (g.length ? ' What worked: ' + list(g.map(function (x) { return esc(lower(x.name)); })) + '.' : '');
    R.forEach(function (x) { K[x.kind] = 1; });
    chips('sc-w-c', [['all', 'All']].concat(Object.keys(K).map(function (k) { return [k, k.charAt(0).toUpperCase() + k.slice(1)]; })), S.kind, function (k) { S.kind = k; ways(); });
    $('sc-w').innerHTML = R.filter(function (x) { return S.kind === 'all' || x.kind === S.kind; }).map(function (x) {
      var a = (x.late || {}).way, b = (x.late || {}).ref;
      return '<div class="ap-card sc-m"><div class="sc-t">' + esc(x.name) + ' ' + pill(WV[x.verdict]) + '</div><p>' + esc(x.how) + '</p>' + (a ? row('A year since 2011, above bills', sg(a.y), b ? 'just holding: ' + sg(b.y) : '') + row('Worst fall', sg(a.worst, 0), b ? 'just holding: ' + sg(b.worst, 0) : '') : row('Not enough history to judge')) +
        (x.verdict === 'no' || x.verdict === 'short' ? '' : row('Holds now', (x.now || []).length ? x.kind === 'options' && x.cash ? 'one month of insurance, sold' : x.now.slice(0, 3).map(function (n) { return esc(n[0]) + (n[1] === 1 ? '' : ' ' + Math.round(n[1] * 100) + '%'); }).join(', ') : 'nothing, in cash')) + (x.note ? '<p class="mut">' + esc(x.note.charAt(0).toUpperCase() + x.note.slice(1)) + '.</p>' : '') + '</div>';
    }).join('');
    $('sc-w-no').innerHTML = '<div class="sc-h">Can’t be tested with the data here</div>' + (w.cant || []).map(function (x) { return row(esc(x[0]), null, esc(x[2])); }).join('');
  }

  /* ---- claims */
  function claims() {
    var c = S.d.claims; if (!c) return; var f = c.total.fact, r = c.total.rule, T = function (k) { return f[k] + r[k]; }, all = T('held') + T('failed') + T('open'), t = c.today_read || {};
    $('sc-c-say').textContent = 'Of ' + num(all) + ' claims it read, ' + num(T('held')) + ' held up on JustHodl’s own data.';
    $('sc-c-why').innerHTML = num(T('failed')) + ' failed and ' + num(T('open')) + ' can’t be tested here. Only rules that held up may touch a prediction: ' + many(c.used || 0, 'rule') + ' so far. ' + (c.read && c.read.videos_wait ? many(c.read.videos_wait, 'video waits', 'videos wait') + ' until the transcript’s numbers are checked.' : '');
    $('sc-c-bar').innerHTML = ['held', 'failed', 'open'].map(function (k) { return '<i class="c-' + k + '" style="flex:' + Math.max(T(k), all * .004) + '" title="' + CL[k][0] + ': ' + num(T(k)) + '"></i>'; }).join('');
    $('sc-c-key').innerHTML = ['held', 'failed', 'open'].map(function (k) { return '<span><i class="c-' + k + '"></i>' + CL[k][0] + ' ' + num(T(k)) + ' (' + many(f[k], 'fact') + ', ' + many(r[k], 'rule') + ')</span>'; }).join('');
    chips('sc-c-c', [['today', 'New today (' + num(c.today_n) + ')'], ['held', 'Held up'], ['failed', 'Failed'], ['open', 'Can’t be tested']], S.cl, function (k) { S.cl = k; claims(); });
    var L = S.cl === 'today' ? c.today : c.lists[S.cl];
    $('sc-c').innerHTML = L.length ? L.slice(0, 30).map(function (x) {
      var w = (x.web || []).filter(function (s) { return /^https:\/\//.test(s.url || ''); }).map(function (s) { return '<a href="' + esc(s.url) + '" target="_blank" rel="noopener noreferrer">' + esc(s.by || 'the web') + '</a>'; });
      return row(esc(x.words), pill(CL[x.status]), esc(x.why) + '. From ' + (x.from || []).filter(function (k) { return k !== 'web' || !w.length; }).map(function (k) { return FROM[k]; }).concat(w).join(' and ') + (x.sources > 1 ? ', ' + x.sources + ' sources' : ''));
    }).join('') : row('Nothing here yet.');
    var Q = (c.trust || []).filter(function (x) { return x[1] + x[2] >= 5; });
    $('sc-c-t').innerHTML = Q.length ? '<div class="sc-h">How often each source’s facts were right</div>' + Q.slice(0, 8).map(function (x) { return row(esc(x[0]), x[1] + ' of ' + (x[1] + x[2])); }).join('') : '';
  }

  /* ---- his brain (Khalid, 2026-12-28 15:38 UTC: "thats where i keep feeding it the most important financial intel") */
  var BL = { often: 'You wrote most often', held: 'Held up', failed: 'Failed', open: 'Can’t be tested' };
  function brain() {
    var b = (S.d.claims || {}).brain, t; if (!$('sb-say')) return;
    if (!b || !b.read) { $('s-brain').hidden = true; return; }
    $('s-brain').hidden = false; t = b.today || {}; var tested = b.status.held + b.status.failed;
    $('sb-say').textContent = b.left > 25 ? 'It has read ' + num(b.read) + ' of the ' + num(b.total) + ' notes in your brain so far.' : 'It has read your whole brain: ' + num(b.read) + ' notes, ' + num(b.words) + ' words.';
    var v = b.videos || {};
    $('sb-why').innerHTML = num(b.with) + ' of them say that one thing leads to another. That gave ' + many(b.ideas, 'different idea') + ', and ' + num(b.status.held) + ' of the ' + num(tested) + ' it could test held up on JustHodl’s data. New notes are read four times a day.' + (v.total ? ' It also read ' + num(v.read) + ' of the ' + many(v.total, 'video') + ' you saved, ' + num(v.words) + ' words, after your own notes. A video is another person’s words: however many say a thing, together they count as one more note.' : '');
    var T = [['Notes read', num(b.read), num(b.none) + ' are about markets but say nothing it can test, ' + num(b.off) + ' are about other things'], ['Ideas found', num(b.ideas), num(b.ideas - b.once) + ' stand in more than one note'],
      ['Held up', num(b.status.held), 'only these may touch a prediction'], ['Read today', num(t.read || 0), (t.videos ? 'and ' + many(t.videos, 'video') + ', ' : '') + (t.read || t.videos ? many(t.ideas || 0, 'new idea') : 'no new notes yet')]];
    $('sb-tiles').innerHTML = T.map(function (x) { return '<div class="ap-t"><span>' + x[0] + '</span><b>' + x[1] + '</b><small>' + x[2] + '</small></div>'; }).join('');
    now(b.now || []); map(b.map || {});
    var w = b.way || [0, 0], o = b.way_often || [0, 0], P = function (x) { return Math.round(100 * x[0] / x[1]); };
    $('sb-way').innerHTML = w[1] >= 20 ? 'History moved the way your notes say in ' + num(w[0]) + ' of ' + num(w[1]) + ' ideas (' + P(w) + '%). Guessing gets about half.' + (o[1] >= 20 ? ' For ideas you wrote three times or more it was ' + num(o[0]) + ' of ' + num(o[1]) + ' (' + P(o) + '%).' : '') : '';
    chips('sb-c', Object.keys(BL).map(function (k) { return [k, BL[k] + (k === 'often' ? '' : ' (' + num(b.status[k]) + ')')]; }), S.br, function (k) { S.br = k; S.brn = 0; brain(); });
    var L = S.br === 'often' ? b.often : b.lists[S.br];
    $('sb-list').innerHTML = L.length ? L.slice(0, S.brn ? 40 : 10).map(function (x) { return row(esc(x.words), pill(CL[x.status]), said(x.n, x.videos) + (x.notes > x.n ? ' (' + num(x.notes) + ' with near copies)' : '') + '. ' + esc(cap(x.why)) + (x.status === 'held' && x.on ? '. The sign is on now' : '') + '.'); }).join('') + (!S.brn && L.length > 10 ? '<button type="button" class="ap-chip" data-more="1" style="margin-top:8px">Show more</button>' : '') : row('Nothing here yet.');
    $('sb-list').onclick = function (e) { if (e.target.closest('[data-more]')) { S.brn = 1; brain(); } };
    $('sb-w').innerHTML = weight(b.weight || []);
    $('sb-lack').innerHTML = (b.lack || []).slice(0, 8).map(function (x) { return row(esc(cap(x[0])), many(x[1], 'time')); }).join('') || row('Nothing.');
  }
  var UPDOWN = { recession: ['more likely', 'less likely'], yield_10y: ['higher', 'lower'], junk_spread: ['wider', 'narrower'] };
  function by(v, id) { return !ok(v) ? '–' : id === 'recession' ? Math.round(v) + '% had one' : (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(1) + (id === 'yield_10y' || id === 'junk_spread' ? ' points' : '%'); }
  function now(L) {
    var N = L.filter(function (x) { return x['for'] + x.against; }), good = L.filter(function (x) { return x.record && x.record.works; });
    $('sb-now-note').textContent = N.length ? 'How many of your ideas have their sign on today, and which way they point. Blue says higher, orange says lower. ' + (good.length ? 'Listening to this count worked in the past for ' + list(good.map(function (x) { return lower(x.name); })) + '; for the others it did no better than luck.' : 'Listening to this count did no better than luck in the past, so it touches no prediction.') : 'None of your ideas has its sign on today.';
    $('sb-now').innerHTML = N.map(function (x) {
      var w = UPDOWN[x.id] || ['higher', 'lower'], f = Math.round(100 * x.share), s = x.share >= .6 ? 'Says ' + w[0] : x.share <= .4 ? 'Says ' + w[1] : 'Split', r = x.record;
      return '<button type="button" class="sb-v' + (S.bv === x.id ? ' on' : '') + '" data-v="' + x.id + '" aria-expanded="' + (S.bv === x.id) + '"><span>' + esc(x.name) + '</span><div>' + (x['for'] ? '<i class="f" style="flex:' + Math.max(f, 6) + '">' + x['for'] + '</i>' : '') + (x.against ? '<i class="a" style="flex:' + Math.max(100 - f, 6) + '">' + x.against + '</i>' : '') + '</div><span class="ap-p' + (r && r.works ? ' ok' : '') + '">' + s + '</span></button>' +
        (S.bv === x.id ? '<div class="ap-card sc-d">' + x.signs.map(function (g) { return row(esc(g[0]), g[1] > 0 ? w[0] : w[1], lower(said(g[2], g[3]))); }).join('') + (r ? row('Since 1996, after months when more signs said ' + w[0], by(r.up, x.id), 'against ' + by(r.down, x.id) + ' after the other months. ' + (r.works ? 'Too large for luck' : 'Not more than luck gives')) : '') + '</div>' : '');
    }).join('');
    $('sb-now').onclick = function (e) { var t = e.target.closest('[data-v]'); if (t) { var k = t.getAttribute('data-v'); S.bv = S.bv === k ? null : k; now(L); } };
  }
  function said(n, v) { return 'In ' + (n || !v ? many(n, 'note') : '') + (n && v ? ' and ' : '') + (v ? many(v, 'video') + (n ? '' : ', not in your own notes') : ''); }
  function cap(s) { return s ? s.charAt(0).toUpperCase() + s.slice(1) : s; }
  function weight(W) {
    var N = { 0: 'Your links count up to three times as much', 1: 'Only what your notes link to it' };
    var r = W.filter(function (x) { return x.tried; }).map(function (x) { return row(N[W.indexOf(x)], x.better + ' of ' + x.tried, 'predictions came nearer the truth in both parts of history' + (x.trial.length ? '; ' + x.trial.length + ' clearly enough to be on trial now' : '; none clearly enough to rule out luck') + (x.used.length ? '; in use for ' + x.used.length : '')); }).join('');
    return (r || row('The first tests run with the next lesson.')) + '<p class="ap-note">It is used for a prediction only after it also did better on 40 graded days.</p>';
  }
  function map(m) {
    var R = m.rows || [], C = m.cols || [], X = {}, top = 1; if (!R.length) { $('sb-map').innerHTML = ''; return; }
    m.cells.forEach(function (c) { X[c[0] + '|' + c[1]] = c; top = Math.max(top, c[2]); });
    $('sb-map-note').textContent = 'Each number is how many times your notes say that the row moves the column, near copies counted once. The more often, the stronger the color.';
    $('sb-map').innerHTML = '<table class="sb-m"><thead><tr><th>When this moves</th>' + C.map(function (c) { return '<th scope="col">' + esc(c[1]) + '</th>'; }).join('') + '</tr></thead><tbody>' + R.map(function (r, i) {
      return '<tr><th scope="row">' + esc(r[1]) + '</th>' + C.map(function (c, j) {
        var x = X[i + '|' + j]; if (!x) return '<td></td>';
        var same = x[3] >= 0, a = (.22 + .78 * Math.sqrt(x[2] / top)).toFixed(2);
        return '<td class="' + (x[4] ? 'h' : '') + '" data-t="' + i + '|' + j + '" style="background:' + (same ? 'rgba(42,120,214,' : 'rgba(210,84,24,') + a + ')">' + x[2] + '</td>';
      }).join('') + '</tr>';
    }).join('') + '</tbody></table>';
    $('sb-key').innerHTML = '<span><i class="k" style="background:#2a78d6"></i>they move the same way</span><span><i class="k" style="background:#d25418"></i>they move against each other</span><span><i style="width:8px;height:8px;border-radius:50%;background:#39ff14"></i>at least one idea held up</span>';
    var show = function (e) {
      var t = e.target.closest && e.target.closest('[data-t]'); if (!t) { tip(); return; }
      var x = X[t.getAttribute('data-t')], r = R[x[0]][1], c = C[x[1]][1];
      tip('<b>' + esc(r) + ' and ' + esc(lower(c)) + '</b><br>' + many(x[2], 'time') + ' in your notes, ' + many(x[5], 'different idea') + '<br>' + (Math.abs(x[3]) < x[2] * .34 ? 'your notes say both ways' : x[3] > 0 ? 'mostly the same way' : 'mostly against each other') + '<br>' + (x[4] ? x[4] + ' held up on history' : 'none held up so far'), e);
    };
    $('sb-map').onmousemove = show; $('sb-map').onclick = show; $('sb-map').onmouseleave = function () { tip(); };
  }

  /* ---- repairs */
  function health() {
    var h = S.d.health || {}, r = h.runs || {}, o = [], bad = (h.broken || []).length + (r.broken || []).length, L = h.late || [];
    var fixed = (r.recovered || 0) + (h.mended || []).length;
    $('sc-h-say').textContent = bad ? 'Something is broken that it couldn’t repair.' : L.length ? 'It runs, but ' + many(L.reduce(function (a, x) { return a + (x.n || 1); }, 0), 'reading') + ' stopped updating at the source.' : 'Everything ran, and every input is on time.';
    $('sc-h-why').innerHTML = 'It repairs what is safe: it runs a failed lesson again, uses the last good copy of a missing input, and falls back to the usual odds where its own went wrong. It can’t restart JustHodl’s engines.';
    (h.broken || []).forEach(function (b) { o.push(row(esc(b.what.charAt(0).toUpperCase() + b.what.slice(1)), pill(['Failed', 'no']), 'the page shows the last good result')); });
    o.push(row('Runs this week', num(r.week || 0), (r.failed ? r.failed + ' failed, ' + (r.recovered || 0) + ' made good by a later run' : 'none failed') + (r.again ? '; ' + r.again + ' needed a second try' : '')));
    if (h.daily === 'failed') o.push(row('Last nightly lesson', pill(['Failed', 'no']), 'twice; the versions from before stay in use'));
    (h.mended || []).forEach(function (m) { o.push(row(esc(m.name), pill(['Repaired', 'ok']), 'its source didn’t answer, so the last good copy stands in, up to ' + dm(m.until))); });
    Object.keys(h.rests || {}).forEach(function (k) { var c = calls().filter(function (x) { return x.id === k; })[0] || {}; o.push(row(esc(c.name || k), pill(['Resting', '']), 'since ' + dm(h.rests[k]) + ', because its live grades went bad')); });
    if (!fixed) o.push(row('Repairs it had to make', 'none'));
    $('sc-h').innerHTML = o.join('');
    $('sc-h-l').innerHTML = L.length ? '<div class="sc-h">Inputs that are late</div>' + L.slice(0, 15).map(function (x) { return row(esc(x.name) + (x.of > 1 ? ' (' + x.n + ' of its ' + x.of + ' readings)' : ''), 'last ' + dm(x.last), x.days + ' days old, so it no longer counts'); }).join('') + (h.late_n > 15 ? row('And ' + (h.late_n - 15) + ' more') : '') : '';
  }

  function start() {
    fetch(DOC, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }).then(function (d) {
      S.d = d; [brain, next, grades, misses, reward, ways, claims, health].forEach(function (f) { try { f(); } catch (e) { if (window.console) console.error('school', f.name, e); } });
      var s = /^#(s-[a-z]+)$/.exec(location.hash || ''); if (s && $(s[1]) && $(s[1]).scrollIntoView) $(s[1]).scrollIntoView({ block: 'start' });
      document.documentElement.setAttribute('data-sc-ready', '1');
    }).catch(function (e) { $('sc-n-say').textContent = e && /40[34]/.test(e.message) ? 'Its first short predictions come with the next lesson.' : 'Its short predictions could not be read (' + (e && e.message) + '). Reload in a minute.'; });
    var t; window.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.id && S.hist && $('sc-line')) line(S.id); }, 150); });
  }
  window.JHAiSchool = { state: function () { return S; }, pick: function (id) { var c = calls().filter(function (x) { return x.id === id; })[0]; if (c) { S.h = c.h; S.id = id; next(); } } };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
