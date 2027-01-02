/* jh-ai-progress.js 1.1.1 - ai-progress.html, "My AI model" (Khalid, 2026-12-27 04:05 UTC: "my ai model should have an icon under go
   and it should show me its progress daily as of what did it learn that day and up until now").
   Reads data/market-ai/progress.json, the diary the daily run writes (scripts/market_ai/progress.py). Days without a lesson stay in it.
   jh-reskin-skip: the day colours carry a meaning. */
(function () {
  'use strict';
  var DOC = '/data/market-ai/progress.json', S = { d: null, day: null, m: 'odds' };
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], WD = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
  var KEY = [['learned', 'Learned something useful'], ['nothing', 'Studied, nothing useful came of it'], ['looked', 'Markets closed, didn’t study'], ['missed', 'No lesson']];
  var SAID = { held: 'passed both halves of history', held_thin: 'passed, but on few cases', partly: 'worked in one half of history only', failed: 'didn’t work in history', chance: 'no better than chance', too_few: 'too few cases to judge' };
  var PASS = { held: 1, held_thin: 1 }, MODE = [['odds', 'All its odds'], ['assets', 'Asset classes'], ['stocks', 'Stocks'], ['funds', 'ETFs']];
  function $(i) { return document.getElementById(i); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function num(v) { return ok(v) ? v.toLocaleString('en-US') : '–'; }
  function dm(d) { return MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)); }
  function many(n, w, ws) { return num(n) + ' ' + (n === 1 ? w : ws || w + 's'); }
  function clock(t) { return new Intl.DateTimeFormat('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }).format(new Date(t)); }
  function lower(s) { return /^(S&P|VIX|Fed |High yield)/.test(s) ? s : s.charAt(0).toLowerCase() + s.slice(1); }
  function row(a, b, small) { return '<div class="ap-r"><span>' + a + (small ? '<small>' + small + '</small>' : '') + '</span>' + (b == null ? '' : '<b>' + b + '</b>') + '</div>'; }
  function chips(id, list, cur, cb) {
    $(id).innerHTML = list.map(function (x) { return '<button type="button" class="ap-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    $(id).onclick = function (e) { var t = e.target.closest('[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function tip(html, e) { var t = $('ap-tip'); if (!html) { t.hidden = true; return; } t.innerHTML = html; t.hidden = false; t.style.left = Math.max(6, Math.min(e.clientX + 14, innerWidth - t.offsetWidth - 8)) + 'px'; t.style.top = Math.max(6, Math.min(e.clientY + 14, innerHeight - t.offsetHeight - 8)) + 'px'; }

  /* how much of the way from the usual miss to none: +1.2 means 1.2% smaller misses than the version before */
  function step(v) { if (!ok(v.now) || !ok(v.was)) return null; return v.better === 'lower' ? (v.was - v.now) / v.was : v.now - v.was; }
  function real(v) { var s = step(v); return v.what === 'new' && s != null && (v.better === 'lower' ? s > .005 : s > .002); }
  function by(k) { return S.d.days.filter(function (e) { return e.day === k; })[0]; }
  function studied() { return S.d.days.filter(function (e) { return e.studied; }); }
  function newest() { var a = studied(); return a[a.length - 1]; }

  function strip() {
    $('ap-days').innerHTML = S.d.days.map(function (e) {
      return '<button type="button" class="ap-d' + (e.day === S.day ? ' on' : '') + '" data-day="' + e.day + '" aria-pressed="' + (e.day === S.day) + '" title="' + esc((KEY.filter(function (k) { return k[0] === e.state; })[0] || ['', 'First lesson'])[1]) + '">' + WD[new Date(e.day + 'T00:00:00Z').getUTCDay()] + '<b>' + dm(e.day) + '</b><i class="st-' + e.state + '"></i></button>';
    }).join('');
    $('ap-days').onclick = function (e) { var t = e.target.closest('[data-day]'); if (t) { S.day = t.getAttribute('data-day'); strip(); day(); } };
    var on = $('ap-days').querySelector && $('ap-days').querySelector('.on'); if (on && on.offsetLeft) $('ap-days').scrollLeft = on.offsetLeft - 80;
    $('ap-key').innerHTML = KEY.map(function (k) { return '<span><i class="st-' + k[0] + '"></i>' + k[1] + '</span>'; }).join('');
  }

  function headline(e) {
    var n = e.notes || {}, V = e.versions || [], up = V.filter(real), w = [], good = (n.found || []).concat(n.changed || []).filter(function (x) { return PASS[x.now]; });
    if (e.state === 'missed') return ['No lesson on ' + dm(e.day) + '.', 'The nightly run didn’t happen or didn’t finish, so the predictions stayed as they were.'];
    if (e.state === 'looked') return ['It learned nothing on ' + dm(e.day) + '.', 'Markets were closed. It looked ' + (e.runs.length === 1 ? 'once' : e.runs.length + ' times') + ' for new closes, found none and stopped, without reading your notes or the web. Since Dec 26 it studies those on closed days too.'];
    if (e.state === 'first') return ['Its first lessons.', 'It was taught on the closes of Dec 23, then again on those of Dec 24. That first copy is kept as it was, to measure everything after it.'];
    up.forEach(function (v) { w.push(lower(v.name) + ' did better on its exam'); });
    good.slice(0, 3).forEach(function (x) { w.push('an idea from your notes ' + SAID[x.now] + ': ' + lower(x.words)); });
    (e.switched || []).forEach(function (x) { w.push('it changed its method for ' + (nm(x.id) || x.id)); });
    (e.helps_new || []).forEach(function (x) { w.push('reading ' + x.what + ' now clearly helps ' + lower(x.on)); });
    if (w.length) return ['It learned something useful on ' + dm(e.day) + '.', esc(w.join('; ').replace(/^./, function (c) { return c.toUpperCase(); })) + '.'];
    return ['It learned nothing useful on ' + dm(e.day) + '.', (e.closed ? 'Markets were closed, so it had no new closes to be taught on. It studied your notes and the web instead, and nothing it found changes a prediction.' : 'It took in the day’s closes and was taught again, but no new version did clearly better and no new idea passed its test.')];
  }
  function nm(id) { var e = newest(); var v = ((e && e.versions) || []).filter(function (x) { return x.id === id; })[0]; return v ? lower(v.name) : ''; }

  function day() {
    var e = by(S.day), h = headline(e), n = e.notes || {}, d = e.data || {}, w = e.web || {}, t = e.tested || {}, V = e.versions || [], o = [];
    $('ap-say').textContent = h[0]; $('ap-why').innerHTML = h[1];
    if (!e.studied) { ['new', 'test', 'kept', 'out'].forEach(function (k) { $('ap-' + k).innerHTML = row('Nothing that day.'); }); return; }
    /* new */
    o.push(row('Closes it learned from', e.closed ? 'none new' : dm(e.as_of)));
    if (ok(d.points)) o.push(row('New readings from the engines, markets and sources', num(d.points), Object.keys(d.groups || {}).sort(function (a, b) { return d.groups[b] - d.groups[a]; }).slice(0, 4).map(function (k) { return esc(k) + ' ' + num(d.groups[k]); }).join(', ')));
    else o.push(row('Dated readings it learned from', num(d.readings), 'new ones are counted from Dec 26 on'));
    if (d.new_series) o.push(row('Readings it had never seen before', num(d.new_series)));
    if (n.ok === false) o.push(row('Your notes could not be read that day')); else if (ok(n.total)) o.push(row('Your notes', num(n.new) + ' new', num(n.total) + ' read in all'));
    if (n.ok !== false && ok(n.videos)) o.push(row('Videos written out in your notes', num(n.videos_new) + ' new', n.videos ? num(n.videos) + ' in all' + (n.words_new ? ', ' + num(n.words_new) + ' new words' : '') : 'none yet'));
    if (ok(w.companies)) o.push(row('Companies whose web lookups it follows', ok(w.companies_new) ? num(w.companies_new) + ' new' : num(w.companies), ok(w.companies_new) ? num(w.companies) + ' in all' : ''));
    if (ok(w.points)) o.push(row('New readings of news and web interest', num(w.points)));
    $('ap-new').innerHTML = o.join('');
    /* tested */
    o = [row('Methods, each on every past year', num(t.recipes)), row('Other ways to pick stocks and ETFs', num(t.ways), 'your notes’ way, web lookups, corrections for its own mistakes')];
    if (ok(t.ideas)) o.push(row('Ideas the reader found in your notes', num(t.ideas), ok(n.passed) ? num(n.passed) + ' pass' : ''));
    if (!e.closed && V.length) o.push(row('New versions, each on an exam it hadn’t seen', num(V.length)));
    o.push(row('Past predictions graded', num(e.graded_new || 0), e.graded_new ? '' : 'the first can be graded on ' + dm(S.d.first_grade)));
    $('ap-test').innerHTML = o.join('');
    /* kept */
    var A = V.filter(function (v) { return v.what === 'new' || v.what === 'first'; }), up = A.filter(real), same = A.length - up.length, F = (n.found || []), C = (n.changed || []);
    o = [];
    up.forEach(function (v) { var s = step(v); o.push(row('<b>' + esc(v.name) + '</b>', v.better === 'lower' ? (s * 100).toFixed(1) + '%' : '+' + (s * 100).toFixed(1), v.better === 'lower' ? 'smaller misses on the exam than the version before' : 'better order on the exam, on a scale of 100')); });
    if (same > 0) o.push(row(up.length ? 'Other new versions, as good as the ones before' : 'New versions, as good as the ones before', num(same), 'they know the newest closes, but aren’t better'));
    F.filter(function (x) { return PASS[x.now]; }).forEach(function (x) { o.push(row(esc(x.words), 'on trial', SAID[x.now])); });
    C.filter(function (x) { return PASS[x.now]; }).forEach(function (x) { o.push(row(esc(x.words), 'on trial', 'now ' + SAID[x.now])); });
    (e.switched || []).forEach(function (x) { o.push(row('New method for ' + esc(nm(x.id) || x.id), 'in use', esc(x.to))); });
    $('ap-kept').innerHTML = o.join('') || row(e.closed ? 'Nothing. Without new closes, yesterday’s versions stay in use.' : 'Nothing.');
    /* thrown out */
    o = [];
    V.filter(function (v) { return v.what === 'kept'; }).forEach(function (v) { o.push(row('New version of ' + esc(lower(v.name)), 'refused', ok(v.tried) && ok(v.was) ? 'its exam was worse: ' + ex(v, v.tried) + ' against ' + ex(v, v.was) : 'it did worse on its exam')); });
    F.concat(C).filter(function (x) { return !PASS[x.now]; }).forEach(function (x) { o.push(row(esc(x.words), 'out', SAID[x.now] || esc(x.now))); });
    if (t.ways) o.push(row('Other ways to pick stocks and ETFs', 'not used', 'none is clearly better in unseen years and ahead on 40 live graded days'));
    $('ap-out').innerHTML = o.join('') || row('Nothing.');
  }
  function ex(v, x) { return !ok(x) ? '–' : v.better === 'lower' ? (x * 100).toFixed(1) : (x * 100).toFixed(1); }

  function totals() {
    var t = S.d.totals, e = newest() || {}, n = e.notes || {};
    $('ap-tot-sub').textContent = 'since ' + dm(S.d.start) + ', ' + many(t.days, 'day');
    function T(a, b, c) { return '<div class="ap-t"><span>' + a + '</span><b>' + b + '</b><small>' + c + '</small></div>'; }
    $('ap-tiles').innerHTML = T('Days it studied', t.studied + ' of ' + t.days, [t.nothing ? t.nothing + ' taught it nothing useful' : '', t.looked ? t.looked + ' closed and not studied' : '', t.missed ? t.missed + ' missed' : ''].filter(Boolean).join(', ') || 'none missed') +
      T('New versions taught', num(t.taught), num(t.adopted) + ' used, ' + num(t.refused) + ' refused, ' + num(t.gained) + ' clearly better') +
      T('Your notes read', num(t.notes), t.videos ? many(t.videos, 'video') + ' written out' : 'no videos yet') +
      T('Ideas in testing', num((t.ideas || 0) + (S.d.reviewed || 0)), num(S.d.reviewed) + ' from the first review, ' + num(t.ideas) + ' it found itself') +
      T('Changes of method', num(t.switched), t.switched ? 'each had to win twice' : 'none has earned it yet') +
      T('New readings taken in', num(t.points), 'counted since Dec 26') +
      T('Companies followed on the web', num(t.companies), 'about 50 to 100 more a day') +
      T('Predictions graded', num(t.graded), t.graded ? 'each once, never changed' : 'the first on ' + dm(S.d.first_grade));
  }

  function better() {
    var e = newest(), s = (e && e.score) || {}, g = ok(s.odds) && ok(s.odds_first) ? s.odds - s.odds_first : null, V = (e && e.versions) || [], up = 0, dn = 0, eq = 0, L = S.d.live_first || {}, ids = Object.keys(L);
    V.forEach(function (v) { if (!ok(v.now) || !ok(v.first)) return; var d = v.better === 'lower' ? (v.first - v.now) / v.first : (v.now - v.first), lim = v.better === 'lower' ? .005 : .002; if (d > lim) up++; else if (d < -lim) dn++; else eq++; });
    var say = up > dn + 2 ? 'Better on the exam, not yet proven live.' : dn > up + 2 ? 'Worse on the exam than on its first day.' : 'Not measurably, so far.';
    if (ids.length) {
      var a = 0, b = 0, n = 0; ids.forEach(function (i) { var r = S.d.live[i]; if (r) { a += r.miss * L[i].days; b += L[i].first * L[i].days; n += L[i].days; } });
      if (n >= 40 * 13) say = a < b * .98 ? 'Yes: smaller misses on live days.' : a > b * 1.02 ? 'No: larger misses on live days.' : 'No clear difference on live days.';
    }
    $('ap-b-say').textContent = say;
    $('ap-b-why').innerHTML = 'Of ' + (up + dn + eq) + ' things it predicts, ' + (up || 'none') + (up === 1 ? ' does' : ' do') + ' better on the exam than its first-day copy, ' + (dn || 'none') + (dn === 1 ? ' does' : ' do') + ' worse and ' + eq + (eq === 1 ? ' is' : ' are') + ' the same. The real test is live: both predict every day, and the first grades come on ' + dm(S.d.first_grade) + '.';
    chips('ap-b-c', MODE, S.m, function (k) { S.m = k; better(); });
    line();
  }
  function line() {
    var s = $('ap-line'), W = Math.max(290, s.clientWidth || 900), H = s.clientHeight || 250, L = 10, R = 52, T = 14, B = 28, k = S.m, P = studied().filter(function (e) { return e.score && ok(e.score[k]); }), pc = k === 'odds';
    s.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
    $('ap-b-key').innerHTML = '<span><i style="background:#338ced"></i>Today’s AI</span><span><i style="background:#e76624"></i>Copy from its first day</span>';
    $('ap-b-note').innerHTML = (pc ? '<b>Higher is better.</b> How much smaller its misses are than the usual odds’, on the latest year. ' : '<b>Higher is better.</b> How well it put ' + { assets: 'the asset classes', stocks: 'stocks', funds: 'ETFs' }[k] + ' in order on the latest year; 100 is a perfect order, 0 is a coin toss. ') + 'Neither copy had seen the answers.';
    if (!P.length) { s.innerHTML = '<text x="14" y="30">The first point comes with the next lesson.</text>'; return; }
    var a = P.map(function (e) { return e.score[k] * 100; }), f = P.map(function (e) { return ok(e.score[k + '_first']) ? e.score[k + '_first'] * 100 : null; }), all = a.concat(f.filter(ok)).concat([0]), hi = Math.max.apply(null, all), lo = Math.min.apply(null, all), pad = (hi - lo) * .15 || 1; hi += pad; lo -= lo < 0 ? pad : 0;
    function X(i) { return P.length === 1 ? (W - R) / 2 : L + 14 + (W - L - R - 28) * i / (P.length - 1); } function Y(v) { return T + (H - T - B) * (hi - v) / (hi - lo); }
    var g = '', st = [1, 2, 5, 10, 20, 50].filter(function (q) { return (hi - lo) / q <= 6; })[0] || 100;
    for (var v = Math.ceil(lo / st) * st; v <= hi; v += st) g += '<line class="' + (v ? 'g' : 'z') + '" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v) + '" y2="' + Y(v) + '"/><text x="' + (W - R + 6) + '" y="' + (Y(v) + 4) + '">' + v + (pc ? '%' : '') + '</text>';
    var ev = Math.ceil(P.length / Math.max(2, Math.floor((W - R) / 80)));
    P.forEach(function (e, i) { if (i % ev === 0) g += '<text text-anchor="middle" x="' + X(i) + '" y="' + (H - 9) + '">' + dm(e.day) + '</text>'; });
    function draw(z, c, r) { var q = [], o = ''; z.forEach(function (v, i) { if (ok(v)) { q.push(X(i).toFixed(1) + ' ' + Y(v).toFixed(1)); if (P.length < 40) o += '<circle cx="' + X(i) + '" cy="' + Y(v) + '" r="' + r + '" fill="' + c + '" stroke="#0b0c0f" stroke-width="2"/>'; } }); return (q.length > 1 ? '<path d="M' + q.join('L') + '" fill="none" stroke="' + c + '" stroke-width="2"/>' : '') + o; }
    s.innerHTML = g + draw(f, '#e76624', 7) + draw(a, '#338ced', 4.5);
    s.onpointermove = s.onpointerdown = function (e) { var r = s.getBoundingClientRect(), x = (e.clientX - r.left) * W / r.width, i = P.length === 1 ? 0 : Math.max(0, Math.min(P.length - 1, Math.round((x - L - 14) / ((W - L - R - 28) / (P.length - 1))))); tip('<b>' + dm(P[i].day) + '</b><br>Today’s AI ' + a[i].toFixed(1) + (pc ? '%' : '') + '<br>First-day copy ' + (ok(f[i]) ? f[i].toFixed(1) + (pc ? '%' : '') : '–'), e); };
    s.onpointerleave = function () { tip(null); };
  }

  function models() {
    var e = newest(), V = (e && e.versions) || [], G = S.d.live || {}, ST = { firm: ['Proven edge', 'ok'], weak: ['Small edge', ''], none: ['No edge', 'no'] }, W = { new: 'replaced', first: 'first', kept: 'new one refused', closed: 'no new closes' };
    $('ap-m-sub').textContent = 'as of ' + (e ? dm(e.day) : '–');
    $('ap-models').innerHTML = '<table class="ap-tb"><thead><tr><th class="n">What it predicts</th><th>Record since 2011</th><th>Exam now</th><th>First-day copy</th><th>Usual odds</th><th>Last lesson</th><th>In use since</th><th>Live grades</th></tr></thead><tbody>' + V.map(function (v) {
      var st = ST[v.standing], g = G[v.id];
      return '<tr><td class="n">' + esc(v.name) + '</td><td>' + (st ? '<span class="ap-p ' + st[1] + '">' + st[0] + '</span>' : '<span class="ap-p">Order</span>') + '</td><td>' + ex(v, v.now) + '</td><td>' + ex(v, v.first) + '</td><td>' + (ok(v.usual) ? ex(v, v.usual) : '–') + '</td><td>' + (W[v.what] || '') + '</td><td>' + (v.since ? dm(v.since) : '–') + '</td><td>' + (g ? g.days : 0) + '</td></tr>';
    }).join('') + '</tbody></table>';
    $('ap-m-note').innerHTML = '<b>For odds, a lower exam number is better</b> (the size of its misses). <b>For the three orders, higher is better.</b> Where it has no edge since 2011, the AI page shows the usual odds and not its own.';
  }

  function ideas() {
    var R = []; S.d.days.forEach(function (e) { ((e.notes || {}).found || []).forEach(function (x) { R.push([e.day, x, 'New']); }); ((e.notes || {}).changed || []).forEach(function (x) { R.push([e.day, x, 'Changed']); }); }); R.reverse();
    $('ap-i-sub').textContent = R.length ? many(R.length, 'result') + ', newest first' : '';
    var H = S.held || [];
    $('ap-held').innerHTML = H.length ? '<h3>On trial now: ' + many(H.length, 'idea') + ' that passed the history test</h3><div class="ap-scroll"><table class="ap-tb"><thead><tr><th class="n">The idea, in our own words</th><th>Cases</th><th class="n">Since 1996</th></tr></thead><tbody>' + H.map(function (x) {
      return '<tr><td class="n">' + esc(x.words) + '</td><td>' + num(x.events) + '</td><td class="n">' + (SAID[x.verdict] || '') + '</td></tr>'; }).join('') + '</tbody></table></div><h3>What changed, day by day</h3>' : '';
    $('ap-ideas').innerHTML = R.length ? '<div class="ap-scroll"><table class="ap-tb"><thead><tr><th>Day</th><th class="n">The idea, in our own words</th><th>Cases</th><th class="n">Result</th></tr></thead><tbody>' + R.slice(0, 200).map(function (r) {
      return '<tr><td>' + dm(r[0]) + '</td><td class="n">' + esc(r[1].words) + '</td><td>' + num(r[1].events) + '</td><td class="n"><span class="ap-p ' + (PASS[r[1].now] ? 'ok' : 'no') + '">' + (PASS[r[1].now] ? 'On trial' : 'Out') + '</span> ' + (r[2] === 'Changed' ? 'now ' : '') + (SAID[r[1].now] || '') + '</td></tr>';
    }).join('') + '</tbody></table></div>' : '<p class="ap-note">No new ideas since the first reading. Add a note or a video to your brain, and what it tests from it shows here after that night’s lesson.</p>';
  }

  function how() {
    $('ap-how').innerHTML = ['<b>Every night, after the close:</b> it reads the new closes, your new notes and videos, and the web. It grades old predictions, teaches itself a new version and tests every idea.', '<b>Your brain, four times a day:</b> a free language model reads every new note for its meaning on GitHub’s own computers. It writes down only which thing moves which, and checks each idea against the note a second time.', '<b>The exam:</b> each new version predicts the latest year without having seen it. It replaces the one in use only if it does at least as well.', '<b>Ideas are guests:</b> an idea from your notes, a video or the web counts in a prediction only when it clearly helped in years it hadn’t seen and is ahead on 40 live graded days.',
      '<b>Your notes stay private.</b> This page shows only the rule it tests, in our own words.', '<b>One day rarely shows.</b> A day adds one more case to thousands, so most days change nothing, and that isn’t a fault.', '<b>It can’t</b> trade, start engines, spend money or change its own limits.'].map(function (x) { return '<li>' + x + '</li>'; }).join('');
  }

  function start() {
    fetch('/data/market-ai.json', { cache: 'no-cache' }).then(function (r) { return r.ok ? r.json() : {}; }).then(function (x) { S.held = (x.notes || {}).held; if (S.d) ideas(); }).catch(function () { /* the diary stands without it */ });
    fetch(DOC, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }).then(function (d) {
      S.d = d; var e = newest(), late = Math.floor((Date.now() - Date.parse(d.updated)) / 36e5);
      var q = /^#(20\d\d-\d\d-\d\d)$/.exec(location.hash || ''); S.day = q && by(q[1]) ? q[1] : d.days[d.days.length - 1].day;
      $('ap-status').textContent = (e ? 'Last lesson ' + clock(e.runs[e.runs.length - 1]) + ' Chicago time' : 'No lesson yet') + (late > 40 ? ' · that is ' + Math.floor(late / 24) + ' days ago, so a lesson is missing' : ' · next one tonight');
      strip(); day(); totals(); better(); models(); ideas(); how();
      var s = /^#(s-[a-z]+)$/.exec(location.hash || ''); if (s && $(s[1]) && $(s[1]).scrollIntoView) $(s[1]).scrollIntoView({ block: 'start' });
      document.documentElement.setAttribute('data-ap-ready', '1');
    }).catch(function (e) { $('ap-status').textContent = 'The diary could not be read (' + (e && e.message) + '). Reload in a minute.'; });
    var t; window.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.d) line(); }, 150); });
    window.addEventListener('hashchange', function () { var s = /^#(s-[a-z]+)$/.exec(location.hash || ''); if (s && $(s[1]) && $(s[1]).scrollIntoView) $(s[1]).scrollIntoView({ block: 'start' }); });
  }
  window.JHAiProgress = { state: function () { return S; }, open: function (k) { S.day = k; strip(); day(); }, headline: headline };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
