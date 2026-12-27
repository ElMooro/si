/* jh-ai-code.js 1.1.0 - the coding side of "My AI model" on ai-progress.html (Khalid, 2026-12-27 14:00 UTC: "My ai should also learn
   and practice how to code EVERYTHING"). Reads data/code-ai.json, which its nightly practice writes (scripts/code_ai/daily.py).
   jh-reskin-skip: the colours carry a meaning. */
(function () {
  'use strict';
  var DOC = '/data/code-ai.json', S = { d: null, day: null, k: 'all', g: 'language' };
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], WD = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
  function $(i) { return document.getElementById(i); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function num(v) { return typeof v === 'number' && isFinite(v) ? v.toLocaleString('en-US') : '–'; }
  function dm(d) { return MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)); }
  function many(n, w, ws) { return num(n) + ' ' + (n === 1 ? w : ws || w + 's'); }
  function pct(a, n) { return n ? Math.round(100 * a / n) : 0; }
  function clock(t) { return new Intl.DateTimeFormat('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }).format(new Date(t)); }
  function row(a, b, small) { return '<div class="ap-r"><span>' + a + (small ? '<small>' + small + '</small>' : '') + '</span>' + (b == null ? '' : '<b>' + b + '</b>') + '</div>'; }
  function tile(a, b, c) { return '<div class="ap-t"><span>' + a + '</span><b>' + b + '</b><small>' + c + '</small></div>'; }
  function by(k) { return S.d.days.filter(function (e) { return e.day === k; })[0]; }
  function kind(k) { return S.d.kinds.filter(function (x) { return x.id === k; })[0] || { name: k }; }
  function way(w) { return w.helper ? 'its helper' : w.examples && w.lessons ? 'its own solved examples and its rules' : w.examples ? 'its own solved examples' : 'its own rules'; }
  function state(e) { return e.missed ? 'missed' : (e.adopted || []).length ? 'learned' : (e.practice || {}).asked ? 'nothing' : 'looked'; }
  var KEY = [['learned', 'Something it learned proved useful'], ['nothing', 'Practiced, nothing new proved useful yet'], ['looked', 'Exam only'], ['missed', 'No practice']];

  function chips(id, list, cur, cb) {
    $(id).innerHTML = list.map(function (x) { return '<button type="button" class="ap-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    $(id).onclick = function (e) { var t = e.target.closest('[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }

  function strip() {
    $('cd-days').innerHTML = S.d.days.map(function (e) {
      return '<button type="button" class="ap-d' + (e.day === S.day ? ' on' : '') + '" data-day="' + e.day + '" aria-pressed="' + (e.day === S.day) + '">' + WD[new Date(e.day + 'T00:00:00Z').getUTCDay()] + '<b>' + dm(e.day) + '</b><i class="st-' + state(e) + '"></i></button>';
    }).join('');
    $('cd-days').onclick = function (e) { var t = e.target.closest('[data-day]'); if (t) { S.day = t.getAttribute('data-day'); strip(); day(); } };
    var on = $('cd-days').querySelector && $('cd-days').querySelector('.on'); if (on && on.offsetLeft) $('cd-days').scrollLeft = on.offsetLeft - 80;
    $('cd-key').innerHTML = KEY.map(function (k) { return '<span><i class="st-' + k[0] + '"></i>' + k[1] + '</span>'; }).join('');
  }

  function headline(e) {
    var p = e.practice || {}, A = e.adopted || [], left = (p.asked || 0) - (p.first || 0) - (p.fixed || 0);
    if (e.missed) return ['No practice on ' + dm(e.day) + '.', 'The nightly run didn’t happen or didn’t finish, so nothing changed.'];
    var did = p.asked ? 'It worked on ' + many(p.asked, 'problem') + ': ' + num(p.first) + ' right the first time, ' + num(p.fixed) + ' fixed after it read what went wrong, and ' + num(left) + ' not solved.' : '';
    if (A.length) return [(A.some(function (a) { return !a.way.helper; }) ? 'Something it learned proved useful on ' : 'Its helper took over some work on ') + dm(e.day) + '.', did + ' ' + A.map(function (a) { return 'In ' + esc(kind(a.kind).name) + ', ' + way(a.way) + ' solved ' + many(a.win, 'more problem') + ' and lost ' + num(a.loss) + ' in ' + many(a.asked, 'trial') + ', so that is how it works from now on.'; }).join(' ')];
    if (p.asked) return ['It practiced ' + many(p.asked, 'problem') + ' on ' + dm(e.day) + '.', did + (e.lessons.length ? ' It wrote down ' + many(e.lessons.length, 'new rule') + ' from its mistakes.' : ' No new rule came out of it.')];
    return ['It took its exam on ' + dm(e.day) + '.', e.exam ? num(e.exam.now) + ' of ' + num(e.exam.n) + ' right.' : 'No practice that day.'];
  }

  function day() {
    var e = by(S.day), h = headline(e), p = e.practice || {}, K = e.kinds || {}, o = [];
    $('cd-say').textContent = h[0]; $('cd-why').innerHTML = h[1];
    if (e.missed) { ['did', 'rules', 'use', 'exam'].forEach(function (k) { $('cd-d-' + k).innerHTML = row('Nothing that day.'); }); return; }
    o = S.d.kinds.filter(function (k) { return K[k.id]; }).map(function (k) { var x = K[k.id]; return row(esc(k.name), (x.first + x.fixed) + ' of ' + x.asked, x.fixed ? x.fixed + ' only after a repair' : ''); });
    if (e.taught) o.push(row('Problems it had given up on, shown to its helper', num(e.taught.ok) + ' of ' + num(e.taught.asked), 'the solved ones went into its library'));
    if (p.again) o.push(row('Problems it had failed before', num(p.again_ok) + ' of ' + num(p.again), 'solved this time'));
    $('cd-d-did').innerHTML = o.join('') || row('No practice, only the exam.');
    $('cd-d-rules').innerHTML = (e.lessons || []).map(function (x) { return row(esc(x.text), null, esc(kind(x.kind).name)); }).join('') || row('No new rule.');
    o = (e.adopted || []).map(function (a) { return row('<b>' + esc(kind(a.kind).name) + '</b>: ' + way(a.way), 'in use', a.win + ' more solved, ' + a.loss + ' lost in ' + many(a.asked, 'trial')); });
    (e.dropped || []).forEach(function (a) { o.push(row('<b>' + esc(kind(a.kind).name) + '</b>: ' + way(a.way), 'thrown out', a.win + ' more solved, ' + a.loss + ' lost in ' + many(a.asked, 'trial'))); });
    if (!o.length) o.push(row(e.trials ? 'Nothing decided. Its trials go on until one side is clearly ahead.' : 'No trials that day.', e.trials ? many(e.trials, 'trial') : null));
    $('cd-d-use').innerHTML = o.join('');
    $('cd-d-exam').innerHTML = e.exam ? row('Right today', num(e.exam.now) + ' of ' + num(e.exam.n)) + row('Its first-day copy', num(e.exam.first) + ' of ' + num(e.exam.n)) : row('No exam that day.', null, 'It sits the exam once a week.');
  }

  function score() {
    var x = S.d.exam, K = S.d.kinds.filter(function (k) { return k.group === S.g && k.exam; }).slice().sort(function (a, b) { return b.exam.now / b.exam.n - a.exam.now / a.exam.n || (a.name < b.name ? -1 : 1); });
    $('cd-s-say').textContent = x.n ? 'It gets ' + pct(x.now, x.n) + ' of 100 exam problems right on the first try.' : 'Its first exam is still to come.';
    $('cd-s-why').innerHTML = x.n ? num(x.now) + ' of ' + num(x.n) + ' problems it has never practiced on. Each answer is run, not read: it counts only when the program does what was asked.' : 'The score comes from running its answers.';
    chips('cd-s-c', [['language', 'Languages'], ['work', 'Kinds of work']], S.g, function (k) { S.g = k; score(); });
    var hp = K.some(function (k) { return k.helper != null; });
    $('cd-bars').innerHTML = K.map(function (k) {
      var e = k.exam, a = pct(e.now, e.n), f = pct(e.first, e.n);
      return '<div class="cd-b" role="img" aria-label="' + esc(k.name) + ': ' + e.now + ' of ' + e.n + ' right today, ' + e.first + ' on the first day"><span>' + esc(k.name) + '</span><div><i style="width:' + a + '%"></i><u style="left:' + f + '%"></u>' + (k.helper != null ? '<s style="left:' + pct(k.helper, e.n) + '%"></s>' : '') + '</div><b>' + e.now + ' of ' + e.n + '</b></div>';
    }).join('');
    $('cd-s-note').innerHTML = x.n ? 'The bar is today, the white line your September model on its first day' + (hp ? ', the green dot its helper alone' : '') + '. One kind has only ' + Math.min.apply(null, S.d.kinds.filter(function (k) { return k.exam; }).map(function (k) { return k.exam.n; })) + ' to 28 problems, so a few points either way can be luck.' : '';
  }

  function better() {
    var x = S.d.exam, v = S.d.verdict, t = S.d.totals, hw = S.d.kinds.reduce(function (n, k) { return n + (k.way && k.way.helper && k.exam ? k.exam.win : 0); }, 0);
    $('cd-b-say').textContent = { better: 'Yes, by more than luck.', worse: 'No, it does worse than on its first day.', same: 'Not measurably, so far.', none: 'Nothing to compare yet.' }[v] || '';
    $('cd-b-why').innerHTML = !x.n ? '' : (x.win + x.loss ? 'Next to the copy from its first day, it now solves ' + many(x.win, 'exam problem') + ' that copy got wrong, and fails ' + num(x.loss) + ' that copy got right.' : 'It still answers every exam problem as it did on its first day.') + (t.adopted ? ' What it learned is in use in ' + num(t.adopted) + ' of ' + S.d.kinds.length + ' kinds of coding.' : ' Nothing it learned has earned its place yet.') + (t.helped ? ' In ' + many(t.helped, 'kind') + ' its helper answers, because it clearly won the trials there' + (hw ? '; ' + num(hw) + ' of the problems gained are the helper’s' : '') + '.' : '') + (S.d.helper_exam ? ' The helper alone gets ' + num(S.d.helper_exam.now) + ' of ' + num(S.d.helper_exam.n) + ' on the same exam.' : '');
    line();
    $('cd-b-note').innerHTML = 'It counts as better only when luck would give such a result less than once in 100 times.';
  }
  function line() {
    var s = $('cd-line'), P = S.d.sittings, W = Math.max(290, s.clientWidth || 900), H = s.clientHeight || 220, L = 14, R = 46, T = 14, B = 28, g = '';
    s.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
    $('cd-b-key').innerHTML = '<span><i style="background:#338ced"></i>Right today, of 100</span><span><i style="background:#e76624"></i>Copy from its first day</span>';
    if (!P.length) { s.innerHTML = '<text x="14" y="30">The first point comes with its first exam.</text>'; return; }
    var a = P.map(function (p) { return 100 * p.now / p.n; }), f = P.map(function (p) { return 100 * p.first / p.n; }), all = a.concat(f), lo = Math.max(0, Math.floor((Math.min.apply(null, all) - 6) / 10) * 10), hi = Math.min(100, Math.ceil((Math.max.apply(null, all) + 6) / 10) * 10);
    function X(i) { return P.length === 1 ? (W - R) / 2 : L + 14 + (W - L - R - 28) * i / (P.length - 1); } function Y(v) { return T + (H - T - B) * (hi - v) / (hi - lo); }
    for (var v = lo; v <= hi; v += 10) g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v) + '" y2="' + Y(v) + '"/><text x="' + (W - R + 6) + '" y="' + (Y(v) + 4) + '">' + v + '</text>';
    var ev = Math.ceil(P.length / Math.max(2, Math.floor((W - R) / 80)));
    P.forEach(function (p, i) { if (i % ev === 0) g += '<text text-anchor="middle" x="' + X(i) + '" y="' + (H - 9) + '">' + dm(p.day) + '</text>'; });
    function draw(z, c, r) { var q = z.map(function (v, i) { return X(i).toFixed(1) + ' ' + Y(v).toFixed(1); }); return (q.length > 1 ? '<path d="M' + q.join('L') + '" fill="none" stroke="' + c + '" stroke-width="2"/>' : '') + z.map(function (v, i) { return '<circle cx="' + X(i) + '" cy="' + Y(v) + '" r="' + r + '" fill="' + c + '" stroke="#0b0c0f" stroke-width="2"><title>' + dm(P[i].day) + ': ' + Math.round(v) + ' of 100</title></circle>'; }).join(''); }
    s.innerHTML = g + draw(f, '#e76624', 7) + draw(a, '#338ced', 4.5);
  }

  function totals() {
    var t = S.d.totals;
    $('cd-t-sub').textContent = 'since ' + dm(S.d.start) + ', ' + many(t.days, 'day');
    $('cd-tiles').innerHTML = tile('Problems practiced', num(t.asked), num(t.first) + ' right the first time, ' + num(t.fixed) + ' after a repair') + tile('Solutions it keeps', num(t.solved), (t.september ? 'and ' + num(t.september) + ' from September' : 'its own answers that ran correctly') + (t.taught ? ', ' + num(t.taught) + ' from its helper' : '')) + tile('Rules from its mistakes', num(t.lessons), 'in its own words') + tile('Days it practiced', t.studied + ' of ' + t.days, num(t.machine_hours) + ' machine hours in all, free');
  }

  function rules() {
    var L = S.d.lessons, have = {}, out; L.forEach(function (x) { have[x.kind] = (have[x.kind] || 0) + 1; });
    chips('cd-r-c', [['all', 'All']].concat(S.d.kinds.filter(function (k) { return have[k.id]; }).map(function (k) { return [k.id, k.name]; })), S.k, function (k) { S.k = k; rules(); });
    out = L.filter(function (x) { return S.k === 'all' || x.kind === S.k; });
    $('cd-r-sub').textContent = L.length ? many(L.length, 'rule') + ', newest first' : '';
    $('cd-rules').innerHTML = out.length ? '<div class="ap-scroll"><table class="ap-tb"><thead><tr><th>Day</th><th class="n">For</th><th class="n">The rule, in its own words</th><th>In use</th></tr></thead><tbody>' + out.slice(0, 200).map(function (x) { return '<tr><td>' + dm(x.day) + '</td><td class="n cd-n">' + esc(kind(x.kind).name) + '</td><td class="n cd-w">' + esc(x.text) + '</td><td><span class="ap-p' + (x.used ? ' ok">yes' : '">on trial') + '</span></td></tr>'; }).join('') + '</tbody></table></div>' : '<p class="ap-note">The first rules come with the first mistakes it repairs.</p>';
  }

  function samples() {
    $('cd-w').innerHTML = S.d.samples.length ? S.d.samples.map(function (x) {
      return '<details class="ap-card cd-x"><summary><b>' + esc(kind(x.kind).name) + '</b> <span class="mut">' + dm(x.day) + ', right on try ' + x.tries + '</span><br>' + esc(x.ask) + '</summary><pre>' + esc(x.answer.replace(/^```\w*\n|```\s*$/g, '')) + '</pre></details>';
    }).join('') : '<p class="ap-note">The first ones come with its first practice.</p>';
  }

  function how() {
    var m = S.d.models || {}, own = (m.own || {}).label, help = (m.helper || {}).label;
    $('cd-how').innerHTML = ['<b>Every night</b> it gets new problems in ' + S.d.kinds.filter(function (k) { return k.group === 'language'; }).length + ' programming languages and ' + S.d.kinds.filter(function (k) { return k.group === 'work'; }).length + ' kinds of work, more of what it fails most.', '<b>Each answer is run.</b> When it fails, it reads the error and tries again, up to three times. A mistake it repairs becomes a rule.',
      '<b>What it learned has to earn its place.</b> Its solved examples and rules are used in a kind of coding only after they solved more problems in trials.', '<b>The exam never changes</b> and it never practices on it. A copy from its first day stays as it was, for comparison.',
      '<b>It starts from ' + esc(own || 'your September model') + '.</b> That model stays as it is; what it learns is kept beside it, with the problems it solved in September.', '<b>It has a helper' + (help ? ', ' + esc(help) : '') + '.</b> The helper solves what the first one gives up on, and answers itself only in kinds where it clearly wins the trials.', '<b>It can’t</b> match the big paid coding models, and it does best on small, clear jobs. It never sees your keys or notes, its code runs without internet, and nothing it writes goes into JustHodl.'].map(function (x) { return '<li>' + x + '</li>'; }).join('');
  }

  function show(code) {
    $('ap-mk').hidden = code; $('ap-cd').hidden = !code;
    [['tab-mk', !code], ['tab-cd', code]].forEach(function (x) { var t = $(x[0]); t.setAttribute('aria-selected', String(x[1])); t.className = 'ap-tab' + (x[1] ? ' on' : ''); });
    if (code && S.d) line(); if (!code) window.dispatchEvent && typeof Event === 'function' && window.dispatchEvent(new Event('resize'));
  }
  function goto_() {
    var h = location.hash || ''; if (/^#(code|c-[a-z]+)$/.test(h)) { show(true); var s = $(h.slice(1)); if (s && s.scrollIntoView) s.scrollIntoView({ block: 'start' }); } else if (/^#(s-|20)/.test(h)) show(false);
  }
  function start() {
    $('tab-mk').onclick = function () { show(false); if (window.history) history.replaceState(null, '', '#s-day'); };
    $('tab-cd').onclick = function () { show(true); if (window.history) history.replaceState(null, '', '#code'); };
    goto_(); window.addEventListener('hashchange', goto_);
    fetch(DOC, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error(String(r.status === 403 ? 404 : r.status)); return r.json(); }).then(function (d) {
      S.d = d; S.day = d.days[d.days.length - 1].day;
      var L = d.days.filter(function (e) { return e.runs; }), last = L[L.length - 1], late = Math.floor((Date.now() - Date.parse(d.updated)) / 36e5);
      $('cd-status').textContent = 'Last practice ' + clock(last.runs[last.runs.length - 1]) + ' Chicago time' + (late > 40 ? ' · that is ' + Math.floor(late / 24) + ' days ago, so a night is missing' : ' · next one tonight');
      $('tab-cd-sub').textContent = d.exam.n ? pct(d.exam.now, d.exam.n) + ' of 100 right on its exam' : 'practicing';
      strip(); day(); score(); better(); totals(); rules(); samples(); how();
      document.documentElement.setAttribute('data-cd-ready', '1');
    }).catch(function (e) { $('cd-status').textContent = e && e.message === '404' ? 'It is taking its first exam. Its score and its first practice show here once that is done.' : 'Its practice record could not be read (' + (e && e.message) + '). Reload in a minute.'; });
    var t; window.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.d && !$('ap-cd').hidden) line(); }, 150); });
  }
  window.JHAiCode = { state: function () { return S; }, open: function (k) { S.day = k; strip(); day(); }, show: show };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
