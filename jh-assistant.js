/* jh-assistant.js 1.0.0 - the page of Khalid's own assistant (assistant.html). His words, 2026-12-27: "learn how to be my personal
   assistant sitting in justhodl app so i can ask it questions or ask it to go research something for me or do projects for me";
   "It shouldnt trade or spend money"; "the key is to test against justhodl charts". The assistant itself runs in the Windows app on his
   computer (desktop/src/main/assistant/); this page only shows it, through window.jhDesktop.assistant. Nothing typed here goes anywhere else.
   jh-reskin-skip: the colours carry a meaning. */
(function () {
  'use strict';
  var A = window.jhDesktop && window.jhDesktop.assistant, S = { st: null, tab: 'chats', chat: null, project: null, view: 'new', mode: '', busy: null, step: null, text: '', note: null };
  var EX = [['How things stand', 'What do the final decisions say to hold and avoid right now?'], ['A price’s past', 'How did gold do in 2008 and in 2022?'], ['One stock', 'Is Nvidia cheap or expensive next to its industry?'], ['Plumbing', 'Is anything stressed in the financial plumbing?'], ['Research, tested on your charts', 'Research why the dollar is rising this month'], ['A project', 'Write me a report on gold: where it stands, what drives it, what my notes say']];
  // a sentence that repeats the web keeps the web's standing, in a project's summary too
  function webState(p, S) { var W = (p.f || []).map(function (i) { return (S || [])[i - 1]; }).filter(function (x) { return x && x.web; }); return !W.length ? '' : W.some(function (x) { return x.v === 'contradicted'; }) ? 'contradicted' : W.some(function (x) { return x.v !== 'confirmed'; }) ? 'unchecked' : ''; }
  var KIND = { confirmed: 'confirmed', contradicted: 'contradicted', unchecked: 'couldn’t be checked' };
  function $(i) { return document.getElementById(i); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function when(t) { return new Intl.DateTimeFormat('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }).format(new Date(t)); }
  function day(d) { var m = /^(\d{4})-(\d\d)(?:-(\d\d))?/.exec(d || ''); return m ? new Intl.DateTimeFormat('en-US', { timeZone: 'UTC', month: 'short', year: 'numeric', day: m[3] ? 'numeric' : undefined }).format(new Date(Date.UTC(+m[1], +m[2] - 1, +(m[3] || 1)))) : ''; }
  function many(n, w) { return n.toLocaleString('en-US') + ' ' + w + (n === 1 ? '' : 's'); }
  function secs(ms) { return ms < 60000 ? Math.max(1, Math.round(ms / 1000)) + ' s' : Math.floor(ms / 60000) + ' min ' + Math.round(ms % 60000 / 1000) + ' s'; }
  function web(u) { return /^https:\/\/[^\s"'<>]+$/.test(u || ''); }

  // ---- one answer
  function cites(f, n) { return (f || []).map(function (k) { return '<sup><button type="button" class="as-c" data-src="' + n + '-' + k + '" title="Where this comes from">' + k + '</button></sup>'; }).join(''); }
  function where(s) {
    if (s.web) return web(s.p) ? '<a href="' + esc(s.p) + '" target="_blank" rel="noopener noreferrer">' + esc(s.n) + '</a>' : esc(s.n);
    return /^\//.test(s.p || '') ? '<button type="button" data-open="' + esc(s.p) + '">' + esc(s.n) + '</button>' : esc(s.n);
  }
  function answer(a, n, t) {
    var o = '<div class="as-a">';
    (a.parts || []).forEach(function (p, i) { var pv = p.v || webState(p, a.sources); o += '<p' + (i ? '' : ' class="first"') + '>' + esc(p.t) + cites(p.f, n) + (pv === 'confirmed' ? ' <span class="as-tag confirmed">confirmed by JustHodl</span>' : pv === 'figure' ? ' <span class="as-tag confirmed">figure confirmed</span> <span class="as-tag">reason not checked</span>' : pv === 'unchecked' ? ' <span class="as-tag">not checked</span>' : pv === 'contradicted' ? ' <span class="as-tag contradicted">contradicted by JustHodl</span>' : '') + '</p>'; });
    if (a.plain && !a.empty) o += '<p class="as-warn">These are the readings themselves. The sentences I wrote about them had figures I couldn’t back up, so I left them out.</p>';
    else if (a.dropped) o += '<p class="as-warn">I left out ' + many(a.dropped, 'sentence') + ' because a figure in it wasn’t in the data.</p>';
    if ((a.missing || []).length) o += '<p class="as-warn">I couldn’t read ' + esc(a.missing.join(', ')) + ' just now.</p>';
    (a.old || []).forEach(function (x) { o += '<p class="as-warn">' + esc(x.n) + ' was last updated on ' + day(x.d) + ', so its figures may be out of date.</p>'; });
    (a.pages || []).forEach(function (p) { o += '<div class="as-act"><button type="button" class="as-b" data-open="' + esc(p.p) + '">Open ' + esc(p.n) + '</button></div>'; });
    if (a.tally && (a.claims || []).length) {
      o += '<details class="as-d"' + (a.tally.contradicted ? ' open' : '') + '><summary><b>What the web says, tested on your charts</b><span class="as-tag confirmed">' + a.tally.confirmed + ' confirmed</span><span class="as-tag contradicted">' + a.tally.contradicted + ' contradicted</span><span class="as-tag">' + a.tally.unchecked + ' couldn’t be checked</span></summary>';
      a.claims.forEach(function (c) { o += '<div class="as-k"><span class="as-tag ' + c.v + '">' + KIND[c.v] + '</span> ' + esc(c.t) + '<small>' + (web(c.url) ? '<a href="' + esc(c.url) + '" target="_blank" rel="noopener noreferrer">' + esc(c.by) + '</a>' : esc(c.by)) + (c.d ? ', ' + day(c.d) : '') + (c.own ? '. JustHodl: <b>' + esc(c.own) + '</b>' : '. ' + esc(c.why.charAt(0).toUpperCase() + c.why.slice(1)) + '.') + (c.chart && c.v !== 'unchecked' ? ' <button type="button" class="as-c" data-open="/chart.html?s=' + encodeURIComponent(c.chart) + '">chart</button>' : '') + '</small></div>'; });
      o += '</details>';
    }
    if ((a.sources || []).length) {
      o += '<details class="as-d" id="src-' + n + '"><summary><b>Where this comes from</b> ' + many(a.sources.length, 'source') + '</summary>';
      a.sources.forEach(function (s, i) { o += '<div class="as-s" id="s-' + n + '-' + (i + 1) + '"><b>' + (i + 1) + '</b><div>' + esc(s.t) + '<small>' + where(s) + (s.d ? ', ' + day(s.d) : '') + (s.v ? ', ' + KIND[s.v] : '') + '</small></div></div>'; });
      o += '</details>';
    }
    if (t && !a.sum) {
      o += '<div class="as-act">';
      if (a.offer) o += '<button type="button" class="as-b main" data-offer="' + n + '">' + esc(a.offer.label) + '</button>';
      if (a.project) o += '<button type="button" class="as-b main" data-project="' + esc(a.project) + '">Open the project</button>';
      if ((a.sources || []).length) o += '<button type="button" class="as-b' + (t.thumb === 1 ? ' on' : '') + '" data-thumb="1" data-n="' + n + '" aria-pressed="' + (t.thumb === 1) + '">Good answer</button><button type="button" class="as-b' + (t.thumb === -1 ? ' off' : '') + '" data-thumb="0" data-n="' + n + '" aria-pressed="' + (t.thumb === -1) + '">Something’s off</button><button type="button" class="as-b" data-copy="' + n + '">Copy</button>';
      if (a.ms > 900) o += '<span>' + secs(a.ms) + '</span>'; o += '</div>';
      if (S.note === n) o += '<form class="as-note" data-note="' + n + '"><input maxlength="500" placeholder="What was wrong? It remembers this next time." aria-label="What was wrong"><button class="as-b main">Save</button></form>';
      else if (t.note) o += '<p class="as-warn">You told it: ' + esc(t.note) + '</p>';
    }
    return o + '</div>';
  }
  function stepWords(x) {
    var w = (x.what || []).map(esc).join(', ');
    return { looking: 'Finding the right tools', reading: 'Reading ' + (w || 'the data'), searching: 'Searching the web for ' + w, web: 'Looking it up on ' + w, checking: 'Testing ' + w + ' sentences from the web against your charts', writing: 'Writing the answer' }[x.step] || 'Working';
  }

  // ---- the middle
  function setup() {
    var m = S.st.model, no = m.cannot;
    if (m.stage === 'fetching' || m.stage === 'checking') { var p = m.size ? Math.round(100 * m.got / m.size) : 0; return '<div class="as-card"><h2>' + (m.stage === 'checking' ? 'Checking the file' : 'Downloading its brain: ' + (m.got / 1e9).toFixed(1) + ' of ' + (m.size / 1e9).toFixed(1) + ' GB') + '</h2><div class="as-bar"><i style="width:' + p + '%"></i></div><p>You can keep working. If the app closes, it goes on from here next time you press Download.</p><button type="button" class="as-b" data-do="stopbring">Pause</button></div>'; }
    if (no) return '<div class="as-card"><h2>This computer can’t run the assistant</h2><p>' + (no.why === 'memory' ? 'It has ' + no.have + ' GB of memory and the assistant needs ' + no.need + ' GB.' : 'It has ' + no.have + ' GB free on its disk and the assistant needs ' + no.need + ' GB for a moment.') + '</p></div>';
    return '<div class="as-card"><h2>One download before the first question</h2><p>The assistant runs on this computer, so it costs nothing and what you ask stays here. It needs one file of ' + m.gb + ' GB, ' + esc(m.name) + ', fetched once.</p>' + (m.stage === 'fault' ? '<p class="as-warn">The last try didn’t finish. Press it again and it goes on from where it stopped.</p>' : '') + '<button type="button" class="as-b main" data-do="bring">Download ' + m.gb + ' GB</button></div>';
  }
  function fresh() {
    var low = S.st.model.low; return (S.st.model.here ? '' : setup()) + (low && !S.st.model.cannot ? '<p class="as-warn">This computer has ' + low + ' GB of memory free just now and the assistant works with about ' + S.st.model.gb + '. It still answers, but it can start slowly. Closing programs you don’t need helps.</p>' : '') + '<div class="as-hi">What do you want to know?</div><p class="as-hi2">It answers from JustHodl’s live data and shows where each figure comes from. What it finds on the web is tested against your charts first. It can’t trade, spend money or send anything.</p><div class="as-ex">' + EX.map(function (x, i) { return '<button type="button" data-ex="' + i + '"><small>' + x[0] + '</small>' + esc(x[1]) + '</button>'; }).join('') + '</div>';
  }
  function talk() {
    var o = S.st.model.here ? '' : setup(), T = S.chat ? S.chat.turns : [];
    T.forEach(function (t, n) { o += '<div class="as-q">' + esc(t.q) + '</div>' + answer(t.a, n, t); });
    if (S.busy) o += '<div class="as-q">' + esc(S.busy.q) + '</div><div id="as-live">' + live() + '</div>'; else if (S.err) o += '<p class="as-warn">' + esc(S.err) + '</p>';
    return o;
  }
  function live() { return '<div class="as-step"><i></i>' + (S.step ? stepWords(S.step) : S.st.model.stage === 'starting' ? 'Waking up, the first question takes a little longer' : 'Starting') + '</div>' + (S.text ? '<div class="as-a as-soft"><p>' + esc(S.text) + '</p><p class="as-hi2">Not checked yet</p></div>' : ''); }
  var PS = { waiting: 'waiting its turn', working: 'working', done: 'finished', stopped: 'stopped', stuck: 'stuck' };
  function project() {
    var p = S.project; if (!p) return '<p class="as-hi2">That project is gone.</p>'; var n = p.steps.filter(function (s) { return s.a; }).length, o = '<div class="as-card"><h2>' + esc(p.title) + '</h2><p>You asked: ' + esc(p.goal) + '</p>' + (p.state === 'done' ? '' : '<div class="as-bar"><i style="width:' + Math.round(100 * n / Math.max(1, p.steps.length + 1)) + '%"></i></div><p>' + PS[p.state].charAt(0).toUpperCase() + PS[p.state].slice(1) + (p.now ? ': ' + esc(p.now) : '') + (p.why ? ': ' + esc(p.why) : '') + '</p>');
    o += '<div class="as-act">' + (p.state === 'working' || p.state === 'waiting' ? '<button type="button" class="as-b" data-do="pstop">Stop</button>' : p.state !== 'done' ? '<button type="button" class="as-b main" data-do="pgo">Go on</button>' : '<button type="button" class="as-b" data-do="psave">Save as a file</button><button type="button" class="as-b" data-do="pcopy">Copy</button>') + '</div></div>';
    if (p.sum) o += '<h3>In short</h3>' + answer(Object.assign({ sum: 1 }, p.sum), 'sum');
    if (p.tally && p.tally.confirmed + p.tally.contradicted + p.tally.unchecked) o += '<p><span class="as-tag confirmed">' + p.tally.confirmed + ' confirmed</span> <span class="as-tag contradicted">' + p.tally.contradicted + ' contradicted</span> <span class="as-tag">' + p.tally.unchecked + ' couldn’t be checked</span></p>';
    p.steps.forEach(function (s, i) { o += '<h3>' + (i + 1) + '. ' + esc(s.q) + '</h3>' + (s.a ? answer(Object.assign({ sum: 1 }, s.a), 'p' + i) : '<p class="as-hi2">' + (p.now === s.q ? 'Working on it' : 'Not started yet') + (s.web ? ', on the web' : '') + '</p>'); });
    return o;
  }
  function learned() {
    var s = S.st, T = s.test, D = s.days || {}, K = Object.keys(D).sort(), sum = function (k) { return K.reduce(function (a, d) { return a + (D[d][k] || 0); }, 0); }, o = '<div class="as-hi" style="margin-top:0">What it learned</div><p class="as-hi2">It practices once a day when this computer has been left alone for a while and is plugged in, and takes the same fixed test every week. It never practices on the test’s questions.</p>';
    o += '<div class="as-tiles"><div class="as-t"><span>Its test today</span><b>' + (T ? T.last.ok + ' of ' + T.last.of : 'not yet') + '</b><small>' + (T ? when(T.last.at) : 'first one comes when it has time') + '</small></div><div class="as-t"><span>On its first day</span><b>' + (T ? T.first.ok + ' of ' + T.first.of : 'not yet') + '</b><small>the same questions</small></div><div class="as-t"><span>Web figures tested</span><b>' + sum('webChecked').toLocaleString('en-US') + '</b><small>against your charts, last 30 days</small></div><div class="as-t"><span>Your corrections</span><b>' + s.fixes + '</b><small>kept and used on questions like them</small></div></div>';
    if (T) { var N = { tools: 'What your tools say', prices: 'Prices and their history', stocks: 'Single stocks', fresh: 'Harder questions', limits: 'Saying no, or “I don’t know”', claims: 'Telling true web figures from false ones' }; o += '<h3>The last test</h3>' + Object.keys(T.last.by).map(function (k) { return '<div class="as-li"><span>' + (N[k] || k) + '</span><b>' + T.last.by[k][0] + ' of ' + T.last.by[k][1] + '</b></div>'; }).join('') + ((T.last.miss || []).length ? '<details class="as-d"><summary>What it got wrong</summary>' + T.last.miss.map(function (m) { return '<div class="as-k">' + esc(m.q) + '<small>' + esc(m.why) + '</small></div>'; }).join('') + '</details>' : ''); }
    o += '<div class="as-act"><button type="button" class="as-b" data-do="test"' + (s.model.here && !s.learning ? '' : ' disabled') + '>' + (s.learning ? (s.learning.what === 'exam' ? 'Taking its test, ' + s.learning.i + ' of ' + s.learning.of : 'Practicing') : 'Take the test now') + '</button><button type="button" class="as-b' + (s.practice ? ' on' : '') + '" data-do="practice" aria-pressed="' + s.practice + '">Daily practice ' + (s.practice ? 'on' : 'off') + '</button></div>';
    if (s.wishes.length) o += '<h3>How you want it</h3>' + s.wishes.map(function (w) { return '<div class="as-li"><span>' + esc(w) + '</span><button type="button" class="as-x" data-unwish="' + esc(w) + '" aria-label="Forget this">Forget</button></div>'; }).join('');
    if (s.outlets.length) o += '<h3>Which sources got their figures right</h3>' + s.outlets.slice(0, 14).map(function (x) { return '<div class="as-li"><span>' + esc(x.n) + '</span><b>' + x.ok + ' right, ' + x.no + ' wrong</b></div>'; }).join('');
    return o + '<h3>Its diary</h3>' + (s.lessons.length ? s.lessons.map(function (l) { return '<div class="as-li"><span>' + esc(l.t) + '</span><time>' + when(l.at) + '</time></div>'; }).join('') : '<p class="as-hi2">Nothing yet.</p>');
  }

  // ---- drawing
  function side() {
    var L = $('as-list'), s = S.st; [].forEach.call(document.querySelectorAll('.as-tabs button'), function (b) { var on = b.getAttribute('data-t') === S.tab; b.classList.toggle('on', on); b.setAttribute('aria-selected', on); });
    if (S.tab === 'chats') L.innerHTML = s.chats.map(function (c) { return '<div class="as-it' + (S.view === 'chat' && S.chat && S.chat.id === c.id ? ' on' : '') + '"><button type="button" data-chat="' + esc(c.id) + '">' + esc(c.title) + '<small>' + when(c.at) + '</small></button><button type="button" class="as-x" data-drop="' + esc(c.id) + '" aria-label="Delete this conversation">×</button></div>'; }).join('') || '<p class="as-none">Your questions will stand here. They stay on this computer.</p>';
    else if (S.tab === 'projects') L.innerHTML = s.projects.map(function (p) { return '<div class="as-it' + (S.view === 'project' && S.project && S.project.id === p.id ? ' on' : '') + '"><button type="button" data-project="' + esc(p.id) + '">' + esc(p.title) + '<small>' + PS[p.state] + (p.state === 'working' && p.of ? ', step ' + Math.min(p.step + 1, p.of) + ' of ' + p.of : '') + '</small></button><button type="button" class="as-x" data-pdrop="' + esc(p.id) + '" aria-label="Delete this project">×</button></div>'; }).join('') || '<p class="as-none">Pick Project below, say what you want worked out, and the report lands here.</p>';
    else L.innerHTML = '<p class="as-none">Its test, its diary and your corrections are on the right.</p>';
  }
  function top_() {
    var m = S.st.model, w = m.stage === 'fetching' ? 'Downloading' : m.stage === 'starting' ? 'Waking up' : !m.here ? 'Not set up yet' : S.st.busy ? 'Answering' : S.st.projects.some(function (p) { return p.state === 'working'; }) ? 'Working on a project' : S.st.learning ? 'Practicing' : 'Ready, on this computer';
    $('as-status').textContent = w; $('as-dot').className = !m.here ? '' : S.st.busy || S.st.learning || m.stage === 'starting' ? 'mid' : 'on';
    $('as-title').textContent = S.view === 'project' && S.project ? S.project.title : S.tab === 'learned' && S.view === 'learned' ? 'What it learned' : S.chat && S.view === 'chat' ? S.chat.title : S.busy ? S.busy.q : 'New question';
    $('as-go').textContent = S.busy ? 'Stop' : S.mode === 'project' ? 'Start' : S.mode === 'research' ? 'Research' : 'Ask'; $('as-go').disabled = !S.busy && !$('as-text').value.trim();
    [].forEach.call(document.querySelectorAll('#as-modes button'), function (b) { var on = b.getAttribute('data-m') === S.mode; b.classList.toggle('on', on); b.setAttribute('aria-pressed', on); });
  }
  function draw(end) {
    if (!S.st) return; side(); top_(); var F = $('as-flow'), low = F.scrollHeight - F.scrollTop - F.clientHeight < 90, open = [].map.call(document.querySelectorAll('#as-col details[open][id]'), function (d) { return d.id; }), typed = document.querySelector('.as-note input'), val = typed && typed.value;
    $('as-col').innerHTML = S.view === 'project' ? project() : S.view === 'learned' ? learned() : S.view === 'chat' || S.busy ? talk() : fresh();
    open.forEach(function (i) { var d = $(i); if (d) d.open = true; }); if (val) { var i = document.querySelector('.as-note input'); if (i) i.value = val; } if (end || low && S.view === 'chat') F.scrollTop = F.scrollHeight;
  }
  function openIt(p) { var m = /^\/chart\.html\?s=(.+)$/.exec(p); if (m) window.jhDesktop.openChart(decodeURIComponent(m[1])); else window.jhDesktop.openPage(p, true); }

  // ---- doing
  function ask(q, mode) {
    q = (q || '').trim(); if (!q || S.busy) return; if (!S.st.model.here) { S.view = 'new'; draw(); $('as-flow').scrollTop = 0; return; }
    if (S.view !== 'chat') S.chat = null; S.view = 'chat'; S.tab = 'chats'; S.busy = { q: q }; S.step = null; S.text = ''; S.err = ''; S.note = null; $('as-text').value = ''; size(); draw(true);
    A.ask({ q: q, mode: mode === undefined ? S.mode : mode, chat: S.chat ? S.chat.id : '' }).then(function (r) {
      S.busy = null; S.step = null; S.text = ''; if (!r || r.error) { S.err = !r || r.error === 'fault' ? 'That one went wrong on my side. Ask it again; the model has been restarted.' : r.error === 'stopped' ? 'Stopped.' : r.error === 'model' ? 'It needs its download first.' : ''; if (r && r.error === 'stopped') { $('as-text').value = q; } draw(true); return; }
      if (S.mode === 'project') S.mode = ''; return A.chat(r.chat).then(function (c) { S.chat = c; draw(true); });
    });
  }
  function text(p) { var o = [p.title, '', 'You asked: ' + p.goal, '']; function put(a) { (a.parts || []).forEach(function (x) { o.push(x.t + (x.f.length ? ' [' + x.f.join(', ') + ']' : '')); }); (a.sources || []).forEach(function (s, i) { o.push('   [' + (i + 1) + '] ' + s.n + (s.d ? ', ' + s.d : '') + (s.web && web(s.p) ? ', ' + s.p : '') + (s.v ? ' (' + KIND[s.v] + ')' : '')); }); o.push(''); } if (p.sum) { o.push('IN SHORT'); put(p.sum); } p.steps.forEach(function (s, i) { o.push((i + 1) + '. ' + s.q); if (s.a) put(s.a); }); return o.join('\r\n'); }
  function copy(t, b) { navigator.clipboard.writeText(t).then(function () { b.textContent = 'Copied'; setTimeout(function () { b.textContent = 'Copy'; }, 1500); }, function () { b.textContent = 'Couldn’t copy'; }); }
  function showProject(i) { A.project(i).then(function (p) { S.project = p; S.view = 'project'; S.tab = 'projects'; draw(); $('as-flow').scrollTop = 0; }); }
  function size() { var t = $('as-text'); t.style.height = 'auto'; t.style.height = Math.min(180, t.scrollHeight) + 'px'; }
  function click(e) {
    var b = e.target.closest('button'); if (!b) return; var g = function (k) { return b.getAttribute('data-' + k); }, d;
    if (b.id === 'as-new') { S.view = 'new'; S.chat = null; S.tab = 'chats'; S.err = ''; draw(); $('as-text').focus(); }
    else if (g('t')) { S.tab = g('t'); if (S.tab === 'learned') S.view = 'learned'; else if (S.view === 'learned') S.view = S.chat ? 'chat' : 'new'; draw(); }
    else if (g('m') !== null) { S.mode = g('m'); top_(); $('as-text').focus(); }
    else if (g('ex') !== null) { d = +g('ex'); ask(EX[d][1], d === 4 ? 'research' : d === 5 ? 'project' : ''); }
    else if (g('chat')) A.chat(g('chat')).then(function (c) { S.chat = c; S.view = 'chat'; S.err = ''; S.note = null; draw(); $('as-flow').scrollTop = $('as-flow').scrollHeight; });
    else if (g('drop')) { d = g('drop'); A.drop(d); if (S.chat && S.chat.id === d) { S.chat = null; S.view = 'new'; } }
    else if (g('project')) showProject(g('project'));
    else if (g('pdrop')) { d = g('pdrop'); A.projectDo(d, 'drop'); if (S.project && S.project.id === d) { S.project = null; S.view = 'new'; } }
    else if (g('open')) openIt(g('open'));
    else if (g('src')) { d = g('src').split('-'); var box = $('src-' + d[0]), row = $('s-' + g('src')); if (box) box.open = true; if (row) { [].forEach.call(document.querySelectorAll('.as-s.hit'), function (x) { x.classList.remove('hit'); }); row.classList.add('hit'); row.scrollIntoView({ block: 'nearest', behavior: 'smooth' }); } }
    else if (g('thumb') !== null) { var n = +g('n'), t = S.chat.turns[n]; if (g('thumb') === '1') { t.thumb = 1; S.note = null; A.thumb({ chat: S.chat.id, n: n, good: true }); } else { t.thumb = -1; S.note = n; A.thumb({ chat: S.chat.id, n: n, good: false }); } draw(); var i = document.querySelector('.as-note input'); if (i) i.focus(); }
    else if (g('copy') !== null) copy(S.chat.turns[+g('copy')].a.parts.map(function (p) { return p.t; }).join('\n'), b);
    else if (g('offer') !== null) { d = S.chat.turns[+g('offer')].a.offer; ask(d.q, d.mode || ''); }
    else if (g('unwish')) A.unwish(g('unwish'));
    else if (g('do')) {
      d = g('do'); if (d === 'bring') { b.disabled = true; A.bring(); } else if (d === 'stopbring') A.stopBring(); else if (d === 'test') { b.disabled = true; A.test(); } else if (d === 'practice') A.practice(!S.st.practice);
      else if (d === 'pstop' || d === 'pgo') { A.projectDo(S.project.id, d === 'pstop' ? 'stop' : 'go').then(function () { showProject(S.project.id); }); } else if (d === 'pcopy') copy(text(S.project), b);
      else if (d === 'psave') { var u = URL.createObjectURL(new Blob([text(S.project)], { type: 'text/plain' })), l = document.createElement('a'); l.href = u; l.download = S.project.title.replace(/[^\w -]+/g, '').slice(0, 60) + '.txt'; l.click(); setTimeout(function () { URL.revokeObjectURL(u); }, 5000); }
    }
  }
  function got(x) {
    if (x.type === 'state') { var was = S.st; S.st = x.state; if (S.view === 'project' && S.project) { A.project(S.project.id).then(function (p) { if (p && S.view === 'project') { S.project = p; draw(); } }); return; } if (S.busy) { side(); top_(); var l = $('as-live'); if (l && !S.text) l.innerHTML = live(); return; } if (S.view === 'chat' && was && was.model.here === x.state.model.here) { side(); top_(); return; } draw(); }
    else if (S.busy && x.type === 'step') { S.step = x; if (x.step !== 'writing') S.text = ''; $('as-live').innerHTML = live(); $('as-flow').scrollTop = $('as-flow').scrollHeight; }
    else if (S.busy && x.type === 'text') { S.text = x.text; $('as-live').innerHTML = live(); }
  }
  function start() {
    if (!A) { $('as-list').innerHTML = ''; $('as-form').hidden = true; $('as-new').hidden = true; document.querySelector('.as-tabs').hidden = true; $('as-status').textContent = ''; $('as-title').textContent = 'My assistant'; $('as-col').innerHTML = window.jhDesktop ? '<div class="as-card"><h2>Your app needs an update first</h2><p>Close JustHodl and open it again. The new version brings the assistant.</p></div>' : '<div class="as-card"><h2>Your assistant lives in the Windows app</h2><p>It runs on your own computer, so it opens there: the icon right under My AI model, or type GO and then ASK.</p></div>'; return; }
    document.addEventListener('click', click); $('as-text').addEventListener('input', function () { size(); top_(); });
    $('as-text').addEventListener('keydown', function (e) { if (e.key === 'Enter' && !e.shiftKey && !e.isComposing) { e.preventDefault(); ask($('as-text').value); } });
    $('as-form').addEventListener('submit', function (e) { e.preventDefault(); if (S.busy) A.stop(); else ask($('as-text').value); });
    document.addEventListener('submit', function (e) { var f = e.target.closest('.as-note'); if (!f) return; e.preventDefault(); var n = +f.getAttribute('data-note'), v = f.querySelector('input').value.trim(); if (!v) return; S.chat.turns[n].note = v; S.note = null; A.thumb({ chat: S.chat.id, n: n, good: false, note: v }); draw(); });
    A.on(got); A.state().then(function (s) { if (!s) { $('as-status').textContent = 'The assistant is starting. Open this page again in a moment.'; return; } S.st = s; var h = /^#project=([0-9a-f]{12})$/.exec(location.hash); if (location.hash === '#learned') { S.tab = S.view = 'learned'; } draw(); if (h) showProject(h[1]); else if (S.view === 'new') $('as-text').focus(); document.documentElement.setAttribute('data-as-ready', '1'); });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
