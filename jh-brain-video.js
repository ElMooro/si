/* jh-brain-video: the link box on the Brain page (Khalid, 2026-12-27: "in brain when i type in a youtube url: it should extract the
   audio in writing from that video and allow me to copy it and it should be added automatically to my brain notes and help train my ai").
   In the Windows app the video is read there, on his own connection (window.jhDesktop.video); on a phone the link waits on his list
   until the app on his computer takes it. The words are saved to his private notes by themselves, once per video. jh-reskin-skip */
(function (root, make) { var m = make(root); if (typeof module === 'object' && module.exports) module.exports = m; else { root.JHBrainVideo = m; if (root.document) m.start(root); } })(typeof window !== 'undefined' ? window : globalThis, function () {
  'use strict';
  var APIS = ['https://api.justhodl.ai/owner-api/brain-videos', 'https://justhodl-data-proxy.raafouis.workers.dev/owner-api/brain-videos'];
  var ID = /^[A-Za-z0-9_-]{11}$/;
  // the video a link means, or '': watch, youtu.be, shorts, live, embed, with or without https, and a bare id only behind v=
  function idOf(text) {
    var s = String(text || '').trim().replace(/^<|>$/g, ''), m = s.match(/(?:https?:\/\/)?(?:[a-z]+\.)?(?:youtube(?:-nocookie)?\.com|youtu\.be)\/\S*/i);
    if (!m) return '';
    var u; try { u = new URL(/^https?:/i.test(m[0]) ? m[0] : 'https://' + m[0]); } catch (e) { return ''; }
    var h = u.hostname.toLowerCase(), p = u.pathname.split('/').filter(Boolean), id = '';
    if (h === 'youtu.be') id = p[0]; else if (/^(?:shorts|live|embed|v)$/.test(p[0])) id = p[1]; else if (p[0] === 'watch') id = u.searchParams.get('v');
    return ID.test(id || '') ? id : '';
  }
  var two = function (n) { return (n < 10 ? '0' : '') + n; };
  function clock(sec) { sec = Math.max(0, Math.round(sec || 0)); var h = Math.floor(sec / 3600), m = Math.floor(sec % 3600 / 60), s = sec % 60; return h ? h + ':' + two(m) + ':' + two(s) : m + ':' + two(s); }
  function day(d) { return /^\d{4}-\d{2}-\d{2}$/.test(d || '') ? new Date(d + 'T12:00:00').toLocaleDateString('en-US', { month: 'short', day: 'numeric', year: 'numeric' }) : ''; }
  function left(at) { var s = Math.max(0, (at.length - at.heard) / (at.speed || 1)); return s < 90 ? 'about a minute left' : 'about ' + Math.round(s / 60) + ' minutes left'; }
  // what the app is doing, in words
  function step(at) {
    var w = at.writer || {}, f = w.stage === 'fetching' && w.size ? ' It is fetching its free speech model first, once: ' + Math.round(w.got / 1e6) + ' of ' + Math.round(w.size / 1e6) + ' MB.' : '';
    if (at.stage === 'waiting') return 'Waiting for the video before it';
    if (at.stage === 'opening') return 'Opening the video';
    if (at.stage === 'advert') return 'An advert plays first, then the video is read';
    if (at.stage === 'captions') return 'Reading what is said in it';
    if (at.stage === 'listening') return 'Nobody captioned this video, so your computer listens to it: ' + clock(at.heard) + ' of ' + clock(at.length) + ', ' + left(at) + '.' + f;
    if (at.stage === 'held') return 'Your assistant answers first. The video goes on after that.';
    if (at.stage === 'writing') return 'All of it was heard. Writing out the last words.' + f;
    return 'Working on it';
  }
  function tongue(c) { try { return new Intl.DisplayNames(['en'], { type: 'language' }).of(c) || c; } catch (e) { return c; } }
  function how(v) { return v.translated ? 'translated into English from ' + tongue(v.translated) + (v.how === 'listened' ? ' on your computer, roughly' : v.by === 'channel' ? ' by the channel' : ' by YouTube') : v.how === 'listened' ? 'listened to on your computer' : v.auto ? 'YouTube’s automatic captions' : 'captions written by the channel'; }
  // what his computer is doing about the checks right now, from the state it last sent (work), or '' when that is old
  function doing(w, videos, now) {
    if (!w || now - w.at > 25 * 60000) return '';
    var v = (videos || []).filter(function (x) { return x.id === w.id; })[0], t = v ? '“' + v.title + '”' : 'your video';
    if (w.stage === 'fetching') return 'Your computer is downloading the better speech model: ' + Math.round(w.got / 1e6) + ' of ' + Math.round(w.size / 1e6) + ' MB. Then it checks ' + t + '.';
    if (w.stage === 'listening') return 'Your computer is comparing ' + t + ' with its sound' + (w.length ? ': ' + clock(w.heard) + ' of ' + clock(w.length) : '') + '.';
    return t + ' waits to be compared with its sound: ' + ({ memory: 'your computer has too little free memory right now. Closing a few programs helps.', assistant: 'your assistant is answering first.', battery: 'the battery is low.', here: 'the computer is in use. It goes on once nobody has touched it for ten minutes.', disk: 'the disk is nearly full. It needs 3 GB of room.', download: 'the download stopped. It tries again by itself.', net: 'the video did not load. It tries again by itself.', turn: 'another video goes first.' }[w.why] || 'it goes on by itself.');
  }
  function link(id, ms) { return 'https://www.youtube.com/watch?v=' + id + (ms ? '&t=' + Math.floor(ms / 1000) + 's' : ''); }
  function copyText(doc, times) {
    var v = doc.video;
    return [v.title, [v.channel, day(v.published)].filter(Boolean).join(', '), link(v.id), '', doc.lines.map(function (l) { return (times ? '[' + clock(l[0] / 1000) + '] ' : '') + l[1]; }).join('\n')].join('\n');
  }
  // the check in words: is all of it there, and does a second listener hear the same (Khalid, 2026-12-27: "Accuracy is very very important there")
  var KIND = { number: 'number', name: 'name', ticker: 'ticker', words: 'turning word' };
  function checked(v, better) {
    var c = v.check, out = { cls: '', text: '', gaps: [] };
    if (v.translated && v.how === 'listened') { out.text = 'Translated by ear by a small free model: good for the gist, not for exact words. Your AI leaves this video out.'; return out; }
    if (!c) { out.text = 'Not checked yet. JustHodl on your computer checks it by itself.'; return out; }
    var full = c.share === null || c.share === undefined ? '' : c.share >= 0.97 ? 'The text covers the whole video. ' : 'The text covers ' + Math.round(c.share * 100) + '% of the video. ';
    (c.gaps || []).forEach(function (g) { out.gaps.push('No words from ' + clock(g.from / 1000) + ' to ' + clock(g.to / 1000) + (g.heard > 20 ? ', though something is said there' : '')); });
    (c.twice || []).forEach(function (g) { out.gaps.push(g.words + ' words stand there twice at ' + clock(g.at / 1000)); });
    if (c.level === 2 && c.agree < 0.5) { out.cls = 'err'; out.text = full + 'Careful: a second listener heard only ' + Math.round(c.agree * 100) + '% of the words the same, so these captions may not be what is said. Your AI leaves this video out.'; } else if (c.level === 2) { out.cls = 'ok'; out.text = full + 'A second listener heard ' + (Math.round(c.agree * 1000) / 10) + '% of the words the same' + (c.doubts ? ' and something else in ' + c.doubts + (c.doubts === 1 ? ' place, marked' : ' places, marked') + ' below. Your AI leaves those sentences out.' : ', and every number, name and ticker.'); } else {
      out.text = full + (c.doubts ? c.doubts + (c.doubts === 1 ? ' term looks' : ' terms look') + ' misspelled, marked below. ' : '') + (c.why ? 'The numbers were not compared with the sound: ' + c.why : better ? 'Your computer compares the numbers with the sound next, in the background.' : 'The numbers are not compared with the sound yet.');
    }
    return out;
  }
  // a line cut into plain and doubtful pieces: [{t, d}]
  function pieces(line, ds) {
    var out = [], at = 0;
    ds.slice().sort(function (a, b) { return a.from - b.from; }).forEach(function (d) { if (d.from < at || line.slice(d.from, d.to) !== d.said) return; if (d.from > at) out.push({ t: line.slice(at, d.from) }); out.push({ t: d.said, d: d }); at = d.to; });
    if (at < line.length) out.push({ t: line.slice(at) });
    return out;
  }
  function saveOf(r) { var s = { id: r.meta.id, title: r.meta.title, channel: r.meta.channel, published: r.meta.published, seconds: r.meta.seconds, lang: r.lang, auto: r.auto, how: r.how, segs: r.segs }; if (r.translated) { s.translated = r.translated; s.by = r.by; } return s; }

  function start(win) {
    var d = win.document, box = d.getElementById('yt-box'); if (!box || box.__jh) return null; box.__jh = true;
    var S = { videos: [], queue: [], better: false, doc: null, busy: '', times: false, all: false }, $ = function (k) { return box.querySelector('[data-y="' + k + '"]'); };
    var esc = function (s) { return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); };
    var app = (function () { try { var j = win.jhDesktop || (win.top !== win && win.top.jhDesktop); return j && j.isDesktop ? j : null; } catch (e) { return null; } })();
    var reader = app && app.video ? app.video : null, signed = function () { return !!(win.JustHodlAuth && win.JustHodlAuth.getUser && win.JustHodlAuth.getUser()); };

    var css = d.createElement('style');
    css.textContent = '#yt-box{scroll-margin-top:70px}#yt-box h2{font-size:15px;color:var(--fg-0);margin-bottom:3px}#yt-box .y-sub{font-size:12.5px;color:var(--fg-2);line-height:1.45;margin-bottom:11px}' +
      '#yt-box .y-in{display:flex;gap:9px}#yt-box input{flex:1;min-width:0;background:var(--bg-2);border:1px solid var(--border-bright);border-radius:9px;color:var(--fg-1);padding:11px 13px;font-size:15px;font-family:var(--sans)}#yt-box input:focus{outline:none;border-color:var(--violet)}' +
      '#yt-box .y-say{font-size:13px;line-height:1.45;margin-top:10px;color:var(--fg-2)}#yt-box .y-say.err{color:var(--red)}#yt-box .y-say.ok{color:var(--green)}#yt-box .y-bar{height:4px;border-radius:3px;background:var(--bg-2);margin-top:8px;overflow:hidden}#yt-box .y-bar i{display:block;height:100%;width:30%;background:var(--violet);border-radius:3px}#yt-box .y-bar.run i{animation:jhy 1.4s ease-in-out infinite alternate}@keyframes jhy{to{margin-left:70%}}@media (prefers-reduced-motion:reduce){#yt-box .y-bar.run i{animation:none}}' +
      '#yt-box .y-doc{margin-top:13px;border:1px solid var(--border-bright);border-radius:11px;padding:13px 14px;background:var(--bg-2)}#yt-box .y-t{font-size:15.5px;font-weight:700;color:var(--fg-0);line-height:1.35;overflow-wrap:anywhere}#yt-box .y-m{font-size:12px;color:var(--fg-2);margin:4px 0 10px;line-height:1.5}#yt-box .y-saved{color:var(--green);font-weight:700}' +
      '#yt-box .y-act{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:10px}#yt-box .y-tx{max-height:min(46vh,460px);overflow:auto;font-size:14.5px;line-height:1.6;color:var(--fg-1);border-top:1px solid var(--border);padding-top:10px;overflow-wrap:anywhere;user-select:text}#yt-box .y-tx p{margin:0 0 9px}#yt-box .y-tx a{font-family:var(--mono);font-size:11px;margin-right:7px}' +
      '#yt-box .y-list{margin-top:13px}#yt-box .y-h{font-family:var(--mono);font-size:10.5px;color:var(--fg-3);margin:10px 0 5px}#yt-box .y-row{display:flex;gap:10px;align-items:center;padding:8px 2px;border-top:1px solid var(--border)}#yt-box .y-row>button.y-open{all:unset;cursor:pointer;flex:1;min-width:0}#yt-box .y-row>button.y-open:focus-visible{outline:2px solid var(--violet);border-radius:4px}#yt-box .y-row b{display:block;font-size:13.5px;font-weight:600;color:var(--fg-1);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}#yt-box .y-row span{display:block;font-size:11.5px;color:var(--fg-3);line-height:1.4}' +
      '#yt-box .y-chk{font-size:12.5px;line-height:1.5;color:var(--fg-2);margin:0 0 10px;padding:8px 10px;border-radius:8px;background:var(--bg-1,transparent);border:1px solid var(--border)}#yt-box .y-chk b{color:var(--fg-1)}#yt-box mark{background:transparent;color:inherit;text-decoration:underline wavy var(--amber,#f5a524) 1.5px;text-underline-offset:3px}#yt-box .y-tx a.y-or{font-family:inherit;font-size:12.5px;color:var(--amber,#f5a524);white-space:normal;margin:0;text-decoration:none}#yt-box .y-tx a.y-or:hover{text-decoration:underline}#yt-box .y-big{margin-top:12px;font-size:12.5px;line-height:1.5;color:var(--fg-2)}' +
      '.note.isvideo .nbody{max-height:260px;overflow:auto}@media (max-width:560px){#yt-box .y-in{flex-direction:column}}';
    d.head.appendChild(css);
    box.innerHTML = '<h2>YouTube to notes</h2><p class="y-sub">Paste a link to a video, a playlist or a channel, or type a channel’s or playlist’s name. What is said is written out, saved to your brain by itself and read by your AI, marked as the video’s words and not yours.</p>' +
      '<div class="y-in"><input data-y="in" type="text" autocomplete="off" spellcheck="false" placeholder="Link or channel name" aria-label="YouTube link, or the name of a channel or playlist"><button class="btn primary" data-y="go">Write it out</button></div>' +
      '<div data-y="say" class="y-say" role="status" hidden></div><div data-y="bar" class="y-bar run" hidden><i></i></div><div data-y="doc" hidden></div><div data-y="big" class="y-big" hidden></div><div data-y="now" class="y-big" role="status" hidden></div><div data-y="lists"></div><div data-y="list" class="y-list"></div>';

    function say(text, cls, act) { var e = $('say'); e.hidden = !text; e.className = 'y-say ' + (cls || ''); e.textContent = text || ''; if (act) { var b = d.createElement('button'); b.className = 'btn ghost'; b.style.marginLeft = '10px'; b.textContent = act[0]; b.onclick = act[1]; e.appendChild(b); } }
    function bar(at) { var e = $('bar'), i = e.firstChild; e.hidden = !at; if (!at) return; var part = at.stage === 'listening' && at.length ? at.heard / at.length : 0; e.className = 'y-bar' + (part ? '' : ' run'); i.style.width = part ? Math.max(2, part * 100) + '%' : ''; }
    async function call(method, query, body) {
      var err = null;
      for (var i = 0; i < APIS.length; i++) {
        try {
          var t = win.JustHodlAuth && win.JustHodlAuth.getAccessToken ? await win.JustHodlAuth.getAccessToken() : null;
          if (!t) return { status: 401, doc: null };
          var r = await win.fetch(APIS[i] + (query || ''), { method: method, headers: body ? { Authorization: 'Bearer ' + t, 'Content-Type': 'application/json' } : { Authorization: 'Bearer ' + t }, body: body ? JSON.stringify(body) : undefined, cache: 'no-store' });
          if (r.status >= 500 && i === 0) continue;
          return { status: r.status, doc: await r.json().catch(function () { return null; }) };
        } catch (e) { err = e; }
      }
      return { status: 0, doc: null, err: err };
    }
    async function lists() { if (!signed()) return; var r = await call('GET'); if (r.status === 200) { var top = r.doc.videos || [], in_ = new Set(top.map(function (x) { return x.id; })); S.videos = top.length < 300 ? top : top.concat(S.videos.filter(function (x) { return !in_.has(x.id); }));   // the older rows he opened stay
      S.total = r.doc.total || S.videos.length; S.queue = r.doc.queue || []; S.better = r.doc.better === true; S.work = r.doc.work; rows(); big(); state(); } }
    // the better free speech model is a large download on his computers, so it waits for his press
    function big() {
      var e = $('big'); e.hidden = S.better || !S.videos.length; if (e.hidden) return;
      e.innerHTML = '<b style="color:var(--fg-1)">Check every video against its sound.</b> Your computer listens to it a second time and marks numbers, names and tickers it hears differently. It needs one free download of about 650 MB on each computer. <button class="btn ghost" data-y="better" style="margin-left:4px">Download and check</button>';
    }
    // while his computer checks a video the line moves on by itself, and a finished check shows without a reload
    var again = null;
    function state() {
      var e = $('now'), t = S.better ? doing(S.work, S.videos, Date.now()) : ''; e.hidden = !t; e.textContent = t; clearTimeout(again); if (!t) return;
      again = setTimeout(async function () {
        if (d.hidden) return state(); var was = S.work && S.work.id; await lists(); var v = S.doc && !$('doc').hidden && S.doc.video;
        if (v && v.id === was && !(v.check && v.check.level === 2) && S.videos.some(function (x) { return x.id === was && x.check && x.check.level === 2; })) { var r = await call('GET', '?id=' + was); if (r.status === 200) show(r.doc); }
      }, 60000);
    }
    async function better(b) {
      b.disabled = true; var r = await call('PUT', '', { better: true });
      if (r.status !== 200) { b.disabled = false; return say('That did not go through. Try again in a moment.', 'err'); }
      S.better = true; big(); say('On. Your computer fetches the model in the background and then checks your videos one after another.', 'ok'); if (S.doc) show(S.doc, box.querySelector('.y-saved').textContent);
    }
    function rows() {
      var q = S.queue.filter(function (x) { return x.id !== S.busy; }), v = S.all ? S.videos : S.videos.slice(0, 5), h = '';
      if (q.length) h += '<div class="y-h">WAITING (' + q.length + ')</div>' + q.map(function (x) { return '<div class="y-row"><button class="y-open" data-q="' + x.id + '"><b>' + esc(x.title || link(x.id)) + '</b><span>' + esc((L ? win.JHBrainLists.waits(x, Date.now(), '') : x.why) || (reader ? 'Press to write it out now' : 'Your computer takes it when JustHodl is open there')) + '</span></button><button class="btn ghost" data-f="' + x.id + '" aria-label="Take it off the list">Remove</button></div>'; }).join('');
      if (v.length) h += '<div class="y-h">WRITTEN OUT (' + (S.total || S.videos.length).toLocaleString('en-US') + ')</div>' + v.map(function (x) { return '<div class="y-row"><button class="y-open" data-v="' + x.id + '"><b>' + esc(x.title) + '</b><span>' + esc([x.channel, day(x.published), x.seconds ? clock(x.seconds) : '', (x.words || 0).toLocaleString('en-US') + ' words', x.check && x.check.level === 2 ? (x.check.doubts ? x.check.doubts + (x.check.doubts === 1 ? ' doubtful place' : ' doubtful places') : 'checked') : ''].filter(Boolean).join(' · ')) + '</span></button></div>'; }).join('');
      if (S.all ? S.total > S.videos.length : S.videos.length > 5) h += '<button class="btn ghost" data-y="all" style="margin-top:6px">' + (S.total > 300 ? 'Show more' : 'Show all ' + S.videos.length) + '</button>';
      $('list').innerHTML = h;
    }
    function show(doc, note) {
      S.doc = doc; var v = doc.video, e = $('doc'), c = checked(v, S.better), by = {}; (doc.doubts || []).forEach(function (x) { (by[x.line] = by[x.line] || []).push(x); });
      e.hidden = false; e.className = 'y-doc';
      e.innerHTML = '<div class="y-t">' + esc(v.title) + '</div><div class="y-m">' + esc([v.channel, day(v.published), v.seconds ? clock(v.seconds) : '', (v.words || 0).toLocaleString('en-US') + ' words', how(v)].filter(Boolean).join(' · ')) + '<br><span class="y-saved">' + esc(note || '✓ Saved to your brain') + '</span>' + (v.parts > 1 ? ' as ' + v.parts + ' notes' : '') + '</div>' +
        '<div class="y-act"><button class="btn primary" data-y="copy">Copy text</button><button class="btn ghost" data-y="times" aria-pressed="' + S.times + '">' + (S.times ? 'Hide times' : 'Show times') + '</button><a class="btn ghost" target="_blank" rel="noopener" href="' + link(v.id) + '">Open the video</a></div>' +
        '<div class="y-chk" data-y="chk">' + esc(c.text) + c.gaps.map(function (g) { return '<br>' + esc(g); }).join('') + '</div>' +
        '<div class="y-tx" tabindex="0">' + doc.lines.map(function (l, n) { return '<p>' + (S.times ? '<a target="_blank" rel="noopener" href="' + link(v.id, l[0]) + '">' + clock(l[0] / 1000) + '</a>' : '') + (by[n] ? pieces(l[1], by[n]).map(function (x) { return x.d ? '<mark title="Doubtful ' + KIND[x.d.kind] + '">' + esc(x.t) + '</mark> <a class="y-or" target="_blank" rel="noopener" href="' + link(v.id, Math.max(0, x.d.at - 3000)) + '" title="Hear it in the video">or “' + esc(x.d.maybe) + '”? ' + clock(x.d.at / 1000) + '</a>' : esc(x.t); }).join('') : esc(l[1])) + '</p>'; }).join('') + '</div>';
    }
    async function copy() {
      var t = copyText(S.doc, S.times), ok = false, b = $('copy');
      try { await win.navigator.clipboard.writeText(t); ok = true; } catch (e) { var a = d.createElement('textarea'); a.value = t; a.style.cssText = 'position:fixed;opacity:0'; d.body.appendChild(a); a.select(); try { ok = d.execCommand('copy'); } catch (x) { ok = false; } a.remove(); }
      b.textContent = ok ? '✓ Copied' : 'Select the text and copy it'; setTimeout(function () { b.textContent = 'Copy text'; }, 2200);
    }
    function notesAgain() { try { if (typeof win.load === 'function') win.load(); } catch (e) { /* the notes come at the next visit */ } }
    function free(id) { if (S.busy === id) S.busy = ''; $('go').disabled = false; bar(null); rows(); }
    // the whole way of one link
    async function go(id) {
      if (S.busy) return say(S.busy === id ? 'This video is already being written out.' : 'One video at a time. The one before it is still being written out.', 'err');
      if (!signed()) return say('Sign in first, so the video can be saved to your notes.', 'err');
      S.busy = id; $('go').disabled = true; $('doc').hidden = true; say('Looking whether you have this one already'); bar({});
      var had = await call('GET', '?id=' + id);
      if (had.status === 200) { free(id); say(''); $('in').value = ''; return show(had.doc, '✓ Already in your brain, not saved twice'); }
      if (had.status === 401 || had.status === 403) { free(id); return say('Sign in first, so the video can be saved to your notes.', 'err'); }
      if (had.status !== 404) { free(id); return say('Your notes did not answer. Nothing was lost: try again in a moment.', 'err', ['Try again', function () { go(id); }]); }
      await call('PUT', '', { want: id });                                                      // on the list first, so a closed page loses nothing
      if (!reader) { $('in').value = ''; return wait(id); }
      say(step({ stage: 'opening' })); bar({});
      var off = reader.on(function (at) { if (at.id !== id) return; say((at.meta && at.meta.title ? '“' + at.meta.title + '”. ' : '') + step(at), '', ['Stop', function () { reader.stop(id); }]); bar(at); });
      var r = null; try { r = await reader.read(id); } catch (e) { r = null; } finally { off(); }
      if (!r || r.stage !== 'done') return refused(id, r || { why: 'The app did not answer.', kind: 'fault' });
      say('Saving it to your brain'); bar({});
      var s = await call('PUT', '', { save: saveOf(r) });
      if (s.status === 200) { S.queue = S.queue.filter(function (x) { return x.id !== id; }); free(id); say(''); $('in').value = ''; show(s.doc, s.doc.already ? '✓ Already in your brain, not saved twice' : ''); notesAgain(); return lists(); }
      free(id); say(s.status === 422 ? 'There are no words in this video.' : 'The text is written, but your notes did not take it. It stays on the list and the app tries again by itself.', 'err', ['Save again', function () { go(id); }]); lists();
    }
    async function refused(id, r) {
      await call('PUT', '', r.kind === 'stopped' ? { forget: id } : { failed: id, why: r.why, kind: r.kind });
      free(id); lists(); say(r.why, r.kind === 'stopped' ? '' : 'err', /^(private|members|age|words|refused)$/.test(r.kind) ? null : ['Try again', function () { go(id); }]);
    }
    // no reader here (a phone, or an app still on its last version): the computer takes it, and this page shows it when it comes
    async function wait(id) {
      free(id); bar({}); say(app ? 'Kept on your list. This app is getting its new version; it writes the video out once that is in.' : 'Kept on your list. Your computer writes it out when JustHodl is open there, and it shows up here.'); lists();
      for (var i = 0; i < 90 && !S.busy; i++) {
        await new Promise(function (ok) { setTimeout(ok, 20000); });
        if (S.busy) return;
        if (d.hidden) continue;
        var r = await call('GET', '?id=' + id);
        if (r.status === 200) { bar(null); say(''); show(r.doc); notesAgain(); return lists(); }
        await lists(); var q = S.queue.filter(function (x) { return x.id === id; })[0];
        if (!q || q.why) { bar(null); return say(q ? q.why : '', q ? 'err' : ''); }
      }
      if (!S.busy) bar(null);
    }
    // his playlists (jh-brain-lists.js)
    var L = win.JHBrainLists ? win.JHBrainLists.start(win, { el: $('lists'), call: call, reader: reader, app: app, signed: signed, open: function (id) { call('GET', '?id=' + id).then(function (r) { if (r.status === 200) { show(r.doc); $('doc').scrollIntoView({ block: 'nearest' }); } }); } }) : null;
    var listed = function (text) { return L ? win.JHBrainLists.listIdOf(text) : ''; };
    function take() { var no = L ? win.JHBrainLists.odd($('in').value) : ''; if (no && !idOf($('in').value)) return say(no, 'err'); var all = L ? win.JHBrainLists.shelfOf($('in').value) : ''; if (all) { if (!signed()) return say('Sign in first, so it can be kept.', 'err'); $('in').value = ''; say(''); $('doc').hidden = true; return L.find(all); } var p = listed($('in').value); if (p) { if (!signed()) return say('Sign in first, so it can be kept.', 'err'); $('in').value = ''; say(''); return L.add(p); } var id = idOf($('in').value), q = !id && L ? win.JHBrainLists.nameOf($('in').value) : ''; if (q) { if (!signed()) return say('Sign in first, so it can be kept.', 'err'); say(''); $('doc').hidden = true; return L.find(q); } if (!id) return say($('in').value.trim() ? 'That is not a link to a YouTube video, playlist or channel.' : 'Paste a YouTube link or type a channel’s name first.', 'err'); if (L) L.around(win.JHBrainLists.aroundOf($('in').value)); go(id); }
    $('go').onclick = take;
    $('in').addEventListener('input', function () { var t = $('in').value; $('go').textContent = L && !idOf(t) && !listed(t) && win.JHBrainLists.nameOf(t) ? 'Find it' : 'Write it out'; });
    $('in').addEventListener('keydown', function (e) { if (e.key === 'Enter') { e.preventDefault(); take(); } });
    $('in').addEventListener('paste', function () { setTimeout(function () { if ((idOf($('in').value) && !S.busy) || (listed($('in').value) && /youtube\.com/i.test($('in').value)) || (L && win.JHBrainLists.odd($('in').value))) take(); }, 0); });
    box.addEventListener('click', function (e) {
      var b = e.target.closest && e.target.closest('button'); if (!b) return;
      var y = b.getAttribute('data-y');
      if (y === 'copy') copy(); else if (y === 'better') better(b); else if (y === 'times') { S.times = !S.times; var note = box.querySelector('.y-saved').textContent, top = box.querySelector('.y-tx').scrollTop; show(S.doc, note); box.querySelector('.y-tx').scrollTop = top; } else if (y === 'all') { if (S.all && S.total > S.videos.length) call('GET', '?videos=' + S.videos.length).then(function (r) { if (r.status === 200) { S.videos = S.videos.concat(r.doc.videos); rows(); } }); else { S.all = true; rows(); } } else if (b.dataset.v) { call('GET', '?id=' + b.dataset.v).then(function (r) { if (r.status === 200) { show(r.doc); $('doc').scrollIntoView({ block: 'nearest' }); } else say('That one did not open. Try again in a moment.', 'err'); }); } else if (b.dataset.q) go(b.dataset.q); else if (b.dataset.f) call('PUT', '', { forget: b.dataset.f }).then(lists);
    });
    // a link typed into the note box alone means the video, not a note with an address in it
    var add = d.getElementById('add-btn'), note = d.getElementById('note-input');
    var divert = function (e) { var v = note.value.trim(), id = !/\s/.test(v) && idOf(v); if (!id) return; e.preventDefault(); e.stopImmediatePropagation(); note.value = ''; $('in').value = v; box.scrollIntoView({ block: 'start' }); go(id); };
    if (add && note) { add.addEventListener('click', divert, true); note.addEventListener('keydown', function (e) { if (e.key === 'Enter' && (e.metaKey || e.ctrlKey)) divert(e); }, true); }

    // the sign-in settles a moment after the page: then the lists, and a video this app is still reading from before
    var first = async function () { await lists(); if (L) L.read(); if (!reader || S.busy) return; try { var on = (await reader.state() || []).filter(function (x) { return !x.over && S.queue.some(function (q) { return q.id === x.id; }); })[0]; if (on) go(on.id); } catch (e) { /* none */ } };
    var tries = 0, tick = setInterval(function () { if (signed()) { clearInterval(tick); first(); } else if (++tries > 60) clearInterval(tick); }, 500);
    // blocks that arrive later above the box push it down: it is held in view until the page is settled, or until he scrolls, presses or types
    var hold = 0, letGo = function () { clearInterval(hold); hold = 0; }, stay = function () {
      letGo(); box.scrollIntoView({ block: 'start' }); var end = Date.now() + 20000;
      hold = setInterval(function () { if (Date.now() > end) return letGo(); var t = box.getBoundingClientRect().top; if (t < 0 || t > 120) box.scrollIntoView({ block: 'start' }); }, 50);
    };
    ['wheel', 'touchstart', 'pointerdown', 'keydown'].forEach(function (k) { win.addEventListener(k, letGo, { passive: true, capture: true }); });
    // the YouTube transcripts icon opens this place (/brain.html#yt-box): the box in view, ready for a link
    var here = function () { if (win.location.hash !== '#yt-box') return; stay(); if (win.matchMedia && win.matchMedia('(pointer:fine)').matches) $('in').focus({ preventScroll: true }); };
    win.addEventListener('hashchange', here); here();
    var api = { go: go, state: S, lists: lists, playlists: L }; box.setAttribute('data-video-ready', '1'); return api;
  }
  return { idOf: idOf, clock: clock, step: step, copyText: copyText, checked: checked, doing: doing, pieces: pieces, saveOf: saveOf, start: start };
});
