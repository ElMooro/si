/* video-reader: what the JustHodl Windows app runs inside a YouTube watch page it opened on this device's own connection
   (Khalid, 2026-12-27: "in brain when i type in a youtube url: it should extract the audio in writing from that video").
   It does what a person watching would do: lets the video play without sound, turns its captions on and keeps the words the
   player shows. If a video has no captions and `listen` is asked for, it listens to the video while it plays and hands the
   sound over in small pieces, to be written out on this computer. It presses no sign-in, answers no "are you a robot"
   question and skips no advert: when YouTube asks for one of those it stops and says so.
   Use: run the file, then __jhVideo.start(id, {listen, only}); read __jhVideo.look() until stage is 'done', 'silent', 'heard' or 'refused'. */
(function () {
  'use strict';
  if (window.__jhVideo) return;
  var S = { stage: 'opening', id: '', meta: null, tracks: [], track: null, segs: null, why: '', note: '', heard: 0, length: 0, opt: {} };
  var asked = 0, timer = null, sound = null, pieces = [];
  var RATE = 16000;

  function player() { var p = document.getElementById('movie_player'); return p && typeof p.getPlayerResponse === 'function' ? p : null; }
  function response() {
    var p = player(), r = null;
    try { r = p && p.getPlayerResponse(); } catch (e) { r = null; }
    if (!r || !r.playabilityStatus) r = window.ytInitialPlayerResponse || r;
    var id = r && r.videoDetails && r.videoDetails.videoId;
    return r && (!id || id === S.id) ? r : null;
  }
  function words(x) { return !x ? '' : x.simpleText ? x.simpleText : (x.runs || []).map(function (q) { return q.text; }).join(''); }

  // the captions as the player gets them: {events:[{tStartMs,dDurationMs,segs:[{utf8}]}]}, or the older XML
  function parse(text) {
    var out = [];
    if (/^\s*\{/.test(text)) {
      (JSON.parse(text).events || []).forEach(function (e) {
        var s = (e.segs || []).map(function (q) { return q.utf8 || ''; }).join('');
        if (s.replace(/\s/g, '')) out.push([Math.round(e.tStartMs || 0), Math.round(e.dDurationMs || 0), s]);
      });
    } else if (/<(?:text|p)\b/.test(text)) {
      // read as plain text: a page of YouTube lets no text become a document
      var plain = function (t) { for (var k = 0; k < 2; k++) t = t.replace(/&#(x?)([0-9a-f]+);/gi, function (x, h, d) { return String.fromCodePoint(parseInt(d, h ? 16 : 10)); }).replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&'); return t; };
      text.replace(/<(text|p)\b([^>]*)>([\s\S]*?)<\/\1>/g, function (all, tag, at, said) {
        var ms = tag === 'p', k = ms ? 1 : 1000, num = function (n) { var m = new RegExp('\\s' + n + '="([\\d.]+)"').exec(at); return Math.round(parseFloat(m ? m[1] : '0') * k); }, t = plain(said.replace(/<[^>]*>/g, ''));
        if (t.trim()) out.push([num(ms ? 't' : 'start'), num(ms ? 'd' : 'dur'), t]);
        return '';
      });
    }
    return out;
  }
  function came(url, text) {
    try {
      if (S.segs || !text || String(url).indexOf('/api/timedtext') < 0) return;
      var u = new URL(url, location.href);
      if (u.searchParams.get('v') !== S.id || base(u.searchParams.get('tlang')) !== ((S.track && S.track.to) || '')) return;   // an advert's own captions, or a translation nobody asked for
      if (S.track && u.searchParams.get('lang') && S.track.lang !== u.searchParams.get('lang')) return;
      var got = parse(text);
      if (got.length && !english(got)) { S.note = 'not in English'; S.other = true; return; }
      if (got.length) { S.segs = got; S.how = 'captions'; }
    } catch (e) { S.note = 'captions not read: ' + (e && e.name); }
  }
  function watch() {
    var send = XMLHttpRequest.prototype.send, open = XMLHttpRequest.prototype.open, f = window.fetch;
    XMLHttpRequest.prototype.open = function (m, u) { this.__jhU = String(u || ''); return open.apply(this, arguments); };
    XMLHttpRequest.prototype.send = function () {
      var x = this;
      if ((x.__jhU || '').indexOf('/api/timedtext') >= 0) x.addEventListener('load', function () {
        var t = '';
        try { t = x.responseType === '' || x.responseType === 'text' ? x.responseText : x.responseType === 'json' ? JSON.stringify(x.response) : x.responseType === 'arraybuffer' ? new TextDecoder().decode(x.response) : ''; } catch (e) { t = ''; }
        came(x.__jhU, t);
      });
      return send.apply(this, arguments);
    };
    window.fetch = function (q) {
      var u = String(q && q.url ? q.url : q), p = f.apply(this, arguments);
      if (u.indexOf('/api/timedtext') >= 0) p.then(function (r) { return r.clone().text(); }).then(function (t) { came(u, t); }, function () {});
      return p;
    };
  }

  // Every note is in English (Khalid, 2026-12-28: "All notes should be in english"). A video that YouTube dubbed carries automatic captions in every
  // language it speaks, in the order of the alphabet; the one to take is the one it was really spoken in. Best first: for a video in English what the
  // channel wrote, then YouTube's own captions of it; for any other the channel's English captions, YouTube's translation of the spoken ones, its dub.
  // from: the language that was spoken · to: 'en' when YouTube translates it · by: whose translation it is
  function base(l) { return String(l || '').toLowerCase().split('-')[0]; }
  function options(tracks, spoken) {
    var is = function (l) { return function (t) { return base(t.lang) === l; }; }, auto = tracks.filter(function (t) { return t.auto; }), own = tracks.filter(function (t) { return !t.auto; });
    var en = own.filter(is('en'))[0], heard = auto.filter(is('en'))[0], said = base(spoken) || (auto.length === 1 ? base(auto[0].lang) : en || heard ? 'en' : base((own[0] || auto[0] || {}).lang)), out = [];
    var add = function (t, more) { if (!t) return; var x = { lang: t.lang, auto: t.auto }; for (var k in t) x[k] = t[k]; for (k in more) x[k] = more[k]; out.push(x); };
    if (said === 'en') { add(en); add(heard); } else add(en, { from: said, by: 'channel' });
    var first = own.filter(is(said))[0] || auto.filter(is(said))[0];
    if (said !== 'en') add(first, { from: said, to: 'en', by: 'youtube' });
    if (said !== 'en') add(heard, { from: said, by: 'dub' });
    if (!out.length && tracks.length) { first = own[0] || auto[0]; add(first, { from: base(first.lang), to: 'en', by: 'youtube' }); }
    return out;
  }
  function choose(tracks, spoken) { return options(tracks, spoken)[0] || null; }
  // the language the video was spoken in: the sound track that YouTube calls the original
  function spokenIn(r) {
    var all = ((r.streamingData || {}).adaptiveFormats || []).map(function (f) { return f.audioTrack; }).filter(Boolean), o = all.filter(function (t) { return /original/i.test(t.displayName || ''); })[0] || all.filter(function (t) { return /\.4$/.test(t.id || ''); })[0];
    return o ? String(o.id || '').split('.')[0] : '';
  }
  var COMMON = {}; "the and to of that it you for with are this was be not have they your if but or what we do from it's don't you're that's".split(' ').forEach(function (w) { COMMON[w] = 1; });
  function english(segs) {
    var t = segs.map(function (x) { return x[2]; }).join(' ').toLowerCase().replace(/\u2019/g, "'"), all = (t.match(/\p{L}/gu) || []).length, latin = (t.match(/[a-z]/g) || []).length;
    if (!all || latin < all * 0.9) return false;
    var w = t.match(/[a-z']+/g) || []; return w.length < 40 || w.filter(function (x) { return COMMON[x] === 1; }).length >= w.length * 0.12;
  }
  function next() { S.options.shift(); S.track = S.options[0] || null; S.since = Date.now(); S.tried = 0; if (!S.track) refuse('YouTube handed over no English text for this video.', 'english'); }
  function facts(r) {
    var d = r.videoDetails || {}, m = (r.microformat || {}).playerMicroformatRenderer || {}, c = (r.captions || {}).playerCaptionsTracklistRenderer || {};
    S.meta = { id: S.id, title: d.title || words(m.title), channel: d.author || m.ownerChannelName || '', published: String(m.publishDate || m.uploadDate || '').slice(0, 10), seconds: +(d.lengthSeconds || m.lengthSeconds || 0), live: !!d.isLive };
    S.tracks = (c.captionTracks || []).map(function (t) { return { lang: t.languageCode, name: words(t.name), auto: t.kind === 'asr' }; });
    S.spoken = spokenIn(r); S.options = options(S.tracks, S.spoken); S.track = S.options[0] || null;
  }
  function quiet() { clearInterval(timer); try { player().pauseVideo(); } catch (e) { /* no player */ } }
  function refuse(why, kind) { S.stage = 'refused'; S.why = why; S.kind = kind; quiet(); }
  function advert() { var p = player(); return !!(p && (p.classList.contains('ad-showing') || p.classList.contains('ad-interrupting'))); }

  // the page's own transcript list ("Show transcript"), when the player's captions do not come. Each row holds its time twice: "0:07", and "7 seconds"
  // for a screen reader; neither is said in the video
  function spokenTime(t) {
    var h = Math.floor(t / 3600), m = Math.floor(t / 60) % 60, s = t % 60, one = function (n, w) { return n + ' ' + w + 's?'; };
    return new RegExp('^\\s*' + [h ? one(h, 'hour') : '', m ? one(m, 'minute') : '', s || !(h || m) ? one(s, 'second') : '(?:0 seconds)?'].filter(Boolean).join(',?\\s*') + '(?=\\s|$)\\s*', 'i');
  }
  function list() {
    var rows = document.querySelectorAll('ytd-transcript-segment-renderer, transcript-segment-view-model, ytm-transcript-segment-renderer'), out = [];
    for (var i = 0; i < rows.length; i++) {
      var all = (rows[i].innerText || '').trim(), m = all.match(/^((?:\d+:)?\d+:\d\d)\s*/), tx = rows[i].querySelector('.segment-text');
      if (!m) continue;
      var t = m[1].split(':').reduce(function (a, b) { return a * 60 + +b; }, 0) * 1000, s = (tx ? tx.innerText : all.slice(m[0].length).replace(spokenTime(t / 1000), '')).replace(/\s+/g, ' ').trim();
      if (s) out.push([t, 0, s]);
    }
    return out.length > 1 && english(out) ? out : null;                                        // the list can stand in another language too
  }
  function press() {
    var b = Array.prototype.filter.call(document.querySelectorAll('button'), function (x) { return /show transcript/i.test((x.getAttribute('aria-label') || '') + ' ' + (x.innerText || '')); })[0];
    if (b) { b.click(); return; }
    var more = document.querySelector('#description #expand, ytd-text-inline-expander #expand');
    if (more) more.click();
  }
  function captionsOn() {
    var p = player(), t = S.track; if (!p || !t) return;
    try { p.loadModule('captions'); } catch (e) { /* loaded */ }
    try {
      var l = p.getOption('captions', 'tracklist', { includeAsr: true }) || [];
      var q = l.filter(function (x) { return x.languageCode === t.lang && (x.kind === 'asr') === t.auto; })[0] || { languageCode: t.lang, kind: t.auto ? 'asr' : '' };
      p.setOption('captions', 'track', {});
      if (t.to) { var tr = {}; for (var k in q) tr[k] = q[k]; tr.translationLanguage = { languageCode: 'en', languageName: 'English' }; q = tr; }   // the menu's own "Auto-translate"
      p.setOption('captions', 'track', q);
    } catch (e) { S.note = 'captions menu: ' + (e && e.name); }
  }

  // ---- no captions: listen. The sound goes into this script instead of the speakers.
  function hear(v, speed) {
    var ctx = new (window.AudioContext || window.webkitAudioContext)({ sampleRate: RATE }), src = ctx.createMediaElementSource(v), node = ctx.createScriptProcessor(4096, 2, 1), mute = ctx.createGain();
    mute.gain.value = 0; src.connect(node); node.connect(mute); mute.connect(ctx.destination);
    try { player().unMute(); } catch (e) { /* not muted */ }
    try { var o = player().getAvailableAudioTracks().filter(function (x) { return /original/i.test((x.getLanguageInfo ? x.getLanguageInfo().name : '') || ''); })[0]; if (o) player().setAudioTrack(o); } catch (e) { /* one sound track */ }
    v.muted = false; v.volume = 1;
    var buf = [], n = 0, from = null;
    var push = function () { if (!n) return; var a = new Int16Array(n), k = 0; buf.forEach(function (b) { a.set(b, k); k += b.length; }); pieces.push({ at: from, pcm: a }); buf = []; n = 0; from = null; };
    node.onaudioprocess = function (e) {
      if (v.paused || v.seeking || advert()) return;                                          // an advert's words are not the video's
      var i = e.inputBuffer, l = i.getChannelData(0), r = i.numberOfChannels > 1 ? i.getChannelData(1) : l, o = new Int16Array(l.length);
      for (var j = 0; j < l.length; j++) o[j] = Math.max(-1, Math.min(1, (l[j] + r[j]) / 2)) * 32767;
      if (from === null) from = v.currentTime;
      buf.push(o); n += o.length; S.heard = v.currentTime;
      if (n >= RATE * 5) push();
    };
    sound = { ctx: ctx, v: v, push: push, speed: speed };
    try { ctx.resume(); } catch (e) { /* running */ }
  }
  function b64(a) { var u = new Uint8Array(a.buffer), s = ''; for (var i = 0; i < u.length; i += 32768) s += String.fromCharCode.apply(null, u.subarray(i, i + 32768)); return btoa(s); }

  function closed(ps) {
    var says = [ps.reason, (ps.messages || []).join(' '), words(((ps.errorScreen || {}).playerErrorMessageRenderer || {}).subreason)].filter(Boolean).join(' ');
    if (/not a bot|unusual traffic/i.test(says)) return ['YouTube asked this device to prove that it is not a robot. JustHodl does not answer that for you.', 'bot'];
    if (/private/i.test(says)) return ['This video is private.', 'private'];
    if (/\bage\b|inappropriate/i.test(says) || ps.status === 'AGE_CHECK_REQUIRED') return ['YouTube shows this video only after a sign-in that proves the viewer\u2019s age.', 'age'];
    if (/member/i.test(says)) return ['This video is for paying members of the channel.', 'members'];
    if (ps.status === 'LIVE_STREAM_OFFLINE') return ['This live video has not started yet.', 'live'];
    return [says || 'YouTube does not play this video here.', 'refused'];
  }
  function step() {
    var now = Date.now(), r = response(), p = player(), v = document.querySelector('#movie_player video, video');
    if (!r) { if (now - asked > 45000) refuse('YouTube did not open the video on this device.', 'load'); return; }
    var ps = r.playabilityStatus || {};
    if (ps.status && ps.status !== 'OK') { var c = closed(ps); return refuse(c[0], c[1]); }
    if (!S.meta || !S.meta.title) facts(r);
    if (S.meta.live) return refuse('This video is still live. It can be written out once the broadcast has ended.', 'live');
    S.length = S.meta.seconds;
    if (S.segs && !S.opt.only) { S.stage = 'done'; return quiet(); }
    if (sound && S.held) { S.stage = 'held'; if (!sound.v.paused) sound.v.pause(); return; }
    if (sound) {
      S.stage = advert() ? 'advert' : 'listening';
      if (!advert() && sound.v.playbackRate !== sound.speed) sound.v.playbackRate = sound.speed;
      if ((advert() && S.length > 20 && S.heard >= S.length - 3) || sound.v.ended || (p && p.getPlayerState && p.getPlayerState() === 0 && S.heard > 1)) { sound.push(); S.stage = 'heard'; clearInterval(timer); } else if (sound.v.paused && p) p.playVideo();
      return;
    }
    if (!S.tracks.length && !S.opt.listen) { S.stage = 'silent'; return quiet(); }              // nobody wrote it down: the caller decides
    if (!v || !p) return;
    if (!S.tracks.length || S.opt.only) return hear(v, S.opt.speed || 1);                       // only: the captions are there, this is the second reading that checks them
    v.muted = true; try { p.mute(); } catch (e) { /* muted */ }
    if (v.paused) { try { p.playVideo(); } catch (e) { /* again at the next look */ } }
    S.stage = advert() ? 'advert' : 'captions';
    // The page's own "Show transcript" stands beside the video and needs none of it played: while an advert runs it is opened and read there, and
    // the advert plays on untouched (Khalid's first channel, 2026-12-28: a video was given up after five minutes of adverts).
    S.ready = S.ready || now; S.since = S.since || now;
    if (S.stage === 'advert' ? now - S.ready > 5000 : now - S.since > 14000) { var l = list(); if (l && l.length === S.rows) { S.segs = l; S.how = 'transcript list'; } else if (!l && (!S.pressedAt || now - S.pressedAt > 2500)) { S.pressedAt = now; press(); } S.rows = l ? l.length : 0; }
    if (S.stage === 'advert') { S.since = now; if (now - asked > 300000) refuse('YouTube showed adverts for five minutes, and the page had no written transcript to open meanwhile.', 'advert'); return; }
    if (!S.tried || now - S.tried > 6000) { S.tried = now; captionsOn(); }
    if (S.other || (S.options.length > 1 && now - S.since > 30000)) { S.other = false; return next(); }
    if (now - S.since > 60000) refuse('The video has captions, but YouTube did not hand them over on this device.', 'captions');
  }

  window.__jhVideo = {
    start: function (id, opt) { S.id = id; S.opt = opt || {}; asked = Date.now(); watch(); timer = setInterval(function () { try { step(); } catch (e) { S.note = 'step: ' + (e && e.message); if (Date.now() - asked > 120000 && !sound) refuse('The video could not be read on this device.', 'step'); } }, 400); return true; },
    look: function () { return JSON.stringify({ stage: S.stage, meta: S.meta, track: S.track, tracks: S.tracks.length, why: S.why, kind: S.kind || '', how: S.how || '', heard: Math.round(S.heard), ad: sound && advert() ? Math.round(sound.v.currentTime) : 0, length: S.length, waiting: pieces.length, note: S.note, play: sound && sound.v ? [sound.v.paused ? 'paused' : 'playing', 'ready ' + sound.v.readyState].join(', ') : '', segs: S.stage === 'done' ? S.segs : undefined, english: S.stage === 'done' && S.track ? { from: S.track.from || '', by: S.track.by || '' } : undefined }); },
    // the app makes room for something else on this computer: the video stands still and goes on from there
    hold: function (on) { S.held = !!on; if (on && sound) { sound.v.pause(); sound.push(); } return S.held; },
    take: function () { var q = pieces.shift(); return q ? JSON.stringify({ at: q.at, rate: RATE, speed: sound.speed, pcm: b64(q.pcm) }) : ''; },
    parse: parse, choose: choose, options: options, english: english, spokenIn: spokenIn, spokenTime: spokenTime
  };
})();
