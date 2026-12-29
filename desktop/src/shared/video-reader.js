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
      if (u.searchParams.get('v') !== S.id || u.searchParams.get('tlang')) return;            // an advert's own captions, or a machine translation
      if (S.track && u.searchParams.get('lang') && S.track.lang !== u.searchParams.get('lang')) return;
      var got = parse(text);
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

  // the words as spoken first: captions somebody wrote in the video's own language, then English ones, else the automatic ones
  function choose(tracks) {
    var base = function (l) { return String(l || '').split('-')[0]; };
    var asr = tracks.filter(function (t) { return t.auto; })[0], own = tracks.filter(function (t) { return !t.auto; });
    var english = own.filter(function (t) { return base(t.lang) === 'en'; })[0];
    if (asr) return own.filter(function (t) { return base(t.lang) === base(asr.lang); })[0] || english || asr;
    return english || own[0] || null;
  }
  function facts(r) {
    var d = r.videoDetails || {}, m = (r.microformat || {}).playerMicroformatRenderer || {}, c = (r.captions || {}).playerCaptionsTracklistRenderer || {};
    S.meta = { id: S.id, title: d.title || words(m.title), channel: d.author || m.ownerChannelName || '', published: String(m.publishDate || m.uploadDate || '').slice(0, 10), seconds: +(d.lengthSeconds || m.lengthSeconds || 0), live: !!d.isLive };
    S.tracks = (c.captionTracks || []).map(function (t) { return { lang: t.languageCode, name: words(t.name), auto: t.kind === 'asr' }; });
    S.track = choose(S.tracks);
  }
  function quiet() { clearInterval(timer); try { player().pauseVideo(); } catch (e) { /* no player */ } }
  function refuse(why, kind) { S.stage = 'refused'; S.why = why; S.kind = kind; quiet(); }
  function advert() { var p = player(); return !!(p && (p.classList.contains('ad-showing') || p.classList.contains('ad-interrupting'))); }

  // the page's own transcript list ("Show transcript"), when the player's captions do not come
  function list() {
    var rows = document.querySelectorAll('ytd-transcript-segment-renderer, transcript-segment-view-model, ytm-transcript-segment-renderer'), out = [];
    for (var i = 0; i < rows.length; i++) {
      var all = (rows[i].innerText || '').trim(), m = all.match(/^((?:\d+:)?\d+:\d\d)\s*/), tx = rows[i].querySelector('.segment-text');
      if (!m) continue;
      var t = m[1].split(':').reduce(function (a, b) { return a * 60 + +b; }, 0) * 1000, s = (tx ? tx.innerText : all.slice(m[0].length)).trim();
      if (s) out.push([t, 0, s]);
    }
    return out.length > 1 ? out : null;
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
      p.setOption('captions', 'track', q);
    } catch (e) { S.note = 'captions menu: ' + (e && e.name); }
  }

  // ---- no captions: listen. The sound goes into this script instead of the speakers.
  function hear(v, speed) {
    var ctx = new (window.AudioContext || window.webkitAudioContext)({ sampleRate: RATE }), src = ctx.createMediaElementSource(v), node = ctx.createScriptProcessor(4096, 2, 1), mute = ctx.createGain();
    mute.gain.value = 0; src.connect(node); node.connect(mute); mute.connect(ctx.destination);
    try { player().unMute(); } catch (e) { /* not muted */ }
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
      if (sound.v.ended || (p && p.getPlayerState && p.getPlayerState() === 0 && S.heard > 1)) { sound.push(); S.stage = 'heard'; clearInterval(timer); } else if (sound.v.paused && p) p.playVideo();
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
    if (now - S.since > 60000) refuse('The video has captions, but YouTube did not hand them over on this device.', 'captions');
  }

  window.__jhVideo = {
    start: function (id, opt) { S.id = id; S.opt = opt || {}; asked = Date.now(); watch(); timer = setInterval(function () { try { step(); } catch (e) { S.note = 'step: ' + (e && e.message); if (Date.now() - asked > 120000 && !sound) refuse('The video could not be read on this device.', 'step'); } }, 400); return true; },
    look: function () { return JSON.stringify({ stage: S.stage, meta: S.meta, track: S.track, tracks: S.tracks.length, why: S.why, kind: S.kind || '', how: S.how || '', heard: Math.round(S.heard), length: S.length, waiting: pieces.length, note: S.note, segs: S.stage === 'done' ? S.segs : undefined }); },
    // the app makes room for something else on this computer: the video stands still and goes on from there
    hold: function (on) { S.held = !!on; if (on && sound) { sound.v.pause(); sound.push(); } return S.held; },
    take: function () { var q = pieces.shift(); return q ? JSON.stringify({ at: q.at, rate: RATE, speed: sound.speed, pcm: b64(q.pcm) }) : ''; },
    parse: parse, choose: choose
  };
})();
