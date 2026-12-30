/* playlist-reader: runs inside a page of YouTube that anyone may see, opened by the JustHodl app (Windows or phone) on this device's own
   connection. (Khalid, 2026-12-28: "Add playlist to my YouTube extractor", "Also add a whole channel", "i just type it the youtube channel
   name and my system keep extracting every video in that channel or playlist one by one until it does all of them".)
   A playlist's page: it scrolls like a person reading the list and keeps each video's address, title and length. A channel's page: which
   channel it is; its videos are the playlist of everything it put up. A search page: the channels or playlists with that name, for him to
   pick. It signs in nowhere and answers no "are you a robot" question.
   Use: run the file, then __jhList.look() until stage is not 'reading'. window.__jhListKnown: ids he has; the reading stops when it meets them. */
(function () {
  'use strict';
  if (window.__jhList) return;
  var here = new URLSearchParams(location.search), id = here.get('list') || '', since = Date.now(), grew = Date.now(), n = 0, seen = new Map(), MOST = 20000;
  function text(e) { return e ? (e.getAttribute('title') || e.textContent || '').replace(/\s+/g, ' ').trim() : ''; }
  function words(x) { return !x ? '' : typeof x === 'string' ? x : x.simpleText || x.content || (x.runs || []).map(function (q) { return q.text; }).join(''); }
  function secs(t) { return t.split(':').reduce(function (a, b) { return a * 60 + +b; }, 0); }
  // the length stands in a small piece of its own, on or beside the picture
  function long(row) { var t = /(?:^|\s)((?:\d+:)?\d{1,2}:\d\d)(?=\s|$)/, m = t.exec(row.textContent || ''); if (m) return m; var all = row.querySelectorAll('*'); for (var i = 0; i < all.length && i < 400; i++) if (!all[i].children.length && (m = /^\s*((?:\d+:)?\d{1,2}:\d\d)\s*$/.exec(all[i].textContent || ''))) return m; return null; }
  // every row links to its video with the playlist's own name in the address, however the row is drawn
  function take() {
    document.querySelectorAll('a[href*="/watch?"]').forEach(function (a) {
      if (a.__jhDone) return;
      var u; try { u = new URL(a.getAttribute('href'), location.href); } catch (e) { return; }
      var v = u.searchParams.get('v') || ''; if (u.searchParams.get('list') !== id || !/^[A-Za-z0-9_-]{11}$/.test(v)) return;
      var row = a.closest('ytd-playlist-video-renderer,ytm-playlist-video-renderer,yt-lockup-view-model,li') || a.parentElement, had = seen.get(v) || [v, '', '', 0];
      var name = text(row.querySelector('#video-title,h3 a,h3')) || (a.children.length ? '' : text(a)), by = text(row.querySelector('ytd-channel-name a,a[href^="/@"],a[href^="/channel/"]')), m = had[3] ? null : long(row);
      if (!had[1] && name) had[1] = name.slice(0, 300); if (!had[2] && by) had[2] = by.slice(0, 200); if (!had[3] && m) had[3] = secs(m[1]);
      if (row.querySelector('a[href*="/watch?"]')) { seen.set(v, had); if (had[1] && had[3]) a.__jhDone = true; }   // thousands of rows: a finished one is not read again
    });
  }
  function robot() { return /not a bot|unusual traffic/i.test(document.body ? document.body.innerText.slice(0, 3000) : '') || location.pathname.indexOf('/sorry') === 0 ? { stage: 'refused', kind: 'bot', why: 'YouTube asked this device to prove that it is not a robot. JustHodl does not answer that for you.' } : null; }
  function list() {
    take(); var now = Date.now(), says = (document.querySelector('ytd-alert-renderer,yt-alert-with-button-renderer,#alerts') || {}).textContent || '', known = window.__jhListKnown || [];
    if (seen.size > n) { n = seen.size; grew = now; }
    var bot = robot(); if (bot) return bot;
    if (!n && (/does not exist|private|unviewable/i.test(says) || now - since > 30000)) return { stage: 'refused', kind: 'shut', why: 'YouTube does not show this playlist to everyone. Set it to Unlisted or Public there, or connect YouTube.' };
    var all = 0, title = document.title.replace(/^\(\d+\)\s*/, '').replace(/\s+-\s+YouTube$/, ''), done = function (part) { return { stage: 'done', n: n, all: all, part: part, title: title, items: Array.from(seen.values()).slice(0, MOST) }; };
    // the page says how many there are: while some are still to come, a slow answer is waited for
    var m = /([\d.,]+)\s+videos/i.exec((document.querySelector('ytd-playlist-header-renderer,yt-page-header-renderer,ytd-playlist-sidebar-renderer') || {}).textContent || ''); all = m ? +m[1].replace(/\D/g, '') : 0;
    if (known.length && known.filter(function (k) { return seen.has(k); }).length >= Math.min(5, known.length)) return done(true);
    if (n && (now - grew > (window.__jhListQuick || (all > n ? 25000 : 8000)) || n >= MOST)) return done(false);
    window.scrollTo(0, document.documentElement.scrollHeight);
    return { stage: 'reading', n: n, all: all };
  }
  function channel() {
    var bot = robot(); if (bot) return bot;
    var d = ((window.ytInitialData || {}).metadata || {}).channelMetadataRenderer || {}, c = document.querySelector('link[rel="canonical"]'), at = d.externalId || (/\/channel\/(UC[\w-]{22})/.exec((c && c.href) || '') || [])[1] || (document.querySelector('meta[itemprop="identifier"]') || {}).content || '';
    if (/^UC[\w-]{22}$/.test(at)) return { stage: 'channel', id: at, title: d.title || (document.querySelector('meta[property="og:title"]') || {}).content || '' };
    if (/isn't available|404/i.test(document.title + (document.body ? document.body.innerText.slice(0, 400) : '')) || Date.now() - since > 30000) return { stage: 'refused', kind: 'gone', why: 'YouTube shows no channel at this address.' };
    return { stage: 'reading', n: 0 };
  }
  // what the search page itself was made from, whichever way it draws a row; the rows on the page where that is missing
  function search() {
    var bot = robot(); if (bot) return bot;
    var out = [], got = {}, put = function (x) { if (x.id && x.title && !got[x.id] && out.length < 12) { got[x.id] = 1; out.push(x); } };
    (function walk(x, deep) {
      if (!x || typeof x !== 'object' || deep > 40) return;
      if (Array.isArray(x)) { x.forEach(function (y) { walk(y, deep + 1); }); return; }
      var c = x.channelRenderer, p = x.playlistRenderer, l = x.lockupViewModel, a;
      if (c && c.channelId) { a = (((c.navigationEndpoint || {}).browseEndpoint) || {}).canonicalBaseUrl || ''; put({ id: c.channelId, title: words(c.title), by: a.replace(/^\//, ''), about: [words(c.subscriberCountText), words(c.videoCountText)].filter(function (t) { return t && t[0] !== '@'; }).join(' · ') }); }
      if (p && p.playlistId) put({ id: p.playlistId, title: words(p.title), by: words(p.shortBylineText || p.longBylineText), about: (p.videoCount || words(p.videoCountText)) + ' videos' });
      if (l && /PLAYLIST/.test(l.contentType || '') && /^PL/.test(l.contentId || '')) { a = (l.metadata || {}).lockupMetadataViewModel || {}; var rows = ((((a.metadata || {}).contentMetadataViewModel) || {}).metadataRows || []).map(function (r) { return (r.metadataParts || []).map(function (q) { return words(q.text); }).join(' · '); }), k = /"text":"([\d,.]+ videos?)"/.exec(JSON.stringify(l.contentImage || {})); put({ id: l.contentId, title: words(a.title), by: rows[0] || '', about: k ? k[1] : '' }); }
      Object.keys(x).forEach(function (y) { walk(x[y], deep + 1); });
    })(window.ytInitialData && (window.ytInitialData.contents || window.ytInitialData), 0);
    document.querySelectorAll('ytd-channel-renderer').forEach(function (r) { var a = r.querySelector('a[href^="/channel/UC"]'); if (a) put({ id: a.getAttribute('href').slice(9, 33), title: text(r.querySelector('#text,#channel-title')), by: '', about: text(r.querySelector('#metadata')) }); });
    if (out.length || Date.now() - since > (window.__jhListQuick || 12000)) return { stage: 'found', matches: out };
    return { stage: 'reading', n: 0 };
  }
  // the rows so far, in case the app is closed before the end
  window.__jhList = { sofar: function () { return JSON.stringify({ title: document.title.replace(/^\(\d+\)\s*/, '').replace(/\s+-\s+YouTube$/, ''), items: Array.from(seen.values()).slice(0, MOST) }); }, look: function () { return JSON.stringify(location.pathname === '/playlist' ? list() : location.pathname === '/results' ? search() : channel()); } };
})();
