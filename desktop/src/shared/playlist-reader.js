/* playlist-reader: runs inside the page of a YouTube playlist that anyone with its link may see, opened by the JustHodl Windows app on
   this device's own connection (Khalid, 2026-12-28: "Add playlist to my YouTube extractor"). It scrolls like a person reading the list
   and keeps each video's address, title and length. It signs in nowhere and answers no "are you a robot" question.
   Use: run the file, then __jhList.look() until stage is 'done' or 'refused'. */
(function () {
  'use strict';
  if (window.__jhList) return;
  var id = new URLSearchParams(location.search).get('list') || '', since = Date.now(), grew = Date.now(), n = 0, seen = new Map();
  function text(e) { return e ? (e.getAttribute('title') || e.textContent || '').replace(/\s+/g, ' ').trim() : ''; }
  function secs(t) { return t.split(':').reduce(function (a, b) { return a * 60 + +b; }, 0); }
  // every row links to its video with the playlist's own name in the address, however the row is drawn
  function take() {
    document.querySelectorAll('a[href*="/watch?"]').forEach(function (a) {
      var u; try { u = new URL(a.getAttribute('href'), location.href); } catch (e) { return; }
      var v = u.searchParams.get('v') || ''; if (u.searchParams.get('list') !== id || !/^[A-Za-z0-9_-]{11}$/.test(v)) return;
      var row = a.closest('ytd-playlist-video-renderer,ytm-playlist-video-renderer,yt-lockup-view-model,li') || a.parentElement, had = seen.get(v) || [v, '', '', 0];
      var name = text(row.querySelector('#video-title,h3 a,h3')) || (a.children.length ? '' : text(a)), by = text(row.querySelector('ytd-channel-name a,a[href^="/@"],a[href^="/channel/"]')), m = /(?:^|\s)((?:\d+:)?\d{1,2}:\d\d)(?=\s|$)/.exec(row.textContent || '');
      if (!had[1] && name) had[1] = name.slice(0, 300); if (!had[2] && by) had[2] = by.slice(0, 200); if (!had[3] && m) had[3] = secs(m[1]);
      if (row.querySelector('a[href*="/watch?"]')) seen.set(v, had);
    });
  }
  window.__jhList = {
    look: function () {
      take(); var now = Date.now(), says = (document.querySelector('ytd-alert-renderer,yt-alert-with-button-renderer,#alerts') || {}).textContent || '', body = document.body ? document.body.innerText.slice(0, 3000) : '';
      if (seen.size > n) { n = seen.size; grew = now; }
      window.scrollTo(0, document.documentElement.scrollHeight);
      var o = { stage: 'reading', n: n };
      if (/not a bot|unusual traffic/i.test(body)) o = { stage: 'refused', kind: 'bot', why: 'YouTube asked this device to prove that it is not a robot. JustHodl does not answer that for you.' };
      else if (!n && (/does not exist|private|unviewable/i.test(says) || now - since > 30000)) o = { stage: 'refused', kind: 'shut', why: 'YouTube does not show this playlist without a sign-in. Connect YouTube, or set the playlist to Unlisted there.' };
      else if (n && (now - grew > (window.__jhListQuick || 8000) || n >= 2000)) o = { stage: 'done', n: n, title: document.title.replace(/^\(\d+\)\s*/, '').replace(/\s+-\s+YouTube$/, ''), items: Array.from(seen.values()).slice(0, 2000) };
      return JSON.stringify(o);
    }
  };
})();
