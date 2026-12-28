/* jh-brain-lists: his YouTube playlists in the link box of the Brain page (Khalid, 2026-12-28: "Add playlist to my YouTube extractor ...
   i can check in which playlist i want videos of extracted and you will extract them and add them to my brain"). Google's page opens in his
   own browser and gives a key that may look at YouTube for one hour; the Worker reads the playlists with it (brain-videos.js) and the app
   writes out the videos of the ticked ones, a few at a time. The plain functions stand in mobile/ui/src/lib/video.js too; a test compares them. */
(function (root, make) { var M = make(); if (typeof module === 'object' && module.exports) module.exports = M; else root.JHBrainLists = M; })(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  const LIST = /^(?:PL|UU|FL|OL)[A-Za-z0-9_-]{10,60}$/;
  // a playlist's own address; a video opened out of a playlist is that video
  function listIdOf(text) {
    const m = String(text || '').match(/(?:https?:\/\/)?(?:[a-z]+\.)?youtube\.com\/playlist\?\S*/i); if (!m) return '';
    try { const id = new URL(/^https?:/i.test(m[0]) ? m[0] : 'https://' + m[0]).searchParams.get('list') || ''; return LIST.test(id) ? id : ''; } catch (e) { return ''; }
  }
  function listLine(l) {
    const n = l.kept || l.n || 0, a = [n || l.kept === 0 ? n.toLocaleString('en-US') + (n === 1 ? ' video' : ' videos') : 'Not read yet'];
    if (l.privacy && l.privacy !== 'public') a.push(l.privacy);
    if (l.done) a.push(l.done.toLocaleString('en-US') + ' in your brain');
    if (l.on && l.left) a.push(l.left.toLocaleString('en-US') + ' to go');
    if (l.on && l.kept && !l.left) a.push('all done');
    if (l.failed) a.push(l.failed.toLocaleString('en-US') + ' can’t be read');
    return a.join(' · ') + (l.why && !l.kept ? '. ' + l.why : '');
  }
  // how long the ticked ones take: the app writes out about 25 videos an hour, with a rest between them
  function toGo(d, now) {
    const seen = d.lists.filter((l) => l.on).reduce((n, l) => n + (l.left || 0), 0); if (!seen) return '';
    if (d.pause > now) return `YouTube asked for a break. Your computer goes on by itself in ${Math.max(1, Math.round((d.pause - now) / 3600000))} h.`;
    const h = Math.ceil(seen / 25); return `${seen.toLocaleString('en-US')} ${seen === 1 ? 'video' : 'videos'} to go, about ${h === 1 ? 'an hour' : h + ' hours'} while JustHodl is open on your computer.`;
  }
  const SAYS = { done: 'In your brain', waiting: 'Waiting', later: 'Tried, again later', listen: 'No captions: listened to at the end', failed: 'Can’t be read', gone: 'Private or deleted on YouTube' };

  const BLOCKED = 'Did Google say access is blocked? Your own Google project only lets in the Gmail addresses on its list of test users. Add yours there once, then press Connect YouTube again.';
  const TESTERS = 'https://console.cloud.google.com/auth/audience?project=grok-458714';
  const SWITCH = 'https://console.cloud.google.com/apis/library/youtube.googleapis.com?project=grok-458714';
  // o: {el, call(method, query, body), reader, app, open(id), signed()}
  function start(win, o) {
    const d = win.document, S = { doc: null, open: '', items: null, say: '', off: false, sent: false, turn: 0 };
    const esc = (s) => String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'), can = !!(o.reader && o.reader.connect);
    const css = d.createElement('style');
    css.textContent = '#yt-box .l-top{display:flex;margin-bottom:7px;gap:10px;align-items:center;justify-content:space-between;flex-wrap:wrap}#yt-box .l-p{font-size:12.5px;line-height:1.5;color:var(--fg-2);margin:4px 0 8px}#yt-box .l-row{display:flex;gap:11px;align-items:center;padding:7px 2px;border-top:1px solid var(--border)}#yt-box .l-row input{flex:none;width:18px;height:18px;margin:0;padding:0;accent-color:var(--violet);cursor:pointer}#yt-box .l-row button.l-o{all:unset;cursor:pointer;flex:1;min-width:0}#yt-box .l-row button.l-o:focus-visible{outline:2px solid var(--violet);border-radius:4px}#yt-box .l-row b{display:block;font-size:13.5px;font-weight:600;color:var(--fg-1);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}#yt-box .l-row span{display:block;font-size:11.5px;color:var(--fg-3);line-height:1.4}#yt-box .l-in{margin:0 0 6px 31px;max-height:340px;overflow:auto;border-left:2px solid var(--border);padding-left:11px}#yt-box .l-in .l-row:first-child{border-top:0}#yt-box .l-in .l-row div{flex:1;min-width:0}#yt-box .l-x{flex:none}';
    d.head.appendChild(css);
    function draw() {
      const D = S.doc, L = (D && D.lists) || [], now = Date.now(), note = D ? toGo(D, now) : '', at = o.el.querySelector('.l-in'), top = at ? at.scrollTop : 0;
      let h = '<div class="l-top"><div class="y-h" style="margin:14px 0 2px">YOUR PLAYLISTS' + (L.length ? ' (' + L.length + ')' : '') + '</div>' + (D && D.at && can ? '<button class="btn ghost" data-l="connect">Update from YouTube</button>' : '') + '</div>';
      if (D && !D.at) h += '<p class="l-p">' + (can ? 'Connect YouTube to see your playlists here, private ones too. Google’s page opens in your own browser. JustHodl can only look, never change anything.' : 'Connect YouTube in the JustHodl app on your computer or your phone to see your playlists here. A link to a public or unlisted playlist works right away.') + '</p>' + (can ? '<button class="btn primary" data-l="connect">Connect YouTube</button>' : '');
      if (S.say) h += '<p class="l-p" role="status" style="color:var(--fg-1)">' + esc(S.say) + (S.off ? ' <button class="btn ghost" data-l="switch">Open Google’s switch</button>' : '') + '</p>';
      if (S.sent) h += '<p class="l-p">' + esc(BLOCKED) + ' <button class="btn ghost" data-l="testers">Open the list of test users</button></p>';
      if (note) h += '<p class="l-p">' + esc(note) + '</p>';
      h += L.map((l) => '<div class="l-row"><input type="checkbox" data-pick="' + esc(l.id) + '"' + (l.on ? ' checked' : '') + ' aria-label="Write out ' + esc(l.title || l.id) + '"><button class="l-o" data-list="' + esc(l.id) + '" aria-expanded="' + (S.open === l.id) + '"><b>' + esc(l.title || 'youtube.com/playlist') + '</b><span>' + esc(listLine(l)) + '</span></button>' + (l.src === 'link' ? '<button class="btn ghost l-x" data-drop="' + esc(l.id) + '" aria-label="Take this playlist off">Remove</button>' : '') + '</div>' + (S.open === l.id ? inside(l) : '')).join('');
      o.el.innerHTML = h; const box = o.el.querySelector('.l-in'); if (box) box.scrollTop = top;
    }
    function inside(l) {
      const I = S.items; if (!I) return '<div class="l-in"><p class="l-p">Opening</p></div>';
      if (!I.length) return '<div class="l-in"><p class="l-p">' + (l.kept === undefined ? (l.src === 'link' ? 'The app on your computer reads it next.' : 'Not read yet. Press Update from YouTube.') : 'No videos in it.') + '</p></div>';
      return '<div class="l-in">' + I.slice(0, 1000).map((v) => { const t = '<b>' + esc(v.title || 'A video that is not there any more') + '</b><span>' + esc([v.channel, v.published, v.seconds ? time(v.seconds) : '', SAYS[v.state] + (v.state === 'failed' && v.why ? ': ' + v.why : '')].filter(Boolean).join(' · ')) + '</span>'; return '<div class="l-row">' + (v.state === 'done' ? '<button class="l-o" data-video="' + esc(v.id) + '">' + t + '</button>' : '<div>' + t + '</div>') + '</div>'; }).join('') + '</div>';
    }
    const time = (s) => { const h = Math.floor(s / 3600), m = Math.floor(s % 3600 / 60), z = (n) => String(n).padStart(2, '0'); return h ? h + ':' + z(m) + ':' + z(s % 60) : m + ':' + z(s % 60); };
    let clock = null;
    async function read() { if (!o.signed()) return; const r = await o.call('GET', '?lists=1'); if (r.status === 200) { S.doc = r.doc; draw(); if (S.open) items(S.open); } clearTimeout(clock); clock = setTimeout(() => (d.hidden ? (clock = setTimeout(read, 60000)) : read()), 60000); }
    async function items(id) { const r = await o.call('GET', '?list=' + id); if (S.open !== id) return; if (r.status === 200) S.items = r.doc.items; else if (r.status === 404) S.items = []; draw(); }
    async function put(body) { const r = await o.call('PUT', '', body); if (r.status === 200 && r.doc && r.doc.lists) { S.doc = r.doc; S.say = ''; } else S.say = (r.doc && r.doc.error) || 'That did not go through. Try again in a moment.'; draw(); return r.status === 200; }
    async function connect() {
      // a second press starts over: Google's page may have been a dead end
      const turn = ++S.turn; S.off = false; S.sent = true; S.say = 'Google’s page is open in your browser. Say yes there and come back.'; draw();
      const r = await o.reader.connect((t) => { if (turn !== S.turn) return; S.sent = false; S.say = t; draw(); }).catch(() => null);
      if (turn !== S.turn) return; S.sent = !!(r && /^(no|late)$/.test(r.kind));
      S.off = !!(r && r.kind === 'off'); S.say = r && r.ok ? (r.lists ? 'Tick the playlists you want in your brain.' : 'There are no playlists on this YouTube account.') : (r && r.why) || 'That did not come through. Press Connect YouTube again.'; await read(); draw();
    }
    async function add(id) { const ok = await put({ addlist: id }); if (ok) { S.say = o.app ? 'Playlist added. The app reads it now.' : 'Playlist added. Your computer reads it when JustHodl is open there.'; draw(); if (o.reader && o.reader.look) o.reader.look(); } return ok; }
    o.el.addEventListener('change', (e) => { const id = e.target.dataset && e.target.dataset.pick; if (id) put({ pick: { id: id, on: e.target.checked } }).then((ok) => { if (ok && e.target.checked && o.reader && o.reader.look) o.reader.look(); }); });
    o.el.addEventListener('click', (e) => {
      const b = e.target.closest && e.target.closest('button'); if (!b) return;
      if (b.dataset.l === 'connect') connect(); else if (b.dataset.l === 'testers') win.open(TESTERS, '_blank', 'noopener'); else if (b.dataset.l === 'switch') win.open(SWITCH, '_blank', 'noopener'); else if (b.dataset.drop) put({ droplist: b.dataset.drop }); else if (b.dataset.video) o.open(b.dataset.video);
      else if (b.dataset.list) { const id = b.dataset.list; S.open = S.open === id ? '' : id; S.items = null; draw(); if (S.open) items(id); }
    });
    return { read: read, add: add, state: S };
  }
  return { listIdOf: listIdOf, listLine: listLine, toGo: toGo, SAYS: SAYS, BLOCKED: BLOCKED, TESTERS: TESTERS, start: start };
});
