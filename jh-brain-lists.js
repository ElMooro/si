/* jh-brain-lists: his YouTube playlists in the link box of the Brain page (Khalid, 2026-12-28: "Add playlist to my YouTube extractor ...
   i can check in which playlist i want videos of extracted and you will extract them and add them to my brain"), and whole
   channels by link or by name ("just type it the youtube channel name and my system keep extracting every video in that channel"). Google's page opens in his
   own browser and gives a key that may look at YouTube for one hour; the Worker reads the playlists with it (brain-videos.js) and the app
   writes out the videos of the ticked ones, a few at a time. The plain functions stand in mobile/ui/src/lib/video.js too; a test compares them. */
(function (root, make) { var M = make(); if (typeof module === 'object' && module.exports) module.exports = M; else root.JHBrainLists = M; })(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  const LIST = /^(?:PL|UU|FL|OL)[A-Za-z0-9_-]{10,60}$/;
  // a playlist's own address, or a channel's (its page, or @name typed alone); a video opened out of a playlist is that video
  function listIdOf(text) {
    const t = String(text || '').trim(); if (/^@[^\s/?#&<>"]{2,60}$/.test(t)) return t;
    const m = t.match(/(?:https?:\/\/)?(?:[a-z]+\.)?youtube\.com\/(?:playlist\?|channel\/|c\/|user\/|@)\S*/i); if (!m) return '';
    try {
      const u = new URL(/^https?:/i.test(m[0]) ? m[0] : 'https://' + m[0]), p = u.pathname.split('/').filter(Boolean).map(decodeURIComponent), l = u.searchParams.get('list') || '';
      if (p[0] === 'playlist') return LIST.test(l) ? l : '';
      if (p[0] === 'channel') return /^UC[A-Za-z0-9_-]{22}$/.test(p[1] || '') ? p[1] : '';
      const id = p[0][0] === '@' ? p[0] : p[1] ? p[0].toLowerCase() + '/' + p[1] : ''; return /^(?:@|c\/|user\/)[^\s/?#&<>"]{1,100}$/.test(id) ? id : '';
    } catch (e) { return ''; }
  }
  // a video opened out of a playlist: the video is taken, and the playlist it stands in is offered
  function aroundOf(text) { const m = /[?&]list=((?:PL|FL|OL)[A-Za-z0-9_-]{11,60})(?=&|#|\s|$)/.exec(String(text || '')); return m && !listIdOf(text) ? m[1] : ''; }
  // the page with all playlists of a channel: each of them can be taken, or all at once
  const shelfOf = (text) => { const m = /youtube\.com\/(@[^\s/?#&<>"]{2,60}|channel\/UC[A-Za-z0-9_-]{22}|(?:c|user)\/[^\s/?#&<>"]{1,60})\/playlists\b/i.exec(String(text || '')); if (!m) return ''; try { return decodeURIComponent(m[1]) + '/playlists'; } catch (e) { return ''; } };
  // words that are no address: the name of a channel or a playlist, to be looked up
  const nameOf = (text) => { const t = String(text || '').replace(/\s+/g, ' ').trim(); return t.length < 2 || t.length > 100 || /:\/\/|youtu\.?be|^www\.|\.[a-z]{2,}\//i.test(t) && !/\s/.test(t) ? '' : t; };
  function listLine(l) {
    const n = l.kept || l.n || 0, a = [n || l.kept === 0 ? n.toLocaleString('en-US') + (n === 1 ? ' video' : ' videos') : 'Not read yet'];
    if (l.channel) a.unshift('Channel');
    if (l.privacy && l.privacy !== 'public') a.push(l.privacy);
    if (l.done) a.push(l.done.toLocaleString('en-US') + ' in your brain');
    if (l.on && l.left) a.push(l.left.toLocaleString('en-US') + ' to go');
    if (!l.on && l.left && l.done) a.push('stopped with ' + l.left.toLocaleString('en-US') + ' left');
    if (l.on && l.kept && !l.left) a.push('all done');
    if (l.failed) a.push(l.failed.toLocaleString('en-US') + ' can’t be read');
    return a.join(' · ');
  }
  // a single link that waits: why, and when it is tried again (0: not again)
  function waits(q, now, next) {
    if (!q.why) return next; if (q.next === undefined || q.kind === 'silent') return q.why; if (!q.next) return q.why + ' It is not tried again by itself.';
    return q.why + (q.next <= now ? ' It is tried again now, as soon as JustHodl is open.' : ` Next try after ${new Date(q.next).toLocaleString('en-US', { timeZone: 'America/Chicago', ...(q.next - now > 16 * 3600000 ? { weekday: 'short' } : {}), hour: 'numeric', minute: '2-digit' })} Central.`);
  }
  // how long the ticked ones take: as fast as his devices go now (the store says so: every), with a little for what goes wrong; and which of his devices is at it
  function toGo(d, now) {
    const left = d.lists.filter((l) => l.on).reduce((n, l) => n + (l.left || 0), 0), by = d.seen || {};
    if (!left) return '';
    if (d.pause > now) return `YouTube asked for a break. JustHodl goes on by itself in ${Math.max(1, Math.round((d.pause - now) / 3600000))} h.`;
    const h = Math.ceil(left / (d.every > 0 ? 3.3e6 / d.every : 35));
    return `${left.toLocaleString('en-US')} ${left === 1 ? 'video' : 'videos'} to go, about ${h === 1 ? 'an hour' : h < 48 ? h + ' hours' : Math.ceil(h / 24) + ' days'} with JustHodl open on your ${by.phone ? 'computer or phone' : 'computer'}. Untick one to stop it.`;
  }
  // a link to a list that can never be read, and what to do about it; '' for every other text
  function odd(text) {
    const m = /youtu\.?be\S*?[?&]list=([A-Za-z0-9_-]+)/i.exec(String(text || '')), l = m ? m[1] : '', alone = /\/playlist\?/i.test(String(text || ''));
    if (/youtube\.com\/feed\/(?:playlists|library|you)/i.test(String(text || ''))) return 'This page is private: YouTube shows it only to you. Set the playlists you want to Public or Unlisted, then paste each one’s link, or the Playlists page of your own channel (youtube.com/@yourname/playlists) to take them all at once.'; if (!l) return '';
    if (/^(?:PL|UU|FL|OL)/.test(l) && l.length < 13) return 'This link is cut short. On YouTube press Share, then Copy link, and paste it again.';
    if (!alone) return ''; if (/^(?:WL|LL)$/.test(l)) return 'YouTube shows this list only to you. Put its videos in a playlist of your own, set it to Unlisted, and paste that link.';
    return /^RD/.test(l) ? 'This is a mix YouTube makes up as you watch, not a playlist. Paste the link of a playlist or a channel.' : '';
  }
  // where one of his lists stands right now, in a sentence, and whether it waits for him -> [words, needs him]
  function stand(l, d, now) {
    const by = d.seen || {}, when = (t) => new Date(t).toLocaleString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) + ' Central', last = [['laptop', by.laptop], ['phone', by.phone]].filter((x) => x[1]).sort((a, b) => b[1].at - a[1].at)[0], up = last && now - last[1].at < 10 * 60000, did = (last && last[1].did) || '';
    if (!l.on) return ['', false];
    const shut = !last ? 'Waits for you: open JustHodl on your computer or phone.' : last[0] === 'phone' && /^\w+ net/.test(did) ? `Waits for you: your phone could not reach YouTube, ${when(last[1].at)}. Open JustHodl there again or on your computer.` : `Waits for you: JustHodl is closed or your ${last[0]} sleeps, last open ${when(last[1].at)}. It goes on by itself as soon as you open it.`;
    if (!l.kept) {
      if (l.why) return l.next ? [`${l.why} It is tried again by itself ${l.next <= now ? 'now' : 'at ' + when(l.next)}.`, false] : [`${l.why} It is not tried again by itself.`, true];
      return l.kept === 0 ? ['', false] : up ? [`Your ${last[0]} reads the list now. Its name and number of videos show here in a moment.`, false] : [shut, true];
    }
    if (l.why && l.tried > l.at) return [`Not checked since ${when(l.at)}: ${l.why} What is saved stays in your brain.`, /^(?:shut|gone)$/.test(l.kind || '')];
    if (!l.left || d.pause > now) return ['', false]; if (!up) return [shut, true]; if (last[0] === 'phone' && /^wifi/.test(did)) return ['Waits for you: your phone saves lists on Wi-Fi only.', true];
    if ((l.reading || []).length) return [`Reading now: ${l.reading.map((t) => '“' + t + '”').join(', ')}.`, false];
    const m = Math.round((now - Math.max((l.last && l.last.at) || 0, l.at || 0)) / 60000); return m > 25 ? [`Nothing was saved for ${m < 120 ? m + ' minutes' : Math.round(m / 60) + ' hours'}. JustHodl looks again every few minutes by itself.`, false] : ['The next video opens in a moment.', false];
  }
  // the daily look through his lists: when it was, what was new, and what is still to come -> [sentence, needs him]
  function daily(d, now) {
    const y = d && d.daily; if (!y) return ['', false];
    const when = (t) => new Date(t).toLocaleString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) + ' Central', lists = (n) => n + (n === 1 ? ' playlist or channel' : ' playlists and channels'), fresh = (y.news || []).filter((x) => now - x.at < 86400000).length;
    const a = [`JustHodl looks through your ${lists(y.n)} for new videos once a day by itself.`];
    if (y.at) a.push(`Last check: ${when(y.at)}, ${fresh ? fresh + (fresh === 1 ? ' new video' : ' new videos') : 'nothing new'} in 24 hours.`);
    if (y.waiting) a.push(`${y.waiting} still to check today, while JustHodl is open.`); else if (y.next) a.push(`Next check after ${when(y.next)}.`);
    if (y.home !== undefined) a.push('New public playlists of your own channel join by themselves.');
    if (y.shut) a.push(`${y.shut} can’t be checked any more, see below.`);
    return [a.join(' '), y.shut > 0];
  }
  // what did not work, in a few words: "7 tried, again later: It came in another language."
  function trouble(l) {
    const n = (l.whys || []).map((w) => w[1].toLocaleString('en-US') + '× ' + w[0].replace(/\.$/, '')), out = [];
    if (l.said > l.kept) out.push(`YouTube counts ${l.said.toLocaleString('en-US')} videos and shows ${l.kept.toLocaleString('en-US')}; the others are usually private or deleted`);
    if (n.length) out.push('Did not work: ' + n.join('; ')); if (l.listen) out.push(l.listen.toLocaleString('en-US') + ' without captions, listened to on your computer at the end');
    return out.length ? out.join('. ') + '.' : '';
  }
  // the newest one that is in, so that he sees it move
  function newest(l, now) { const m = l.last ? Math.round((now - l.last.at) / 60000) : 0; return !l.last ? '' : `Last saved ${m < 2 ? 'just now' : m < 60 ? m + ' minutes ago' : m < 120 ? 'an hour ago' : m < 2880 ? Math.round(m / 60) + ' hours ago' : Math.round(m / 1440) + ' days ago'}: “${l.last.title}”${l.day ? `. ${l.day} in the last 24 hours` : ''}`; }
  const SAYS = { reading: 'Reading now', done: 'In your brain', waiting: 'Waiting', later: 'Tried, again later', listen: 'No captions: listened to at the end', failed: 'Can’t be read', gone: 'Private or deleted on YouTube' };

  const BLOCKED = 'Did Google say access is blocked? Your own Google project only lets in the Gmail addresses on its list of test users. Add yours there once, then press Connect YouTube again.';
  const TESTERS = 'https://console.cloud.google.com/auth/audience?project=grok-458714';
  const SWITCH = 'https://console.cloud.google.com/apis/library/youtube.googleapis.com?project=grok-458714';
  // o: {el, call(method, query, body), reader, app, open(id), signed()}
  function start(win, o) {
    const d = win.document, S = { doc: null, open: '', items: null, more: 0, find: null, around: '', say: '', off: false, sent: false, turn: 0 };
    const esc = (s) => String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'), can = !!(o.reader && o.reader.connect);
    const css = d.createElement('style');
    css.textContent = '@media(max-width:560px){#yt-box .l-row:has([data-retry]){flex-wrap:wrap}#yt-box .l-row:has([data-retry]) button.l-o{min-width:calc(100% - 34px)}}#yt-box .l-row span.l-now{color:var(--fg-2);margin-top:2px}#yt-box .l-row span.l-you{color:var(--amber,#f5a524);font-weight:600}#yt-box .l-bar{display:flex;height:5px;border-radius:3px;overflow:hidden;background:var(--border);margin:6px 0 4px}#yt-box .l-bar i{display:block;background:var(--violet)}#yt-box .l-bar i.no{background:var(--fg-3)}#yt-box .l-top{display:flex;margin-bottom:7px;gap:10px;align-items:center;justify-content:space-between;flex-wrap:wrap}#yt-box .l-p{font-size:12.5px;line-height:1.5;color:var(--fg-2);margin:4px 0 8px}#yt-box .l-row{display:flex;gap:11px;align-items:center;padding:7px 2px;border-top:1px solid var(--border)}#yt-box .l-row input{flex:none;width:18px;height:18px;margin:0;padding:0;accent-color:var(--violet);cursor:pointer}#yt-box .l-row button.l-o{all:unset;cursor:pointer;flex:1;min-width:0}#yt-box .l-row button.l-o:focus-visible{outline:2px solid var(--violet);border-radius:4px}#yt-box .l-row b{display:block;font-size:13.5px;font-weight:600;color:var(--fg-1);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}#yt-box .l-row span{display:block;font-size:11.5px;color:var(--fg-3);line-height:1.4}#yt-box .l-in{margin:0 0 6px 31px;max-height:340px;overflow:auto;border-left:2px solid var(--border);padding-left:11px}#yt-box .l-in .l-row:first-child{border-top:0}#yt-box .l-in .l-row div{flex:1;min-width:0}#yt-box .l-x{flex:none}';
    d.head.appendChild(css);
    function draw() {
      const D = S.doc, F = S.find, L = (D && D.lists) || [], now = Date.now(), old = !!(o.reader && !o.reader.find), note = !D ? '' : old && L.some((l) => l.on && !l.kept) ? 'This computer runs an older JustHodl that can’t read channels yet. Version 2.0.380 or newer can. It is fetched in the background and goes in when you close and open the app; then the list is read by itself.' : toGo(D, now), at = o.el.querySelector('.l-in'), top = at ? at.scrollTop : 0;
      let h = S.around ? '<div class="l-row" style="margin-top:12px"><div style="flex:1"><b>This video stands in a playlist</b><span>Only the video was taken.</span></div><button class="btn primary l-x" data-l="around">Take the whole playlist</button><button class="btn ghost l-x" data-l="not">No</button></div>' : '';
      // the name he typed: what YouTube's own search shows for it, to pick from
      if (F) h += '<div class="l-top"><div class="y-h" style="margin:14px 0 2px">' + (F.matches && F.matches.length ? 'WHICH ONE?' : 'LOOKING IT UP') + '</div><button class="btn ghost" data-l="close">Close</button></div>' + (F.matches && F.matches.length ? '' : '<p class="l-p" role="status">' + esc(F.say) + '</p>') +
        ((F.matches || []).length > 1 && shelf(F.q) ? '<div class="l-row"><div style="flex:1"><b>All ' + F.matches.length + ' playlists of this channel</b><span>Each video is saved once, also when it stands in several.</span></div><button class="btn primary l-x" data-l="every">Take all</button></div>' : '') + (F.matches || []).map((m, i) => '<div class="l-row"><button class="l-o" data-match="' + i + '"><b>' + esc(m.title) + '</b><span>' + esc([/^UC/.test(m.id) ? 'Channel' : 'Playlist', m.by, m.about].filter(Boolean).join(' · ')) + '</span></button><button class="btn primary l-x" data-match="' + i + '" aria-label="Take every video of ' + esc(m.title) + '">Take it</button></div>').join('');
      if (S.say) h += '<p class="l-p" role="status" style="color:var(--fg-1)">' + esc(S.say) + (S.off ? ' <button class="btn ghost" data-l="switch">Open Google’s switch</button>' : '') + '</p>';
      if (L.length) h += '<div class="l-top"><div class="y-h" style="margin:14px 0 2px">CHANNELS AND PLAYLISTS (' + L.length + ')</div>' + (D.at && can ? '<button class="btn ghost" data-l="connect">Update from YouTube</button>' : '') + '</div>';
      if (note) h += '<p class="l-p">' + esc(note) + '</p>';
      // the daily look: when it was and what it found, each new video with the list it came from
      const look = daily(D, now), news = (D && D.daily && D.daily.news) || [];
      if (look[0]) h += '<div data-daily><p class="l-p"' + (look[1] ? ' style="color:var(--amber,#f5a524)"' : '') + '>' + esc(look[0]) + '</p>' + (D.daily.waiting ? '' : '<button class="btn ghost" data-l="check">Check now</button>') + (news.length ? '<details' + (S.news ? ' open' : '') + '><summary class="l-p" style="cursor:pointer">New in the last 7 days (' + news.length + ')</summary>' + news.map((x) => '<div class="l-row"><div style="flex:1;min-width:0"><b>' + esc(x.title) + '</b><span>' + esc([x.list, x.done ? SAYS.done : 'Waiting'].filter(Boolean).join(' · ')) + '</span></div></div>').join('') + '</details>' : '') + '</div>';
      if (L.some((l) => l.on && l.left)) h += '<label class="l-p" style="display:flex;gap:9px;align-items:center;cursor:pointer"><input type="checkbox" data-awake' + (D.awake ? ' checked' : '') + ' style="width:16px;height:16px;margin:0;accent-color:var(--violet)">Keep the laptop awake until the list is done. Only while it is plugged in and its lid is open.</label>';
      h += L.map((l) => '<div class="l-row"><input type="checkbox" data-pick="' + esc(l.id) + '"' + (l.on ? ' checked' : '') + ' aria-label="Write out ' + esc(l.title || l.id) + '"><button class="l-o" data-list="' + esc(l.id) + '" aria-expanded="' + (S.open === l.id) + '"><b>' + esc(l.title || (l.channel ? 'YouTube channel' : 'Playlist')) + '</b><span>' + esc(listLine(l)) + '</span>' + state(l, now) + (l.kept ? '<i class="l-bar" role="progressbar" aria-valuemin="0" aria-valuemax="' + l.kept + '" aria-valuenow="' + (l.done || 0) + '"><i style="width:' + Math.round(1000 * (l.done || 0) / l.kept) / 10 + '%"></i><i class="no" style="width:' + Math.round(1000 * (l.failed || 0) / l.kept) / 10 + '%"></i></i>' : '') + (l.last ? '<span>' + esc(newest(l, now)) + '</span>' : '') + (trouble(l) ? '<span>' + esc(trouble(l)) + '</span>' : '') + '</button>' + ((l.whys || []).length || l.why && !l.kept ? '<button class="btn ghost l-x" data-retry="' + esc(l.id) + '" title="Try the ones that did not work again now">Try again</button>' : '') + (l.src === 'link' ? '<button class="btn ghost l-x" data-drop="' + esc(l.id) + '" aria-label="Take it off this list">Remove</button>' : '') + '</div>' + (S.open === l.id ? inside(l) : '')).join('');
      if (D && !D.at && can) h += '<div class="l-row" style="margin-top:10px"><div style="flex:1"><span>Only for your private playlists: connect YouTube. JustHodl can look there, never change anything.</span></div><button class="btn ghost l-x" data-l="connect">Connect YouTube</button></div>';
      if (S.sent) h += '<p class="l-p">' + esc(BLOCKED) + ' <button class="btn ghost" data-l="testers">Open the list of test users</button></p>';
      o.el.innerHTML = h; const box = o.el.querySelector('.l-in'); if (box) box.scrollTop = top;
    }
    // what it does right now; in the warning colour when it waits for him
    const state = (l, now) => { const s = stand(l, S.doc, now); return s[0] ? '<span class="l-now' + (s[1] ? ' l-you' : '') + '"' + (s[1] ? ' role="alert"' : '') + '>' + esc(s[0]) + '</span>' : ''; };
    function inside(l) {
      const I = S.items; if (!I) return '<div class="l-in"><p class="l-p">Opening</p></div>';
      if (!I.length) return '<div class="l-in"><p class="l-p">' + (l.kept === undefined ? (l.src === 'link' ? 'The app on your computer reads it next.' : 'Not read yet. Press Update from YouTube.') : 'No videos in it.') + '</p></div>';
      return '<div class="l-in">' + I.slice().sort((x, y) => up(y) - up(x)).map((v) => { const t = '<b>' + esc(v.title || 'A video that is not there any more') + '</b><span>' + esc([v.channel, v.published, v.seconds ? time(v.seconds) : '', SAYS[v.state] + ((v.state === 'failed' || v.state === 'later') && v.why ? ': ' + v.why : '')].filter(Boolean).join(' · ')) + '</span>'; return '<div class="l-row">' + (v.state === 'done' ? '<button class="l-o" data-video="' + esc(v.id) + '">' + t + '</button>' : '<div>' + t + '</div>') + '</div>'; }).join('') + (S.more > I.length ? '<button class="btn ghost" data-l="more" style="margin:8px 0">Show more, ' + (S.more - I.length).toLocaleString('en-US') + ' left</button>' : '') + '</div>';
    }
    const up = (v) => (v.state === 'reading' ? 2 : v.state === 'failed' || v.state === 'later' ? 1 : 0);                    // what did not work stands first
    const time = (s) => { const h = Math.floor(s / 3600), m = Math.floor(s % 3600 / 60), z = (n) => String(n).padStart(2, '0'); return h ? h + ':' + z(m) + ':' + z(s % 60) : m + ':' + z(s % 60); };
    let clock = null;
    async function read() { if (!o.signed()) return; const r = await o.call('GET', '?lists=1'); if (r.status === 200) { S.doc = r.doc; draw(); if (S.open) items(S.open); } clearTimeout(clock); clock = setTimeout(() => (d.hidden ? (clock = setTimeout(read, 60000)) : read()), 60000); }
    async function items(id, from) { const r = await o.call('GET', '?list=' + encodeURIComponent(id) + (from ? '&from=' + from : '')); if (S.open !== id) return; if (r.status === 200) { const in_ = new Set(r.doc.items.map((x) => x.id)), old = (S.items || []).filter((x) => !in_.has(x.id)); S.items = from ? old.concat(r.doc.items) : r.doc.items.length < 1000 ? r.doc.items : r.doc.items.concat(old); S.more = r.doc.n; } else if (r.status === 404) S.items = []; draw(); }
    async function put(body) { const r = await o.call('PUT', '', body); if (r.status === 200 && r.doc && r.doc.lists) { S.doc = r.doc; S.say = ''; } else S.say = (r.doc && r.doc.error) || 'That did not go through. Try again in a moment.'; draw(); return r.status === 200; }
    async function connect() {
      // a second press starts over: Google's page may have been a dead end
      const turn = ++S.turn; S.off = false; S.sent = true; S.say = 'Google’s page is open in your browser. Say yes there and come back.'; draw();
      const r = await o.reader.connect((t) => { if (turn !== S.turn) return; S.sent = false; S.say = t; draw(); }).catch(() => null);
      if (turn !== S.turn) return; S.sent = !!(r && /^(no|late)$/.test(r.kind));
      S.off = !!(r && r.kind === 'off'); S.say = r && r.ok ? (r.lists ? 'Tick the playlists you want in your brain.' : 'There are no playlists on this YouTube account.') : (r && r.why) || 'That did not come through. Press Connect YouTube again.'; await read(); draw();
    }
    const shelf = (q) => /\/playlists$/.test(q || '');
    async function every(all) { for (const m of all) if (!await put({ addlist: m.id, title: m.title })) return; S.say = all.length + ' playlists added. They go into your brain one video at a time, each video once.'; draw(); nudge(); }
    const nudge = () => { if (o.reader && o.reader.look) o.reader.look(); };
    async function add(id, title) { const ch = !LIST.test(id) || /^UU/.test(id), ok = await put({ addlist: id, title: title || '', ...(ch ? { channel: true } : {}) }); if (ok) { S.say = (ch ? 'Channel' : 'Playlist') + ' added, newest video first. ' + (o.app ? 'The app reads its list now.' : 'It is read when JustHodl is open on your computer or phone.'); draw(); nudge(); soon(id); } return ok; }
    // its name and how many videos it has, the moment they are known
    async function soon(id) { for (let i = 0; i < 24; i++) { await new Promise((ok) => setTimeout(ok, 5000)); await read(); const l = ((S.doc && S.doc.lists) || []).find((x) => x.id === id) || ((S.doc && S.doc.lists) || []).slice(-1)[0]; if (!l) return; if (l.kept || l.why) { S.say = l.kept ? '“' + (l.title || 'The playlist') + '” has ' + l.kept.toLocaleString('en-US') + (l.kept === 1 ? ' video.' : ' videos.') + ' They go into your brain one by one.' : ''; return draw(); } } }
    // the name is looked up on this computer, or by the device of his that is awake
    async function find(q) {
      const F = S.find = { q: q, say: 'Looking on YouTube for “' + q + '”', matches: null }; S.say = ''; draw(); const mine = () => S.find === F, none = shelf(q) ? 'YouTube shows no public playlists on this channel. Set the ones you want to Public first.' : 'YouTube shows no channel or public playlist with this name. Try it as it is written on YouTube, or paste its link.';
      if (o.reader && o.reader.find) { const r = await o.reader.find(q).catch(() => null); if (!mine()) return; F.matches = (r && r.matches) || []; F.say = F.matches.length ? '' : (r && r.why) || none; return draw(); }
      const p = await o.call('PUT', '', { find: q }); if (!mine()) return; if (p.status !== 200) { F.say = 'That did not go through. Try again in a moment.'; return draw(); }
      F.say = 'Your computer or phone looks “' + q + '” up when JustHodl is open there. Its link works right away.'; draw();
      for (let i = 0; i < 120 && mine(); i++) { await new Promise((ok) => setTimeout(ok, i < 12 ? 5000 : 20000)); if (d.hidden) continue; const r = await o.call('GET', '?find=1'); if (!mine()) return; if (r.status === 200 && r.doc.q === q && r.doc.at) { F.matches = r.doc.matches; F.say = F.matches.length ? '' : r.doc.why || none; return draw(); } }
    }
    o.el.addEventListener('toggle', (e) => { if (e.target.closest && e.target.closest('[data-daily]')) S.news = e.target.open; }, true);
    o.el.addEventListener('change', (e) => { if (e.target.dataset && 'awake' in e.target.dataset) { const on = e.target.checked; S.doc.awake = on; o.call('PUT', '', { awake: on }).then((r) => { if (r.status !== 200) { S.doc.awake = !on; S.say = 'That did not go through. Try again in a moment.'; } draw(); nudge(); }); return; } const id = e.target.dataset && e.target.dataset.pick; if (id) put({ pick: { id: id, on: e.target.checked } }).then((ok) => { if (ok && e.target.checked) nudge(); }); });
    o.el.addEventListener('click', (e) => {
      const b = e.target.closest && e.target.closest('button'); if (!b) return;
      if (b.dataset.match) { const m = S.find.matches[+b.dataset.match]; S.find = null; add(m.id, m.title); } else if (b.dataset.l === 'every') { const all = S.find.matches; S.find = null; every(all); } else if (b.dataset.l === 'around') { const p = S.around; S.around = ''; add(p); } else if (b.dataset.l === 'check') put({ scan: true }).then((ok) => { if (ok) nudge(); }); else if (b.dataset.l === 'not') { S.around = ''; draw(); } else if (b.dataset.l === 'close') { S.find = null; draw(); } else if (b.dataset.l === 'more') items(S.open, S.items.length); else if (b.dataset.l === 'connect') connect(); else if (b.dataset.l === 'testers') win.open(TESTERS, '_blank', 'noopener'); else if (b.dataset.l === 'switch') win.open(SWITCH, '_blank', 'noopener'); else if (b.dataset.retry) put({ retry: b.dataset.retry }).then((ok) => { if (ok) { S.say = 'It is tried again now.'; draw(); nudge(); } }); else if (b.dataset.drop) put({ droplist: b.dataset.drop }); else if (b.dataset.video) o.open(b.dataset.video);
      else if (b.dataset.list) { const id = b.dataset.list; S.open = S.open === id ? '' : id; S.items = null; draw(); if (S.open) items(id); }
    });
    return { read: read, add: add, find: find, state: S, around: (p) => { S.around = p && !((S.doc && S.doc.lists) || []).some((l) => l.id === p && l.on) ? p : ''; draw(); } };
  }
  return { listIdOf: listIdOf, nameOf: nameOf, waits: waits, aroundOf: aroundOf, listLine: listLine, toGo: toGo, odd: odd, shelfOf: shelfOf, stand: stand, daily: daily, trouble: trouble, newest: newest, SAYS: SAYS, BLOCKED: BLOCKED, TESTERS: TESTERS, start: start };
});
