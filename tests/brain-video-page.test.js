// The link box of the Brain page (jh-brain-video.js), Khalid 2026-12-27. The whole way of a link is pressed in desktop/e2e/brain-video.e2e.cjs.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path');
const R = path.join(__dirname, '..'), V = require('../jh-brain-video.js'), page = fs.readFileSync(path.join(R, 'brain.html'), 'utf8');
test('every shape of a YouTube link gives its video, and nothing else does', () => {
  for (const l of ['https://www.youtube.com/watch?v=abcdefghi_1', ' youtube.com/watch?app=desktop&v=abcdefghi_1&t=9s', 'https://youtu.be/abcdefghi_1?si=x', 'https://m.youtube.com/shorts/abcdefghi_1', 'https://www.youtube.com/live/abcdefghi_1?feature=share', 'https://music.youtube.com/watch?v=abcdefghi_1', 'https://www.youtube-nocookie.com/embed/abcdefghi_1']) assert.equal(V.idOf(l), 'abcdefghi_1', l);
  for (const l of ['', 'gold', 'abcdefghi_1', 'https://youtube.com/@someone', 'https://notyoutube.com.evil.test/watch?v=abcdefghi_1', 'https://vimeo.com/123', 'https://www.youtube.com/watch?v=short', 'https://www.youtube.com/playlist?list=PL1']) assert.equal(V.idOf(l), '', l);
});
test('the phone app reads links by the same rule', async () => { const P = await import('../mobile/ui/src/lib/video.js'); for (const l of ['https://youtu.be/abcdefghi_1', 'youtube.com/shorts/abcdefghi_1', 'https://evil.test/watch?v=abcdefghi_1']) assert.equal(P.idOf(l), V.idOf(l)); });
test('listening says how far it is and what it fetches', () => {
  assert.match(V.step({ stage: 'listening', heard: 600, length: 3600, speed: 1.5, writer: { stage: 'fetching', got: 34e6, size: 80e6 } }), /10:00 of 1:00:00, about 33 minutes left\. It is fetching its free speech model first, once: 34 of 80 MB\./);
});
test('the copied text names its source and can carry the times', () => {
  const d = { video: { id: 'abcdefghi_1', title: 'T', channel: 'C', published: '2026-12-01' }, lines: [[0, 'one'], [65000, 'two']] };
  assert.equal(V.copyText(d), 'T\nC, Dec 1, 2026\nhttps://www.youtube.com/watch?v=abcdefghi_1\n\none\ntwo'); assert.match(V.copyText(d, true), /\[1:05\] two$/);
});
test('the page carries the box, and a video is no kind of note he picks by hand', () => {
  assert.ok(page.includes('id="yt-box"') && page.includes('/jh-brain-video.js?v=') && page.indexOf('src="/auth.js') < page.indexOf('/jh-brain-video.js'));
  assert.match(page, /CATS\.filter\(c=>c\.id!=='video'\)/);
});

test('the check is told in words: whole or not, how much the second listener heard the same, what is marked', async () => {
  const P = await import('../mobile/ui/src/lib/video.js'), v = (check) => ({ check });
  assert.match(V.checked(v()).text, /Not checked yet/);
  const c = V.checked(v({ level: 2, share: 1, agree: 0.986, doubts: 12, gaps: [], twice: [] })); assert.equal(c.text, 'The text covers the whole video. A second listener heard 98.6% of the words the same and something else in 12 places, marked below. Your AI leaves those sentences out.'); assert.equal(P.checked(v({ level: 2, share: 1, agree: 0.986, doubts: 12 })), c.text);
  const g = V.checked(v({ level: 1, share: 0.8, doubts: 0, gaps: [{ from: 60000, to: 180000, heard: 90 }], twice: [{ at: 5000, words: 9 }] })); assert.match(g.text, /covers 80% of the video\. The numbers are not compared/); assert.deepEqual(g.gaps, ['No words from 1:00 to 3:00, though something is said there', '9 words stand there twice at 0:05']);
  assert.match(V.checked(v({ level: 2, share: 1, agree: 0.2, doubts: 0 })).text, /only 20% of the words/);
  const l = 'a 40 billion b', d = { from: 2, to: 12, said: '40 billion' }; for (const f of [V.pieces, P.pieces]) { assert.deepEqual(f(l, [d]).map((x) => x.t), ['a ', '40 billion', ' b']); assert.deepEqual(f(l, [{ ...d, said: 'other' }]).map((x) => x.t), [l]); }
});

test('what the computer is doing about a check, the same on the page and the phone; an old state says nothing', async () => {
  const P = await import('../mobile/ui/src/lib/video.js'), vs = [{ id: 'a', title: 'T' }], w = (o) => ({ id: 'a', at: 1e12, ...o });
  for (const [o, re] of [[{ stage: 'fetching', got: 1.2e8, size: 6.8e8 }, /120 of 680 MB. Then it checks “T”/], [{ stage: 'listening', heard: 750, length: 2007 }, /comparing “T” with its sound: 12:30 of 33:27/], [{ stage: 'waiting', why: 'here' }, /the computer is in use\. It goes on once nobody has touched it/], [{ stage: 'waiting', why: 'memory' }, /too little free memory/], [{ stage: 'waiting', why: 'assistant' }, /assistant is answering first/]]) { const t = V.doing(w(o), vs, 1e12 + 60000); assert.match(t, re); assert.equal(P.doing(w(o), vs, 1e12 + 60000), t); }
  assert.equal(V.doing(w({ stage: 'listening' }), vs, 1e12 + 26 * 60000), ''); assert.equal(V.doing(null, vs, 1), '');
});

test('no name in the link box is given twice, so the box is free again after each video', () => {
  const s = require('fs').readFileSync(require('path').join(__dirname, '..', 'jh-brain-video.js'), 'utf8');
  const fns = [...s.matchAll(/^    (?:async )?function (\w+)\(/gm)].map((x) => x[1]);
  for (const f of fns) assert.doesNotMatch(s, new RegExp('(?:var |, )' + f + ' = (?:async )?function'), f + ' is replaced by another function');
});

test('playlists: an address, the line under a name and the time to go read the same on the page and the phone', async () => {
  const A = require('../jh-brain-lists.js'), B = await import('../mobile/ui/src/lib/video.js'), id = 'PLabcdefghij123wxyz';
  for (const M of [A, B]) {
    assert.equal(M.listIdOf('https://m.youtube.com/playlist?list=' + id + '&si=q'), id); assert.equal(M.listIdOf('https://www.youtube.com/watch?v=abcdefghi_1&list=' + id), ''); assert.equal(M.listIdOf('https://www.youtube.com/playlist?list=WL'), '');
    assert.equal(M.listLine({ n: 42, kept: 42, privacy: 'private', on: true, done: 12, left: 29, failed: 1 }), '42 videos · private · 12 in your brain · 29 to go · 1 can’t be read'); assert.equal(M.listLine({ why: 'Shut.' }), 'Not read yet');
    assert.match(M.toGo({ lists: [{ on: true, left: 60 }, { on: false, left: 9 }] }, 0), /^60 videos to go, about 2 hours with JustHodl open on your computer\. Untick one to stop it\.$/); assert.match(M.toGo({ lists: [{ on: true, left: 1 }], pause: 7.2e6 }, 0), /asked for a break.*2 h/); assert.equal(M.toGo({ lists: [] }, 0), '');
  }
  const UC = 'UC' + 'a'.repeat(22), now = 1e12, q = (M, f, ...a) => M[f](...a);
  for (const [t, want] of [['https://www.youtube.com/@FedGuy12/videos', '@FedGuy12'], ['youtube.com/channel/' + UC + '?x=1', UC], ['https://m.youtube.com/c/Some%20one', ''], ['https://youtube.com/user/abc', 'user/abc'], ['@fedguy', '@fedguy'], ['fed guy', ''], ['https://evil.test/@fedguy', ''], ['https://www.youtube.com/feed/library', '']]) for (const M of [A, B]) assert.equal(M.listIdOf(t), want, t);
  for (const [t, want] of [[' fed   guy ', 'fed guy'], ['Dr. Copper vs. gold', 'Dr. Copper vs. gold'], ['x', ''], ['https://youtu.be/x', ''], ['www.youtube.com', ''], ['youtube.com/foo', ''], ['vimeo.com/123', '']]) for (const M of [A, B]) assert.equal(M.nameOf(t), want, t);
  for (const x of [{ channel: true, on: true, kept: 3000, done: 5, left: 2995 }, { channel: true, on: false, kept: 30, done: 5, left: 25 }]) assert.equal(A.listLine(x), B.listLine(x)); assert.equal(A.listLine({ channel: true, on: false, kept: 30, done: 5, left: 25 }), 'Channel · 30 videos · 5 in your brain · stopped with 25 left');
  for (const d of [{ lists: [{ on: true, left: 3000 }], seen: { laptop: { at: now - 6e4 } } }, { lists: [{ on: true, left: 60 }], seen: { laptop: { at: now - 9e6 }, phone: { at: now - 8e6 } } }]) assert.equal(A.toGo(d, now), B.toGo(d, now));
  assert.match(A.toGo({ lists: [{ on: true, left: 3000 }], seen: { laptop: { at: now - 6e4 } } }, now), /^3,000 videos to go, about 4 days with .*Untick one to stop it\.$/);
  const L = { kept: 299, said: 310, listen: 2, day: 12, last: { title: 'A <b>', at: now - 5 * 6e4 }, whys: [['It came in another language.', 7], ['This video is private.', 1]] }; for (const M of [A, B]) { assert.equal(M.newest(L, now), 'Last saved 5 minutes ago: “A <b>”. 12 in the last 24 hours'); assert.equal(M.trouble(L), 'YouTube counts 310 videos and shows 299; the others are usually private or deleted. Did not work: 7× It came in another language; 1× This video is private. 2 without captions, listened to on your computer at the end.'); assert.equal(M.trouble({ kept: 5 }), ''); assert.equal(M.newest({}, now), ''); }
  for (const [t, want] of [['https://www.youtube.com/watch?v=abcdefghi_1&list=' + id + '&index=4', id], ['https://youtu.be/abcdefghi_1?list=' + id, id], ['https://www.youtube.com/watch?v=abcdefghi_1&list=RDabcdefghi_1', ''], ['https://www.youtube.com/playlist?list=' + id, ''], ['https://youtu.be/abcdefghi_1', '']]) for (const M of [A, B]) assert.equal(M.aroundOf(t), want, t);
  for (const [x, re] of [[{}, /^next$/], [{ why: 'Adverts.', next: now + 36e5 }, /^Adverts\. Next try after \d+:\d\d [AP]M Central\.$/], [{ why: 'Private.', next: 0 }, /not tried again by itself/], [{ why: 'Adverts.', next: 5 }, /tried again now/], [{ why: 'Old.' }, /^Old\.$/]]) for (const M of [A, B]) assert.match(M.waits(x, now, 'next'), re);
  // one sentence a list on where it stands, and whether it waits for him
  const on = { laptop: { at: now - 6e4 } }, off = { laptop: { at: now - 9e6 } };
  for (const [l, d, re, you] of [
    [{ on: false }, {}, /^$/, false], [{ on: true }, {}, /^Waits for you: open JustHodl/, true], [{ on: true }, { seen: on }, /^Your laptop reads the list now/, false], [{ on: true }, { seen: off }, /JustHodl is closed or your laptop sleeps, last open .* Central\. It goes on by itself/, true],
    [{ on: true, why: 'This playlist is private.', next: 0 }, { seen: on }, /^This playlist is private\. It is not tried again by itself\.$/, true], [{ on: true, why: 'Slow.', next: now + 6e5 }, { seen: on }, /^Slow\. It is tried again by itself at .* Central\.$/, false],
    [{ on: true, kept: 9, left: 3, reading: ['A', 'B'] }, { seen: on }, /^Reading now: “A”, “B”\.$/, false], [{ on: true, kept: 9, left: 3, last: { at: now - 30 * 6e4 } }, { seen: on }, /^Nothing was saved for 30 minutes/, false], [{ on: true, kept: 9, left: 3, last: { at: now - 6e4 } }, { seen: on }, /^The next video/, false],
    [{ on: true, kept: 9, left: 3 }, { seen: off }, /^Waits for you/, true], [{ on: true, kept: 9, left: 3 }, { seen: { phone: { at: now, did: 'wifi' } } }, /Wi-Fi only/, true], [{ on: true, kept: 9, left: 0 }, { seen: off }, /^$/, false], [{ on: true, kept: 9, left: 3 }, { seen: on, pause: now + 1 }, /^$/, false],
  ]) for (const M of [A, B]) { const [t, y] = M.stand(l, d, now); assert.match(t, re); assert.equal(y, you, t); }
  // a list that was read before and can't be any more, and the daily look
  for (const [k, you] of [['shut', true], ['load', false]]) for (const M of [A, B]) { const [t, y] = M.stand({ on: true, kept: 9, left: 0, at: now - 9e7, tried: now, why: 'This playlist is private.', kind: k }, { seen: on }, now); assert.match(t, /^Not checked since .* Central: This playlist is private\. What is saved stays in your brain\.$/); assert.equal(y, you); }
  for (const [y, re] of [[{ n: 19, at: now - 6e4, next: now + 7e7, waiting: 0, shut: 0, home: now, news: [{ at: now - 5 }, { at: now - 9e7 }] }, /^JustHodl looks through your 19 playlists and channels .* Last check: .* Central, 1 new video in 24 hours\. Next check after .* Central\. New public playlists/], [{ n: 1, at: 0, waiting: 1, shut: 1, news: [] }, /^JustHodl looks through your 1 playlist or channel .* 1 still to check today, .* 1 can’t be checked any more/]]) for (const M of [A, B]) { const r = M.daily({ daily: y }, now); assert.match(r[0], re); assert.equal(r[1], y.shut > 0); }
  for (const M of [A, B]) assert.deepEqual(M.daily({}, now), ['', false]);
  for (const [t, re] of [['https://www.youtube.com/feed/playlists', /private: YouTube shows it only to you/], ['https://www.youtube.com/playlist?list=WL', /only to you/], ['https://www.youtube.com/playlist?list=RDabcdefghi_1', /mix/], ['https://www.youtube.com/playlist?list=PLabc', /cut short/], ['https://www.youtube.com/playlist?list=PLabcdefghij1', /^$/], ['https://youtu.be/abcdefghi_1', /^$/], ['fed guy', /^$/]]) for (const M of [A, B]) assert.match(M.odd(t), re, t);
  for (const [t, want] of [['https://www.youtube.com/@FedGuy/playlists?view=1', '@FedGuy/playlists'], ['youtube.com/channel/' + UC + '/playlists', 'channel/' + UC + '/playlists'], ['https://www.youtube.com/@FedGuy', ''], ['https://www.youtube.com/playlist?list=x', '']]) for (const M of [A, B]) assert.equal(M.shelfOf(t), want, t);
  assert.deepEqual(A.SAYS, B.SAYS); assert.equal(A.BLOCKED, B.BLOCKED); assert.equal(A.TESTERS, B.TESTERS); assert.match(A.BLOCKED, /access is blocked/);
});
