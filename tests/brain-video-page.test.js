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
