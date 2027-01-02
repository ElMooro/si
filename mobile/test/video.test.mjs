import test from 'node:test';
import assert from 'node:assert/strict';
import { idOf, whole, about } from '../ui/src/lib/video.js';
test('every shape of a YouTube link gives its video, and nothing else does', () => {
  for (const l of ['https://www.youtube.com/watch?v=abcdefghi_1', 'youtube.com/watch?app=desktop&v=abcdefghi_1&t=9s', 'https://youtu.be/abcdefghi_1?si=x', 'https://m.youtube.com/shorts/abcdefghi_1', 'Look: https://www.youtube.com/live/abcdefghi_1?feature=share']) assert.equal(idOf(l), 'abcdefghi_1', l);
  for (const l of ['', 'abcdefghi_1', 'https://youtube.com/@someone', 'https://notyoutube.com.evil.test/watch?v=abcdefghi_1', 'https://vimeo.com/123', 'https://www.youtube.com/watch?v=short']) assert.equal(idOf(l), '', l);
});
test('the copied text names its source', () => { const d = { video: { id: 'abcdefghi_1', title: 'T', channel: 'C', published: '2026-12-01', seconds: 3661 }, lines: [[0, 'one'], [9, 'two']] }; assert.equal(whole(d), 'T\nC, Dec 1, 2026\nhttps://www.youtube.com/watch?v=abcdefghi_1\n\none\ntwo'); assert.equal(about(d.video), 'C, Dec 1, 2026, 1:01:01'); });
