'use strict';
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const Cut = require('../src/shared/listen-cut.js'), { due, saveOf, Videos } = require('../src/main/videos');
const tone = (s, f = 300) => Int16Array.from({ length: s * 16000 }, (_, i) => 9000 * Math.sin(i / 16000 * f * 6.283));
test('sound is cut at a quiet moment into what the speech model hears at once, and none of it is lost', () => {
  const c = new Cut.Cutter(), out = [], all = tone(75); all.fill(0, 24 * 16000, 24 * 16000 + 6400);
  for (let i = 0; i < 15; i++) out.push(...c.add(i * 5 * 1.5, 1.5, all.slice(i * 80000, (i + 1) * 80000)));
  out.push(...c.flush());
  assert.ok(Math.abs(out[0].sound.length / 16000 - 24.2) < 0.25, String(out[0].sound.length / 16000)); assert.ok(out.every((w) => w.sound.length <= 29 * 16000));
  assert.equal(out.reduce((n, w) => n + w.sound.length, 0), 75 * 16000); assert.ok(Math.abs(out[1].at - out[0].sound.length / 16000 * 1.5) < 0.01);
});
test('an advert in the middle starts a new window on the video\'s own clock', () => { const c = new Cut.Cutter(); assert.equal(c.add(0, 1, tone(5)).length, 0); const w = c.add(9, 1, tone(5)); assert.equal(w.length, 1); assert.equal(w[0].at, 0); assert.equal(c.at, 9); });
test('silence and babble are left out; words get the video\'s time', () => {
  assert.ok(Cut.silent(new Float32Array(16000 * 3))); assert.ok(!Cut.silent(Float32Array.from(tone(2), (x) => x / 32768)));
  assert.ok(Cut.babble('Thank you. '.repeat(20))); assert.ok(!Cut.babble('The Fed cut rates and the curve steepened because funding was tight in repo'));
  assert.deepEqual(Cut.place({ at: 60, speed: 1.5, sound: { length: 20 * 16000 } }, [{ timestamp: [2, 4], text: ' hello ' }, { timestamp: [4, null], text: 'x' }, { timestamp: [5, 6], text: ' ' }]), [[63000, 3000, 'hello'], [66000, 24000, 'x']]);
});
test('the list: what can never be read is left alone, the rest is tried three times, hours apart, oldest first', () => {
  const now = 1e12, q = (id, o) => ({ id: id.padEnd(11, '0'), asked: 1, ...o }), ids = due([q('b', { asked: 5 }), q('a'), q('c', { kind: 'private', tried: 1 }), q('d', { kind: 'bot', tried: now - 3600e3, tries: 1 }), q('e', { kind: 'bot', tried: now - 7 * 3600e3, tries: 2, asked: 9 }), q('f', { tries: 3 }), { id: 'bad' }], now).map((x) => x.id[0]);
  assert.deepEqual(ids, ['a', 'b', 'e']); assert.deepEqual(due(null), []);
});
test('what is sent to his notes is the text and its source, nothing about this computer', () => assert.deepEqual(Object.keys(saveOf({ meta: { id: 'x' }, segs: [] })).sort(), ['auto', 'channel', 'how', 'id', 'lang', 'published', 'seconds', 'segs', 'title']));
test('the speech model comes whole over a line that breaks, once', async () => {
  const http = require('node:http'), os = require('node:os'), { ModelFiles } = require('../src/main/modelfiles'), body = Buffer.alloc(300000, 7), dir = fs.mkdtempSync(path.join(os.tmpdir(), 'jh-model-')), asked = [];
  const srv = http.createServer((q, s) => { asked.push(q.headers.range || ''); if (!q.url.endsWith('/onnx/a.onnx')) { s.writeHead(404); return s.end(); } const at = +((q.headers.range || '').match(/\d+/) || [0])[0]; s.writeHead(at ? 206 : 200, { 'content-length': body.length - at, ...(at ? { 'content-range': `bytes ${at}-${body.length - 1}/${body.length}` } : {}) }); if (asked.length === 1) { s.write(body.subarray(0, 100000)); setTimeout(() => s.destroy(), 80); } else s.end(body.subarray(at)); });
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const m = new ModelFiles({ fetch, dir, base: 'http://127.0.0.1:' + srv.address().port, wait: 5 });
  const [a, b] = await Promise.all([m.get('own/model/onnx/a.onnx'), m.get('own/model/onnx/a.onnx')]);
  assert.equal(a, b); assert.ok(fs.readFileSync(a).equals(body)); assert.equal(asked.length, 2); assert.match(asked[1], /^bytes=\d+-$/); assert.deepEqual(m.progress(), { got: 300000, size: 300000, busy: false });
  assert.equal(await m.get('own/model/onnx/a.onnx'), a); assert.equal(asked.length, 2);
  assert.equal(await m.get('own/model/none.json'), null); assert.equal(await m.get('../../etc/x'), null); srv.closeAllConnections(); srv.close();
});
test('something that is no video id opens no window', async () => { const v = new Videos({ BrowserWindow: class { constructor() { throw new Error('opened'); } }, log: () => {} }); assert.equal((await v.read('../x')).kind, 'address'); });
test('the reader takes the spoken language, a person\'s captions before automatic ones, and both shapes of captions', () => {
  const w = {}; vm.runInNewContext(fs.readFileSync(path.join(__dirname, '../src/shared/video-reader.js'), 'utf8'), { window: w }); const R = w.__jhVideo, t = (lang, auto) => ({ lang, auto: !!auto });
  assert.deepEqual({ ...R.choose([t('fr'), t('en'), t('en', 1)]) }, t('en')); assert.deepEqual({ ...R.choose([t('es'), t('en', 1)]) }, t('en', 1)); assert.deepEqual({ ...R.choose([t('ko', 1), t('en-US')]) }, { ...t('en-US'), from: 'ko', by: 'channel' }); assert.equal(R.choose([]), null);
  assert.equal(JSON.stringify(R.parse('{"events":[{"tStartMs":5,"dDurationMs":9,"segs":[{"utf8":"a "},{"utf8":"b"}]},{"tStartMs":7}]}')), '[[5,9,"a b"]]');
  assert.equal(JSON.stringify(R.parse('<transcript><text start="1.5" dur="2">it&amp;#39;s <b>5</b>&#37; &lt; 6</text><text start="4" dur="1"> </text></transcript>')), '[[1500,2000,"it\'s 5% < 6"]]'); assert.equal(JSON.stringify(R.parse('<timedtext><body><p t="10" d="20"><s>one</s><s t="5"> two</s></p></body></timedtext>')), '[[10,20,"one two"]]');
});
test('always English: the original of a dubbed video, the channel\'s or YouTube\'s translation of any other, and no spoken row times', () => {
  const w = {}; vm.runInNewContext(fs.readFileSync(path.join(__dirname, '../src/shared/video-reader.js'), 'utf8'), { window: w }); const R = w.__jhVideo, t = (lang, auto) => ({ lang, auto: !!auto }), all = [t('ar', 1), t('en', 1), t('es', 1)];
  const ways = (...a) => [...R.options(...a)].map((x) => [x.lang, x.from || '', x.to || '', x.by || ''].join(' ').trim());
  assert.deepEqual(ways(all, 'en'), ['en']); assert.deepEqual(ways(all, ''), ['en']); assert.deepEqual(ways(all, 'es-419'), ['es es en youtube', 'en es  dub']); assert.deepEqual(ways([...all, t('en-GB')], 'es'), ['en-GB es  channel', 'es es en youtube', 'en es  dub']); assert.deepEqual(ways([t('ar', 1)], 'en'), ['ar ar en youtube']);
  const f = (id, displayName) => ({ audioTrack: { id, displayName } }), said = (...x) => R.spokenIn({ streamingData: { adaptiveFormats: [{}, ...x] } }); assert.equal(said(f('ar.3', 'Arabic'), f('en-US.4', 'English (United States) original')), 'en-US'); assert.equal(said(f('ar.3', 'Arabic'), f('es.4', 'Spanish')), 'es'); assert.equal(said(), '');
  const cut = (s, x) => x.replace(R.spokenTime(s), ''); assert.equal(cut(0, '0 seconds the oven'), 'the oven'); assert.equal(cut(91, '1 minute, 31 seconds\nthe oven'), 'the oven'); assert.equal(cut(60, '1 minute the oven'), 'the oven'); assert.equal(cut(3661, '1 hour, 1 minute, 1 second the oven'), 'the oven'); assert.equal(cut(7, '8 seconds the oven'), '8 seconds the oven'); assert.equal(cut(7, 'the 7 seconds'), 'the 7 seconds');
  assert.equal(R.english([[0, 1, 'El pan sale del horno temprano y la gente del pueblo espera en la puerta '.repeat(5)]]), false); assert.equal(R.english([[0, 1, 'هذا نص للاختبار']]), false); assert.equal(R.english([[0, 1, 'and it is the bread that you have']]), true);
  const { words } = require('../src/shared/list-work.js'), x = words({ track: { lang: 'es', auto: true }, how: 'captions', segs: [], english: { from: 'es', by: 'youtube' } }); assert.deepEqual(x, { lang: 'en', auto: true, how: 'captions', translated: 'es', by: 'youtube', segs: [] }); assert.equal(saveOf({ meta: { id: 'x' }, ...x }).translated, 'es');
  const page = require('../../jh-brain-video.js'); assert.deepEqual(page.saveOf({ meta: { id: 'x' }, ...x }), saveOf({ meta: { id: 'x' }, ...x }));
});
test('the reader presses no sign-in, no advert\'s skip button and answers no robot question', () => { const s = fs.readFileSync(path.join(__dirname, '../src/shared/video-reader.js'), 'utf8'); assert.doesNotMatch(s, /skip-button|skipAd|recaptcha|ServiceLogin/i); });
