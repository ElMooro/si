// The video reader in a real Electron window, against a page of our own that stands in for a video page (test/fixtures/video): no
// test ever opens YouTube. Run: electron e2e/video.e2e.cjs   (JH_SPEECH=<a 16-bit wav with speech> and JH_VIDEO_WRITER=real also
// fetch the free speech model and write that sound out; without them the sound is a tone and only the listening is checked)
const { app, BrowserWindow, session, net } = require('electron');
const fs = require('node:fs'), os = require('node:os'), path = require('node:path');
const { Videos } = require('../src/main/videos');
const real = process.env.JH_VIDEO_WRITER === 'real', dir = fs.mkdtempSync(path.join(os.tmpdir(), 'jh-video-'));
app.setPath('userData', path.join(dir, 'data'));
for (const f of ['watch.html', 'timedtext.json']) fs.copyFileSync(path.join(__dirname, '..', 'test', 'fixtures', 'video', f), path.join(dir, f));
const SECONDS = 42;
function tone() { const n = 16000 * SECONDS, b = Buffer.alloc(44 + n * 2); b.write('RIFF', 0); b.writeUInt32LE(36 + n * 2, 4); b.write('WAVEfmt ', 8); b.writeUInt32LE(16, 16); b.writeUInt16LE(1, 20); b.writeUInt16LE(1, 22); b.writeUInt32LE(16000, 24); b.writeUInt32LE(32000, 28); b.writeUInt16LE(2, 32); b.writeUInt16LE(16, 34); b.write('data', 36); b.writeUInt32LE(n * 2, 40); for (let i = 0; i < n; i++) b.writeInt16LE(Math.round(8000 * Math.sin(i / 16000 * 440 * 6.283)), 44 + i * 2); return b; }
fs.writeFileSync(path.join(dir, 'speech.wav'), process.env.JH_SPEECH ? fs.readFileSync(process.env.JH_SPEECH) : tone());
let bad = 0;
const check = (name, ok, x) => { if (!ok) bad++; console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}  ${x === undefined ? '' : JSON.stringify(x).slice(0, 700)}`); };
app.on('window-all-closed', () => {});
setTimeout(() => { console.log('FAIL  finished in time'); app.exit(1); }, (real ? 17 : 4) * 60000);
app.whenReady().then(async () => {
  const heavy = []; let hold = 0;
  const v = new Videos({ BrowserWindow, session, net, log: (x) => console.log('log ' + x), libDir: path.join(__dirname, '..', 'build', 'listen'), modelDir: real ? path.join(dir, 'model') : null, standIn: dir, realWriter: real, onHeavy: (x) => heavy.push(x), room: () => (hold && Date.now() > hold && Date.now() < hold + 6000 ? 'assistant' : ''),
    memoryOf: (w) => { const m = app.getAppMetrics().find((x) => x.pid === w.webContents.getOSProcessId()); return m ? m.memory.peakWorkingSetSize || m.memory.workingSetSize : 0; } });
  v.better = process.env.JH_VIDEO_BETTER === '1';                                              // the larger free speech model beside the small one
  let r = await v.read('capt0000001');
  check('captions somebody wrote are read', r.stage === 'done' && r.how === 'captions' && !r.auto && r.segs.length === 2 && r.segs[0][2] === 'Bank reserves fell again' && r.meta.title === 'A test video' && r.meta.published === '2026-12-01', r);
  r = await v.read('auto0000001'); check('automatic captions are read and marked so', r.stage === 'done' && r.auto && r.segs.length === 2, r.how);
  r = await v.read('advt0000001'); check('while adverts run, the written transcript beside the video is read', r.stage === 'done' && r.how === 'transcript list' && r.segs.length === 3, r);
  r = await v.read('list0000001'); check('the page\'s own transcript list is the second way', r.stage === 'done' && r.how === 'transcript list' && r.segs[2][0] === 3723000, r);
  r = await v.read('rows0000001'); check('the times a row says to a screen reader are not in the text', r.stage === 'done' && r.segs.map((s) => s[2]).join('|') === 'The baker opens at six|7 seconds is all it takes|to sell the first loaf|and then it is quiet', r);
  r = await v.read('dubb0000001'); check('a video YouTube dubbed is taken in the English it was spoken in', r.stage === 'done' && r.lang === 'en' && !r.translated && r.segs[0][2] === 'Bank reserves fell again', r);
  r = await v.read('span0000001'); check('a video in Spanish comes in English, and says so', r.stage === 'done' && r.lang === 'en' && r.translated === 'es' && r.by === 'youtube' && r.segs[0][2] === 'Bank reserves fell again', r);
  r = await v.read('wron0000001'); check('captions called English that are not are passed over', r.stage === 'done' && r.translated === 'es' && r.by === 'youtube', r);
  r = await v.read('bots0000001'); check('a robot question stops it', r.stage === 'refused' && r.kind === 'bot', r.why);
  r = await v.read('priv0000001'); check('a private video is said to be private', r.kind === 'private', r.why);
  r = await v.read('mute0000001', { listen: false }); check('no captions, and not asked to listen', r.kind === 'silent', r.why);
  const steps = [], t0 = Date.now(); if (!real) hold = Date.now() + 14000;                       // his assistant is asked something in the middle
  r = await v.read('mute0000002', {}, (s) => { const k = s.stage + (s.writer ? '/' + s.writer.stage : ''); if (steps[steps.length - 1] !== k) steps.push(k); });
  const text = (r.segs || []).map((s) => s[2]).join(' ');
  check('a video without captions is listened to and written out', r.stage === 'done' && r.how === 'listened' && text.length > 5, { r, steps, s: Math.round((Date.now() - t0) / 1000) });
  if (!real) { const last = r.segs && r.segs[r.segs.length - 1]; check('all of its sound was heard', !!last && Math.abs((last[0] + last[1]) / 1000 - SECONDS) < 2.5, last); }
  if (real && process.env.JH_SPEECH_OUT) for (const k of ['segs', 'second']) fs.writeFileSync(`${process.env.JH_SPEECH_OUT}-${k}.json`, JSON.stringify({ model: 'the app itself, ' + (k === 'segs' ? r.by : 'second reading'), speed: 1, bytes: 0, took: 1, sound: 1, files: { [path.basename(process.env.JH_SPEECH)]: r[k] } }));   // desktop/measure scores them
  check('the memory was asked for before and given back after', heavy[0] === true && heavy.at(-1) === false, heavy);
  if (!real) check('it stood still for the assistant, gave the memory back, and went on from there', steps.includes('held') && heavy.length === 4 && (r.segs || []).length >= 2, { steps, heavy, segs: r.segs });
  if (real && process.env.JH_SPEECH_SAYS) { const want = process.env.JH_SPEECH_SAYS.split(','); check('the words are right', want.every((w) => text.toLowerCase().includes(w)), text); }
  if (v.better) check('the larger model wrote it and the small one is the second reading', r.by === 'parakeet' && r.second.length > 0, { by: r.by, note: r.note, second: (r.second || []).map((s) => s[2]).join(' ') });
  if (!real && SECONDS > 20) { hold = 0; const t1 = Date.now(); r = await v.read('tail0000001', { listen: 'only' }); check('an advert after the last word ends the listening, all of it kept', r.stage === 'done' && r.how === 'listened' && Date.now() - t1 < (SECONDS + 30) * 1000, { kind: r.kind, why: r.why, s: Math.round((Date.now() - t1) / 1000) }); }
  check('one window at a time, none left open', BrowserWindow.getAllWindows().length === 0, BrowserWindow.getAllWindows().length);
  app.exit(bad ? 1 : 0);
});
