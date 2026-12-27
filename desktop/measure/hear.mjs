// One speech model at one playing speed over the measuring set: node hear.mjs <set dir> <model> <speed> <out.json>
// The windows are cut by the app's own listen-cut.js; Whisper runs through the app's own library, Parakeet through parakeet.js.
import { createRequire } from 'node:module';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
const require = createRequire(import.meta.url), Cut = require('../src/shared/listen-cut.js');
const [dir, model, speedS, out] = process.argv.slice(2), speed = +speedS;
const files = fs.readdirSync(dir).filter((f) => f.endsWith('.wav')).sort();
const pcm = (f) => { const b = execFileSync('ffmpeg', ['-loglevel', 'error', '-i', path.join(dir, f), ...(speed === 1 ? [] : ['-af', `atempo=${speed}`]), '-ar', '16000', '-ac', '1', '-f', 's16le', '-'], { maxBuffer: 1 << 30 }); return new Int16Array(b.buffer, b.byteOffset, b.length >> 1); };
globalThis.sizes = new Map(); const sizes = globalThis.sizes; let hear, bytes = 0;
if (/parakeet/.test(model)) {
  const { open } = await import('./parakeet-node.mjs');
  const m = await open(model); bytes = m.bytes; hear = m.hear;
} else {
  const { pipeline } = await import('@huggingface/transformers');
  const asr = await pipeline('automatic-speech-recognition', model, { dtype: process.env.DTYPE || 'q8', device: 'cpu', progress_callback: (p) => { if (p.status === 'done') return; if (p.total && p.loaded === p.total) sizes.set(p.file, p.total); } });
  const en = /\.en|distil/.test(model);
  hear = async (s) => (await asr(s, { return_timestamps: true, ...(en ? {} : { language: 'en', task: 'transcribe' }) })).chunks;
}
const res = { model, speed, files: {}, bytes: 0, took: 0, sound: 0 };
for (const f of files) {
  const a = pcm(f), c = new Cut.Cutter(), wins = []; for (let i = 0; i < a.length; i += 80000) wins.push(...c.add(i / 16000 * speed, speed, a.subarray(i, i + 80000))); wins.push(...c.flush());
  const segs = [], t0 = performance.now();
  for (const w of wins) { if (Cut.silent(w.sound)) continue; const ch = await hear(w.sound); if (!Cut.babble(ch.map((x) => x.text).join(' '))) segs.push(...Cut.place(w, ch)); }
  const took = (performance.now() - t0) / 1000; res.took += took; res.sound += a.length / 16000 * speed; res.files[f] = segs;
  console.log(f, wins.length, 'windows', Math.round(took), 's', segs.reduce((n, s) => n + s[2].split(' ').length, 0), 'words');
}
res.bytes = bytes || [...sizes.values()].reduce((a, b) => a + b, 0);
fs.writeFileSync(out, JSON.stringify(res));
console.log(`${model} x${speed}: ${(res.bytes / 1e6).toFixed(0)} MB, ${(res.sound / res.took).toFixed(1)} times faster than the video, on ${require('node:os').cpus().length} cores`);
