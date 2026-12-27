// Fetches the two free libraries that write speech out on the computer (transformers.js and ONNX Runtime Web) from npm into
// build/listen/, checked against the hashes below. They are not in package.json because their npm packages also bring native
// builds of 200 MB that the app does not use. Run by "npm run index" before electron-builder (extraResources ships the folder).
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const out = join(dirname(fileURLToPath(import.meta.url)), '..', 'build', 'listen');
const PACKS = [
  { url: 'https://registry.npmjs.org/@huggingface/transformers/-/transformers-4.3.2.tgz', sha512: 'V3+dqf3iWlRYJ9I9GreM3zGQd0lAXnnoPeddmkOQYWAEE4l/+Fi6p7tx/qVUJlKQgLXGim2W76rTOzz+eC0i7g==', files: ['dist/transformers.min.js'] },
  { url: 'https://registry.npmjs.org/onnxruntime-web/-/onnxruntime-web-1.31.0-dev.20260914-8d85527a0.tgz', sha512: 'Iy7rtadoBgxS/LLvDr3QW38DB1PNXRnr0GJMcL0TAt7c9qjgVQl83UlGCVyeAnK2InpmW8Uc3PL8XIuqtDeF6g==', files: ['dist/ort.webgpu.min.mjs', 'dist/ort-wasm-simd-threaded.asyncify.mjs', 'dist/ort-wasm-simd-threaded.asyncify.wasm'] },
];
const stamp = join(out, 'from.json'), want = JSON.stringify(PACKS.map((p) => [p.sha512, p.files]));
if (existsSync(stamp) && readFileSync(stamp, 'utf8') === want) { console.log('speech library already in build/listen/'); process.exit(0); }
mkdirSync(out, { recursive: true });
for (const p of PACKS) {
  let buf = null;
  for (let i = 0; i < 4 && !buf; i++) { try { const r = await fetch(p.url); if (!r.ok) throw new Error('HTTP ' + r.status); buf = Buffer.from(await r.arrayBuffer()); } catch (e) { if (i === 3) throw e; await new Promise((r) => setTimeout(r, 3000)); } }
  const got = createHash('sha512').update(buf).digest('base64');
  if (got !== p.sha512) { console.error(`${p.url}: the file is not the one that was checked (${got})`); process.exit(1); }
  const dir = mkdtempSync(join(tmpdir(), 'jh-listen-'));
  writeFileSync(join(dir, 'p.tgz'), buf);
  execFileSync('tar', ['-xzf', 'p.tgz', ...p.files.map((f) => 'package/' + f)], { cwd: dir });
  for (const f of p.files) copyFileSync(join(dir, 'package', f), join(out, f.split('/').pop()));
  rmSync(dir, { recursive: true, force: true });
}
writeFileSync(stamp, want);
console.log('speech library in build/listen/');
