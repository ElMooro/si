// The program that runs the coding AI's model on the computer (llama.cpp, MIT licence): one published build, checked against the
// fingerprint below, into build/coding/. Run by "npm run index" before electron-builder (extraResources ships the folder). Only the
// model's server and its libraries are taken; Microsoft's three C++ library files go beside them, for a computer that lacks them.
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { chmodSync, copyFileSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, basename } from 'node:path';
import { fileURLToPath } from 'node:url';

const TAG = 'b13733', AT = `https://github.com/ggml-org/llama.cpp/releases/download/${TAG}/`;
const PACK = { win32: { f: `llama-${TAG}-bin-win-vulkan-x64.zip`, sha256: 'c06aa333603a04de06e0689de24bb2ce04c1f85f8ce7ff980a9adf7073c3fb60' }, linux: { f: `llama-${TAG}-bin-ubuntu-x64.tar.gz`, sha256: 'c802158d8e14a35c5ea9283627ffef40bcbcb52e5bb67a0584050f3eaa81877e' } }[process.platform];
const out = join(dirname(fileURLToPath(import.meta.url)), '..', 'build', 'coding'), stamp = join(out, 'from.txt');
mkdirSync(out, { recursive: true });
if (!PACK) { writeFileSync(join(out, 'none.txt'), 'The coding practice runs on Windows only.\n'); console.log('no coding program for this kind of computer'); process.exit(0); }
if (existsSync(stamp) && readFileSync(stamp, 'utf8') === PACK.sha256) { console.log('coding program already in build/coding/'); process.exit(0); }
let buf = null;
for (let i = 0; i < 5 && !buf; i++) { try { const r = await fetch(AT + PACK.f); if (!r.ok) throw new Error('HTTP ' + r.status); buf = Buffer.from(await r.arrayBuffer()); } catch (e) { if (i === 4) throw e; await new Promise((r) => setTimeout(r, 4000 * (i + 1))); } }
const got = createHash('sha256').update(buf).digest('hex');
if (got !== PACK.sha256) { console.error(`${PACK.f}: the file is not the one that was checked (${got})`); process.exit(1); }
const dir = mkdtempSync(join(tmpdir(), 'jh-coding-')), walk = (d) => readdirSync(d, { withFileTypes: true }).flatMap((e) => (e.isDirectory() ? walk(join(d, e.name)) : [join(d, e.name)]));
writeFileSync(join(dir, PACK.f), buf); mkdirSync(join(dir, 'x'));
if (process.platform === 'win32') execFileSync(join(process.env.SystemRoot || 'C:\\Windows', 'System32', 'tar.exe'), ['-xf', PACK.f, '-C', 'x'], { cwd: dir }); else execFileSync('tar', ['-xzf', PACK.f, '-C', 'x'], { cwd: dir });
let n = 0;
for (const f of walk(join(dir, 'x'))) {
  const b = basename(f);
  if (!/^llama-server(\.exe)?$|^(lib)?(llama|ggml|mtmd|omp)[\w.-]*\.(dll|so[\d.]*)$|LICENSE/i.test(b) || /^(lib)?llama-(?!server|common)/.test(b)) continue;
  copyFileSync(f, join(out, b)); if (b === 'llama-server') chmodSync(join(out, b), 0o755); n++;
}
if (process.platform === 'win32') {
  const roots = ['C:\\Program Files\\Microsoft Visual Studio', 'C:\\Program Files (x86)\\Microsoft Visual Studio'].filter(existsSync), want = ['msvcp140.dll', 'vcruntime140.dll', 'vcruntime140_1.dll'];
  const redist = roots.flatMap((r) => readdirSync(r).flatMap((y) => { try { return readdirSync(join(r, y)).map((e) => join(r, y, e, 'VC', 'Redist', 'MSVC')).filter(existsSync); } catch (e) { return []; } }));
  const crt = redist.flatMap((d) => readdirSync(d).map((v) => join(d, v, 'x64')).filter(existsSync).flatMap((d64) => readdirSync(d64).filter((x) => /\.CRT$/i.test(x)).map((x) => join(d64, x)))).filter((d) => want.every((w) => existsSync(join(d, w)))).sort();
  if (!crt.length) { console.error('Microsoft\'s C++ library files were not found on this build machine'); process.exit(1); }
  for (const w of want) copyFileSync(join(crt.at(-1), w), join(out, w));
}
rmSync(dir, { recursive: true, force: true });
if (!readdirSync(out).some((f) => /^llama-server/.test(f)) || n < 4) { console.error('the build looks different: ' + readdirSync(out).join(' ')); process.exit(1); }
writeFileSync(stamp, PACK.sha256);
console.log(`coding program in build/coding/: ${readdirSync(out).length} files, ${Math.round(readdirSync(out).reduce((s, f) => s + statSync(join(out, f)).size, 0) / 1e6)} MB`);
