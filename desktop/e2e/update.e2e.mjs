// Proves auto-update: starts an older installed copy of the app (JH_APP), waits until it has found and
// downloaded the version on S3 (JH_EXPECT), then lets it restart into the update.
import { _electron as electron } from 'playwright';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const want = process.env.JH_EXPECT;
const exe = process.env.JH_APP;
if (!want || !exe) { console.error('set JH_APP and JH_EXPECT'); process.exit(2); }
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const env = { ...process.env, JH_E2E: '1', JH_USER_DATA: fs.mkdtempSync(path.join(os.tmpdir(), 'jh-upd-')) };
delete env.JH_NO_UPDATES;
const app = await electron.launch({ executablePath: exe, env, timeout: 90000 });
const T = (fn) => app.evaluate(({}, src) => eval(src)(global.jhTest), fn.toString());
let st = await T((t) => t.update());
console.log('running', st.version);
const end = Date.now() + 5 * 60 * 1000;
while (Date.now() < end) {
  st = await T((t) => t.update());
  if (st.state === 'ready' || st.state === 'error') break;
  await sleep(2000);
}
console.log('updater', JSON.stringify(st));
if (st.state !== 'ready' || st.next !== want) { console.log(`FAIL  update to ${want} not downloaded`); await app.close().catch(() => {}); process.exit(1); }
console.log(`PASS  ${st.version} found and downloaded update ${st.next}`);
await T((t) => t.installUpdate()).catch(() => {});
await sleep(1000);
await app.close().catch(() => {});
process.exit(0);
