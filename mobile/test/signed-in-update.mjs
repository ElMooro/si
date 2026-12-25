// The first released file (2.0.15) exactly as it is on the owner's phone: signed in, reading through the site's own door. Only the
// two kept keys are the test's own. Does it take the published update, and what does it write down when it does not?
import { execFileSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';

const OUT = new URL('../out/phone/', import.meta.url).pathname, APP = 'ai.justhodl.app';
mkdirSync(OUT, { recursive: true });
const adb = (...a) => execFileSync('adb', a, { maxBuffer: 5e7, timeout: 90000 }), sh = (c) => adb('shell', c).toString(), wait = (ms) => new Promise((r) => setTimeout(r, ms));
let n = 0; const shot = (name) => writeFileSync(`${OUT}door-${++n}-${name}.png`, adb('exec-out', 'screencap', '-p'));
const log = () => sh('logcat -d -s JustHodl:V AndroidRuntime:E System.err:W').split('\n').filter((l) => !/^-----/.test(l) && l.trim()).slice(-25).join('\n');
const has = () => sh(`ls -R /data/data/${APP}/files/ui 2>/dev/null; cat /data/data/${APP}/files/ui/*/ui.json 2>/dev/null || true`).replace(/\s+/g, ' ');
const start = () => sh(`am start -W -a android.intent.action.MAIN -c android.intent.category.LAUNCHER -n ${APP}/.Main`);
try { adb('root'); await wait(3000); execFileSync('adb', ['wait-for-device']); } catch (e) { console.log('no root'); }
adb('install', '-r', process.env.APK); console.log(sh(`dumpsys package ${APP} | grep -m1 versionName`).trim());
for (const [name, close] of [['first', null], ['back-and-open', 'input keyevent 4; sleep 1; input keyevent 4'], ['swiped-away', `am stack list > /dev/null; am kill ${APP}; input keyevent 3; sleep 1; am kill ${APP}`], ['forced', `am force-stop ${APP}`], ['forced-again', `am force-stop ${APP}`]]) {
  if (close) { sh(close); await wait(1500); }
  sh('logcat -c'); start(); await wait(15000); shot(name);
  console.log(`== ${name}: on disk [${has()}]\n${log()}`);
}
