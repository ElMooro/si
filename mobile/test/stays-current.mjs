// The released app, left in the background while a newer version is published: brought back to the front, without being closed,
// it must run the newer one. Started by hand (mobile-return.yml, input current) just before a release goes out.
import { execFileSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';

const OUT = new URL('../out/phone/', import.meta.url).pathname, APP = 'ai.justhodl.app', NOTE = 'https://justhodl-dashboard-live.s3.amazonaws.com/data/desktop/phone/latest.json';
mkdirSync(OUT, { recursive: true });
const adb = (...a) => execFileSync('adb', a, { maxBuffer: 5e7, timeout: 90000 }), sh = (c) => adb('shell', c).toString(), wait = (ms) => new Promise((r) => setTimeout(r, ms));
const bad = []; const check = (ok, w) => { console.log((ok ? 'ok   ' : 'FAIL ') + w); if (!ok) bad.push(w); };
let n = 0; const shot = (name) => writeFileSync(`${OUT}current-${++n}-${name}.png`, adb('exec-out', 'screencap', '-p'));
const live = () => fetch(NOTE + '?t=' + Date.now()).then((r) => r.json()).then((j) => j.ui.version);
const pid = () => sh(`pidof ${APP} || true`).trim(), start = () => sh(`am start -W -a android.intent.action.MAIN -c android.intent.category.LAUNCHER -n ${APP}/.Main`);
const shown = () => { try { sh('uiautomator dump /sdcard/ui.xml'); const m = /Version (\d+)/.exec(sh('cat /sdcard/ui.xml')); return m ? +m[1] : 0; } catch (e) { return 0; } };
const until = async (v, ms) => { const t = Date.now(); let s = 0; while (Date.now() - t < ms) { s = shown(); if (s === v) return Math.round((Date.now() - t) / 1000); await wait(800); } console.log('     it shows version', s); return -1; };

const first = await live();
adb('install', '-r', process.env.APK || 'out/JustHodl.apk');
// The screens inside the installed file fetch the released ones at a start and show them at the next: a test phone can need longer.
let up = -1; for (let i = 0; i < 4 && up < 0; i++) { start(); await wait(35000); sh(`am force-stop ${APP}`); await wait(1000); start(); up = await until(first, 25000); }
check(up >= 0, `the installed file runs version ${first}`); shot('before'); if (up < 0) process.exit(1);
const was = pid(); sh('input keyevent 3'); await wait(2000);
console.log(`     process ${was} is in the background, waiting for a newer version`);
let next = first; const t = Date.now(); while (next === first && Date.now() - t < 32 * 60000) { await wait(5000); next = await live().catch(() => first); }
check(next > first, `version ${next} was published ${Math.round((Date.now() - t) / 60000)} minutes later`);
check(pid() === was, 'the app was left alone all that time');
start(); const s = await until(next, 60000); shot('after');
check(s >= 0, `back at the front it runs version ${next} after ${s} seconds, without being closed`);
check(pid() === was, 'it is the same running app: nothing was closed or restarted');
await wait(4000); shot('later');
sh(`am force-stop ${APP}`); await wait(800); start(); check(await until(next, 30000) >= 0, 'and the next start opens the newer one'); shot('next-start');
check(!sh('logcat -d -b crash').includes(APP), 'nothing crashed');
console.log(bad.length ? '\nPROBLEMS\n' + bad.join('\n') : '\nall good'); process.exit(bad.length ? 1 : 0);
