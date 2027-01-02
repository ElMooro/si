// The end of the sign-in, on a phone whose browser asks for computer pages: from the app out to the sign-in service, then the
// return page, its button under a finger, and the app again. LIVE=1 takes the page from justhodl.ai, else from this folder.
import { execFileSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { chromium } from 'playwright-core';

const OUT = new URL('../out/phone/', import.meta.url).pathname, APP = 'ai.justhodl.app', PAGE = process.env.LIVE ? 'https://justhodl.ai/app-return.html' : 'http://localhost:8870/app-return.html';
mkdirSync(OUT, { recursive: true });
const adb = (...a) => execFileSync('adb', a, { maxBuffer: 5e7, timeout: 90000 }), sh = (c) => adb('shell', c).toString(), wait = (ms) => new Promise((r) => setTimeout(r, ms));
const bad = []; const check = (ok, w) => { console.log((ok ? 'ok   ' : 'FAIL ') + w); if (!ok) bad.push(w); };
let n = 0; const shot = (name) => writeFileSync(`${OUT}back-${++n}-${name}.png`, adb('exec-out', 'screencap', '-p'));
const top = () => sh('dumpsys activity activities | grep -m1 topResumedActivity');
const texts = () => { sh('uiautomator dump /sdcard/ui.xml'); const x = sh('cat /sdcard/ui.xml'); return [...x.matchAll(/text="([^"]*)"[^>]*?content-desc="([^"]*)"[^>]*?bounds="\[(\d+),(\d+)\]\[(\d+),(\d+)\]"/g)].map((m) => ({ t: m[1] || m[2], x: (+m[3] + +m[5]) / 2, y: (+m[4] + +m[6]) / 2 })).filter((e) => e.t); };
const find = async (re, ms = 25000) => { const t = Date.now(); let l = []; while (Date.now() - t < ms) { try { l = texts(); const e = l.filter((k) => re.test(k.t)).pop(); if (e) return e; } catch (e) { /* the screen moves */ } await wait(700); } console.log('     on screen: ' + l.map((k) => k.t).join(' | ').slice(0, 500)); return null; };
const press = async (re) => { const e = await find(re); check(!!e, 'there is ' + re); if (e) { sh(`input tap ${Math.round(e.x)} ${Math.round(e.y)}`); await wait(1200); } return e; };

try { adb('root'); await wait(3000); execFileSync('adb', ['wait-for-device']); } catch (e) { console.log('no root'); }
console.log(sh('dumpsys package com.android.chrome | grep -m1 versionName').trim());
for (const f of ['chrome-command-line', 'android-webview-command-line']) if (f[0] === 'c') sh(`echo "chrome --disable-fre --no-first-run --no-default-browser-check --request-desktop-sites" > /data/local/tmp/${f}`);
sh('am set-debug-app --persistent com.android.chrome'); sh('am force-stop com.android.chrome');
if (!process.env.LIVE) adb('reverse', 'tcp:8870', 'tcp:8870');
adb('install', '-r', process.env.APK || 'out/JustHodl.apk');

async function round(name, query, from) {
  sh(`am force-stop ${APP}`); sh('am force-stop com.android.chrome'); await wait(800);
  sh(`am start -W -n ${APP}/.Main`); await wait(6000);
  await press(/^Sign in$/); await press(/Continue with Google/);
  await wait(9000); shot(name + '-out');
  check(top().includes('chrome'), 'the sign-in service opens in the phone\'s browser');
  adb('forward', 'tcp:9333', 'localabstract:chrome_devtools_remote');
  const b = await chromium.connectOverCDP('http://127.0.0.1:9333'), pages = b.contexts().flatMap((c) => c.pages()), p = pages[pages.length - 1];
  const wide = await p.evaluate(() => [navigator.userAgent, innerWidth, navigator.maxTouchPoints]); console.log('     ' + JSON.stringify(wide));
  check(!/Android/.test(wide[0]), 'this browser says it is a computer, as his does');
  // the page is opened from another page, the way the sign-in service sends the browser on
  await p.goto(PAGE + query, { waitUntil: 'commit' }).catch((e) => console.log('     ' + String(e.message).slice(0, 140)));
  await wait(3500); const jumped = top().includes(APP); console.log('     the app opened by itself: ' + jumped);
  if (!jumped) {
    const s = await p.evaluate(() => ({ words: document.body.innerText, n: [...document.querySelectorAll('body *')].filter((e) => e.offsetParent !== null || e.getClientRects().length).length, w: innerWidth, f: parseFloat(getComputedStyle(document.getElementById('go')).fontSize) })).catch((e) => ({ words: String(e) }));
    console.log('     ' + JSON.stringify(s)); shot(name + '-page');
    check(/Open the app/.test(s.words) && s.words.split('\n').filter(Boolean).length === 3 && s.n < 8, 'one line and one button, nothing else of the site');
    check(s.f / s.w * 412 > 15, `the button reads at ${Math.round(s.f / s.w * 412)} px on the glass`);
    await b.close().catch(() => {});
    await press(/^Open the app$/); await wait(2500);
  } else await b.close().catch(() => {});
  check(top().includes(APP), 'and the app is in front again');
  shot(name + '-back');
  check(!!(await find(from, 20000)), 'the app took what came along: ' + from);
}
await round('code', '?code=11111111-2222-4333-8444-555555555555', /used or too old/);
await round('error', '#error=access_denied&error_description=Refused', /was not finished/);
// The released file has fetched the newest screens by itself by now, and starts with them.
const newest = await fetch('https://justhodl-dashboard-live.s3.amazonaws.com/data/desktop/phone/latest.json').then((r) => r.json()).then((j) => j.ui.version);
sh(`am force-stop ${APP}`); sh(`am start -W -n ${APP}/.Main`); await wait(9000); sh(`am force-stop ${APP}`); sh(`am start -W -n ${APP}/.Main`); await wait(6000); shot('newest');
const has = sh(`cat /data/data/${APP}/files/ui/*/ui.json`);
check(has.includes(`"${newest}"`), `the installed app brought the newest screens by itself: ${newest} (it holds ${has.replace(/\s+/g, ' ').trim()})`);
check(top().includes(APP) && !sh('logcat -d -b crash').includes(APP), 'and starts with them');
console.log(bad.length ? '\nPROBLEMS\n' + bad.join('\n') : '\nall good'); process.exit(bad.length ? 1 : 0);
