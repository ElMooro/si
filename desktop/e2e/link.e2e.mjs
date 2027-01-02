// The Windows app with no sign-in, against the live site (Khalid, 2026-12-25): a fresh copy gets a number and none of the owner's
// data; allowed once by the owner's phone (played here by JH_PHONE_*), it opens Sharadar by itself; the next copy is still shut out.
// Nothing of his is printed, pictured or changed: counts only, and the app may write nothing to his account during the test.
import { _electron as electron } from 'playwright';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const appDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..'), SITE = 'https://justhodl.ai';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let failed = 0, allowed = null;
// The test's own sign-in ends with the test, also when a check breaks half way (its computer is forgotten after 25 minutes anyway).
const signOut = (x) => x.page('/sharadar.html', "JustHodlAuth.getAccessToken().then(function(t){var c=window.JUSTHODL_AUTH_CONFIG;return fetch(c.supabaseUrl+'/auth/v1/logout?scope=local',{method:'POST',headers:{apikey:c.supabaseAnonKey,Authorization:'Bearer '+t}}).then(function(r){return r.status})})").catch(() => 0);
const stop = async (e) => { console.log('FAIL  the test ran to its end', String((e && e.message) || e).slice(0, 160)); if (allowed) await Promise.race([signOut(allowed), sleep(8000)]); process.exit(1); };
process.on('unhandledRejection', stop); process.on('uncaughtException', stop);
const check = (name, ok, detail) => { if (!ok) failed++; console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${detail === undefined ? '' : '  ' + JSON.stringify(detail).slice(0, 200)}`); };
const until = async (f, ms, every = 1000) => { const end = Date.now() + ms; let v; while (Date.now() < end) { try { v = await f(); if (v) return v; } catch (e) { v = undefined; } await sleep(every); } return v; };
setTimeout(() => stop('not finished in time'), 9 * 60000).unref();

async function start(dir) {
  const { JH_DOOR_COOKIE, JH_DOOR_APP, JH_PHONE_COOKIE, JH_PHONE_APP, ...clean } = process.env;
  const env = { ...clean, JH_E2E: '1', JH_E2E_LINK: '1', JH_USER_DATA: dir, JH_NO_UPDATES: '1' };
  const app = await electron.launch(process.env.JH_APP ? { executablePath: process.env.JH_APP, args: [], env, timeout: 90000 } : { args: [appDir, '--no-sandbox'], env, timeout: 90000 });
  await app.evaluate(({ session }) => { session.fromPartition('persist:justhodl').webRequest.onBeforeRequest({ urls: ['*://*/*userdata*', '*://*/*userstore*', '*://*/*owner-api/watchlist/*', '*://*/*owner-api/trades/*'] }, (d, cb) => cb({ cancel: !['GET', 'HEAD', 'OPTIONS'].includes(d.method) })); });
  const page = (part, code) => app.evaluate(async ({ webContents }, [p, c]) => { const w = webContents.getAllWebContents().find((x) => x.getURL().includes(p)); return w ? w.executeJavaScript(c) : null; }, [part, code]);
  const number = () => page('link.html', "document.getElementById('num').textContent.replace(/\\D/g,'')").then((n) => (/^\d{6}$/.test(n || '') ? n : ''));
  const open = () => app.evaluate(({}, u) => global.jhTest ? (global.jhTest.openItem({ type: 'page', href: u }), true) : null, '/sharadar.html');
  // With the site's lock on, a copy that is not allowed gets the door's closed page in place of Sharadar's: no sign-in on that either.
  const sharadar = () => page('/sharadar.html', "(function(){var shut=!!document.querySelector('meta[name=jh-closed]'),t=((shut?document.body:document.getElementById('sd-lock1'))||{}).innerText||'';return{open:shut?'0':document.body.getAttribute('data-sd-open'),shut:shut,rows:document.querySelectorAll('#sd-board tr').length,ask:/sign in|google|facebook|password/i.test(t),allow:/Allow this computer/.test(t),button:!!document.querySelector('.jh-signin-btn')}})()");
  return { app, page, number, open, sharadar };
}
const phone = (what, body) => fetch(`${SITE}/_door/link/${what}`, { method: 'POST', headers: { 'Content-Type': 'application/json', 'X-JH-App': process.env.JH_PHONE_APP, Cookie: '__Secure-jh_door=' + process.env.JH_PHONE_COOKIE }, body: JSON.stringify(body || {}) }).then((r) => r.status);
const fresh = () => fs.mkdtempSync(path.join(os.tmpdir(), 'jh-link-'));

const mine = fresh(); let a = await start(mine);
const n = await until(a.number, 60000); check('a fresh copy shows a number and waits', !!n);
await a.open(); let s = await until(async () => { const v = await a.sharadar(); return v && v.open === '0' && v.allow && v; }, 60000);
check('before it is allowed Sharadar shows no rows and no sign-in', !!s && s.rows === 0 && !s.ask && !s.button, s);
// The ways that showed him Google's page on 2026-12-25: Sharadar inside the chart's window, and a page that goes to a sign-in page.
const framed = await until(() => a.page('/chart.html', "new Promise(function(ok){var f=document.getElementById('jh-t-frame');if(!f){f=document.createElement('iframe');f.id='jh-t-frame';f.src='/sharadar.html';document.body.appendChild(f);}var d=f.contentDocument,l=d&&(d.querySelector('meta[name=jh-closed]')?d.body:d.getElementById('sd-lock1'));ok(l&&l.innerText?{ask:/sign in|google|facebook|password/i.test(l.innerText),allow:/allow this computer/i.test(l.innerText)}:null)})"), 60000, 2000);
check('Sharadar inside the chart window shows no sign-in either', !!framed && framed.allow && !framed.ask, framed);
await a.page('/sharadar.html', "setTimeout(function(){location.href='https://accounts.google.com/'},50);1"); await sleep(6000);
const went = await a.app.evaluate(({ webContents }) => webContents.getAllWebContents().map((x) => x.getURL()).filter((u) => /accounts\.google|supabase\.co/.test(u)).length);
check('no page can open a sign-in page in the app', went === 0 && !!(await a.sharadar()), went);
check('a wrong number allows nothing', (await phone('answer', { number: n === '111111' ? '222222' : '111111' })) === 404);
let st = 0; await until(async () => { st = await phone('answer', { number: n }); return st === 200; }, 90000, 5000); allowed = a; const tapped = Date.now(); check('the phone allows it', st === 200, st);
s = await until(async () => { const v = await a.sharadar(); return v && v.open === '1' && v.rows > 10 && v; }, 150000, 2000);
check('it opens within half a minute of the tap', Date.now() - tapped < 30000, Math.round((Date.now() - tapped) / 1000) + ' s');
check('Sharadar opens on the computer by itself, with its rows', !!s, s || await a.sharadar().catch(() => null));
check('the window with the number is gone', !(await a.number().catch(() => '')));
const kinds = await a.page('/sharadar.html', "Promise.all(['watchlist','trades'].map(function(k){return JustHodlAuth.getAccessToken().then(function(t){return fetch('https://api.justhodl.ai/owner-api/'+k,{headers:{Authorization:'Bearer '+t}}).then(function(r){return r.status})})}))").catch((e) => String(e).slice(0, 80));
check('his watchlist and trades answer too', Array.isArray(kinds) && kinds.every((x) => x === 200), kinds);
await a.app.close(); a = await start(mine); allowed = a; await a.open();
s = await until(async () => { const v = await a.sharadar(); return v && v.open === '1' && v.rows > 10 && v; }, 90000, 2000);
check('after a restart it opens with nothing asked', !!s && !(await a.number().catch(() => '')), s);
const out = await signOut(a);
allowed = null; check('the test\'s own sign-in ended', out === 204, out); await a.app.close();
const b = await start(fresh()); await until(b.number, 60000); await b.open();
s = await until(async () => { const v = await b.sharadar(); return v && v.open === '0' && v.allow && v; }, 60000); await sleep(8000); const later = await b.sharadar();
check('another fresh copy still gets no rows', !!s && !!later && later.open === '0' && later.rows === 0, later); await b.app.close();
for (const d of [mine]) fs.rmSync(d, { recursive: true, force: true });
console.log(failed ? `${failed} failed` : 'all passed'); process.exit(failed ? 1 : 0);
