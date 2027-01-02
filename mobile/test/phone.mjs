// The app on an Android phone (emulator): the released file starts, then the same app opened to the test's eyes goes through
// what only a phone can show: back button, keyboard, sharing, pages of the site, notifications, no signal, turning, updating.
// The feed is used in its test room, with a seat that ticket.py makes; nothing here touches the real feed.
import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { _android as android } from 'playwright-core';

const OUT = new URL('../out/phone/', import.meta.url).pathname, APP = 'ai.justhodl.app';
mkdirSync(OUT, { recursive: true });
// The line to the phone drops now and then while it is busy: the same order once more, after a moment.
const line = (a, tries = 4) => {
  try { return execFileSync('adb', a, { maxBuffer: 5e7, timeout: 120000 }); } catch (e) {
    if (tries < 2 || !/closed|offline|not found|no devices/i.test(String(e.stderr) + e.message)) throw e;
    console.log('     (the line dropped at: ' + a.join(' ').slice(0, 60) + ')');
    execFileSync('sleep', ['6']);
    try { execFileSync('adb', ['reconnect', 'offline'], { timeout: 20000 }); execFileSync('timeout', ['60', 'adb', 'wait-for-device']); } catch (x) { /* the next try says */ }
    return line(a, tries - 1);
  }
};
const adb = (...a) => line(a).toString();
const sh = (c) => adb('shell', c), wait = (ms) => new Promise((r) => setTimeout(r, ms));
const bad = [], errors = [];
const check = (ok, w) => { console.log((ok ? 'ok   ' : 'FAIL ') + w); if (!ok) bad.push(w); };
let n = 0;
const shot = (name) => writeFileSync(`${OUT}${String(++n).padStart(2, '0')}-${name}.png`, line(['exec-out', 'screencap', '-p']));
const crashes = () => adb('logcat', '-d', '-b', 'crash').split('\n').filter((l) => l.includes(APP));
const top = () => sh('dumpsys activity activities | grep -m1 topResumedActivity');
const until = async (f, ms, w) => {
  const t = Date.now(); let e = null;
  while (Date.now() - t < ms) { try { const r = await f(); if (r) return r; } catch (x) { e = x; } await wait(400); }
  check(false, 'waited in vain: ' + w + (e ? ' ' + e.message.slice(0, 160) : ''));
  return null;
};
const start = (...a) => adb('shell', 'am', 'start', '-W', '-n', `${APP}/.Main`, ...a);
const back = () => sh('input keyevent 4');

// a phone with three buttons at the bottom, as his is
try { sh('cmd overlay enable-exclusive --category com.android.internal.systemui.navbar.threebutton'); await wait(3000); } catch (e) { console.log('     three buttons: ' + String(e.message).slice(0, 120)); }

// 1. the file people install
adb('logcat', '-c');
console.log(adb('install', '-r', 'out/JustHodl.apk').trim());
start(); await wait(9000); shot('released');
check(top().includes(APP) && !crashes().length, 'the released file starts and stays up');
check(!/DEBUGGABLE/.test(sh(`dumpsys package ${APP} | grep -m1 flags=`)), 'the released file is closed to debugging');
adb('uninstall', APP);

// 2. the same app, opened to the test
adb('install', '-r', 'out/checked.apk'); start();
const [device] = await android.devices();
device.setDefaultTimeout(30000);
const page = async () => { const x = await (await device.webView({ pkg: APP })).page(); x.on('pageerror', (e) => errors.push(String(e).slice(0, 200))); return x; };
let p = await page();
const says = (re) => p.evaluate((r) => new RegExp(r).test(document.body.innerText), re);
await until(() => says('on your phone'), 30000, 'the welcome');
await wait(1500); shot('welcome');
const many = (q, n, ms, w) => until(() => p.evaluate(([x, k]) => document.querySelectorAll(x).length >= k, [q, n]), ms, w);
const room = await p.evaluate(() => { const s = getComputedStyle(document.documentElement); return { top: s.getPropertyValue('--st'), bottom: s.getPropertyValue('--sb'), wide: innerWidth }; });
check(parseInt(room.top, 10) > 10 && parseInt(room.bottom, 10) > 5, `room for the phone's own bars: ${JSON.stringify(room)}`);
const call = (m, a) => p.evaluate(([name, args]) => new Promise((yes, no) => {
  const id = 90000 + Math.floor(Math.random() * 9999), was = window.__jhn;
  window.__jhn = (i, ok, v) => { if (i !== id) { was(i, ok, v); return; } window.__jhn = was; if (ok) yes(v); else no(new Error(v)); };
  window.JHNative.call(id, name, JSON.stringify(args));
}), [m, a]);
const info = await call('info', {});
check(info.version.startsWith('2.0.') && info.sdk >= 34, 'the phone answers: ' + JSON.stringify(info));
await call('keySet', { name: 'x', value: 'hidden-ü' });
check(await call('keyGet', { name: 'x' }) === 'hidden-ü', 'something kept locked is read back');
check(!sh(`run-as ${APP} cat shared_prefs/keys.xml`).includes('hidden'), 'and cannot be read in the file');
await call('keySet', { name: 'x', value: '' });
for (const [u, w] of [['https://example.com/', 'another site'], ['http://justhodl.ai/_door/x', 'an open line'], ['https://justhodl.ai/data/x', 'a page that takes none']]) check(await call('post', { url: u, method: 'POST', headers: {}, body: '{}' }).then(() => false, () => true), 'a question is refused to ' + w);
check(await p.evaluate(() => fetch('https://justhodl.ai/').then(() => false, () => true)), 'the screens cannot reach the web by themselves');

// 3. the owner's screens on live data
await p.evaluate(() => { localStorage.setItem('jh:me', JSON.stringify({ email: 'test@example.com', role: 'owner' })); localStorage.setItem('jh:stars', JSON.stringify(['^GSPC', 'NVDA', 'BTC-USD'])); });
if (process.env.SEAT) { await call('keySet', { name: 'floor', value: process.env.SEAT }); await p.evaluate((u) => localStorage.setItem('jh:floorUrl', JSON.stringify(u)), process.env.FLOOR); }
if (process.env.DOOR_CODE) check((await call('post', { url: 'https://justhodl.ai/_door/code/check', method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ id: process.env.DOOR_ID, code: process.env.DOOR_CODE }) })).status === 200, 'the locked site lets this phone in');
const t0 = Date.now();
await p.reload();
await until(() => p.evaluate(() => /^\d,\d{3}\./.test((document.querySelector('.hero .v') || {}).innerText || '')), 45000, 'the S&P 500 on Today');
console.log('     Today with live prices after', Date.now() - t0, 'ms');
await until(() => p.evaluate(() => document.querySelectorAll('.gauge.call').length === 4 && document.querySelectorAll('.ht').length === 12 && !!document.querySelector('.next.lead')), 25000, 'the calendar, the calls and the sectors on Today'); await wait(3000); shot('today');
check(await p.evaluate(() => document.querySelector('.next.lead').getBoundingClientRect().bottom < document.querySelector('nav.bar').getBoundingClientRect().top), 'the next big release is in sight without a finger moved');
// his crisis alarm on the first screen (2027-01-02): a level or, without a reading, grey; only level 3 may flash
check(await p.evaluate(() => { const c = document.querySelector('.tab.on .ca[data-level]'); return !!c && /^([0-3]|none)$/.test(c.dataset.level) && c.scrollWidth <= c.clientWidth + 1 && c.querySelectorAll('.ca3 i').length >= 3 && (getComputedStyle(c).animationName === 'cared') === (c.dataset.level === '3'); }), 'the crisis alarm stands on the first screen with its readings');
await p.evaluate(() => document.querySelector('.tab.on').scrollTo(0, 700)); await wait(1200); shot('today-2'); await p.evaluate(() => document.querySelector('.tab.on').scrollTo(0, 1400)); await wait(1200); shot('today-3'); await p.evaluate(() => document.querySelector('.tab.on').scrollTo(0, 0));
await p.evaluate(() => document.querySelector('.doors button').click()); await until(() => p.evaluate(() => document.querySelectorAll('.sheet .all button').length > 30), 15000, 'every screen in one place'); await wait(900); shot('all-screens'); back(); await wait(700);
await p.evaluate(() => document.querySelector('.doors button[aria-label="All your watchlists"]').click()); await until(() => p.evaluate(() => document.querySelectorAll('.sheet .lst').length > 20), 25000, 'his watchlists'); await wait(900); shot('watchlists');
await p.evaluate(() => document.querySelector('.sheet .lst').click()); await until(() => p.evaluate(() => document.querySelectorAll('.sheet .tkr').length > 5), 25000, 'one watchlist'); await wait(1500); shot('watchlist'); back(); await wait(700); back(); await wait(700);
await p.evaluate(() => document.querySelector('.doors button').click()); await wait(1500); await p.evaluate(() => [...document.querySelectorAll('.sheet .all button')].find((b) => /Journal/.test(b.innerText)).click());
// this phone is a guest's: the journal says so and shows nothing
await until(() => p.evaluate(() => /did not open|Add a trade/.test([...document.querySelectorAll('.sheet')].pop().innerText)), 25000, 'the journal answers'); await wait(700); shot('journal'); back(); await wait(700); back(); await wait(700);
// The chart and the feed are reached from inside the five tabs.
check(await p.evaluate(() => [...document.querySelectorAll('.gauge.call .bar')].length >= 3 && [...document.querySelectorAll('.gauge.call .bar')].every((x) => x.offsetWidth > 100)), 'the calls show their bars');
const tab = (t) => p.evaluate((x) => (x === 'Chart' || x === 'Feed' ? window.__go(x.toLowerCase()) : window.__go({ Calendar: 'cal', Numbers: 'num', Markets: 'mkt' }[x] || x.toLowerCase())), t);
await tab('Calendar'); await until(() => p.evaluate(() => document.querySelectorAll('.rel').length > 5), 25000, 'the calendar'); await wait(1200); shot('calendar');
check(await p.evaluate(() => /7:30 AM/.test(document.querySelector('.scroller').innerText)), 'the calendar speaks Chicago time');
await p.evaluate(() => document.querySelector('.rel').click()); await wait(3500); shot('release');
back(); await wait(900);
check(await p.evaluate(() => !document.querySelector('.sheet') && document.querySelector('nav.bar .on').innerText.trim() === 'Calendar'), 'back closes the release and stays on the calendar');
const choose = async (l, t) => { await p.evaluate((x) => { document.querySelector('.tab.on').scrollTo(0, 0); document.querySelector(`.tab.on .chip.pick[aria-label^="${x}"]`).click(); }, l); await wait(600); await p.evaluate((x) => [...document.querySelectorAll('.low .row.pk')].find((e) => e.innerText.trim() === x).click(), t); await wait(300); };
const chip = (x, n = 0) => p.evaluate(([t, i]) => { document.querySelector('.tab.on').scrollTo(0, 0); [...document.querySelectorAll('.tab.on .hs')[i].querySelectorAll('.chip')].find((c) => c.innerText === t).click(); }, [x, n]);
await tab('Markets'); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .io').length > 8), 25000, 'the hottest themes'); await wait(900); shot('hot'); await p.evaluate(() => [...document.querySelectorAll('.tab.on .seg button')].find((b) => b.innerText === 'ETFs').click()); await wait(400); await p.evaluate(() => [...document.querySelectorAll('.tab.on .chip')].find((c) => c.innerText === 'Money in').click()); await wait(900); shot('hot-in');
await p.evaluate(() => [...document.querySelectorAll('.tab.on .seg button')].find((b) => b.innerText === 'Stocks').click()); await wait(400); await p.evaluate(() => [...document.querySelectorAll('.tab.on .chip')].find((c) => c.innerText === 'Most mentioned').click()); await wait(900); shot('hot-said'); await p.evaluate(() => document.querySelectorAll('.tab.on .io')[1].click()); await until(() => p.evaluate(() => !!document.querySelector('.sheet .big2')), 15000, 'one name people talk about'); await wait(1200); shot('hot-one'); back(); await wait(800);
await chip('Movers'); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .io').length > 15), 25000, 'what moves most'); await wait(1200); shot('movers'); await p.evaluate(() => [...document.querySelectorAll('.tab.on .seg button')].find((b) => b.innerText === 'Unusual').click()); await wait(900); shot('movers-unusual'); await p.evaluate(() => [...document.querySelectorAll('.tab.on .seg button')][0].click()); await chip('World'); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .io').length > 40), 25000, 'the world markets'); await wait(1500); shot('world');
await chip('Asset classes'); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .io').length > 15), 20000, 'the asset classes'); await wait(1200); shot('assets');
await chip('In a fall'); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .io').length > 12), 20000, 'the fall'); await wait(1200); shot('fall'); await p.evaluate(() => document.querySelector('.tab.on').scrollTo(0, 640)); await wait(900); shot('fall-2');
check(await p.evaluate(() => { const st = parseInt(getComputedStyle(document.documentElement).getPropertyValue('--st'), 10), t = document.querySelector('.tab.on'); return st > 10 && t.scrollTop > 300 && Math.abs(t.getBoundingClientRect().top - st) < 1.5; }), 'a scrolled page stops under the row of the clock');
await chip('Fallen giants'); await many('.tab.on .io', 20, 25000, 'the fallen giants'); await wait(1200); shot('giants'); await p.evaluate(() => document.querySelector('.tab.on').scrollTo(0, 900)); await wait(700); shot('giants-2'); await p.evaluate(() => document.querySelectorAll('.tab.on .io')[1].click()); await many('.sheet .plt svg', 1, 20000, 'one fallen giant'); await wait(900); shot('giants-one'); back(); await wait(700);
await chip('Stocks'); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .io').length > 30), 20000, 'the stocks'); await wait(1200); shot('stocks'); await choose('Rank by', 'Forward P/E'); await wait(1000); shot('stocks-pe');
await p.evaluate(() => document.querySelectorAll('.tab.on .card .row')[2].click()); await until(() => p.evaluate(() => document.querySelectorAll('.sheet .row').length > 12), 20000, 'one stock'); await until(() => p.evaluate(() => !!document.querySelector('.sheet .line canvas')), 30000, 'the line of the day'); await wait(1200); shot('stock'); back(); await wait(900); await choose('Rank by', 'Returns');
await chip('ETFs'); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .card .row').length > 30), 20000, 'the ETFs'); await wait(1200); shot('etfs'); await choose('Rank by', 'Money in and out'); await wait(1000); shot('etfs-flow'); await choose('Rank by', 'Largest');
await chip('Crypto'); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .io').length > 18), 20000, 'crypto'); await wait(1200); shot('coins'); await chip('Economies'); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .io').length > 20), 20000, 'the economies'); await wait(1500); shot('economies'); await chip('Central bank rate', 1); await wait(1200); shot('economies-rate'); await chip('Growth', 1);
await chip('Money in and out'); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .io').length > 12), 20000, 'money in and out'); await wait(1200); shot('flows'); await chip('Big managers', 1); await wait(2500); shot('flows-managers'); await chip('Insiders', 1); await wait(1500); shot('flows-insiders'); await chip('Futures traders', 1); await wait(1200); shot('flows-futures'); await chip('Funds', 1);
await chip('ICE BofA bonds'); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .nr').length > 8), 20000, 'the bond indexes'); await wait(1200); shot('credit');
await p.evaluate(() => document.querySelectorAll('.tab.on button.nr')[5].click()); await until(() => p.evaluate(() => !!document.querySelector('.sheet .plt svg')), 20000, 'one bond index'); await wait(1200); shot('index'); back(); await wait(800);
await tab('Maps'); await until(() => p.evaluate(() => !!document.querySelector('.tab.on canvas')), 25000, 'the heat map'); await wait(1500); shot('maps');
await p.evaluate(() => [...document.querySelectorAll('.tab.on .chip')].find((c) => c.innerText === 'All markets').click()); await wait(900); shot('maps-all');
await p.evaluate(() => [...document.querySelectorAll('.tab.on .chip')].find((c) => c.innerText === 'Pictures').click()); await until(() => p.evaluate(() => !!document.querySelector('.pic[data-state="drawn"] .jev-card svg')), 30000, 'a picture drawn by the site\'s own kit'); await wait(1200); shot('pictures');
await p.evaluate(() => document.querySelector('.tab.on').scrollBy(0, 1500)); await wait(2500); shot('pictures-2'); await p.evaluate(() => document.querySelector('.tab.on .chip').click()); await wait(600);
await tab('Numbers'); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .gauge.call').length === 10), 25000, 'the daily calls'); await wait(1200); shot('numbers');
await p.evaluate(() => [...document.querySelectorAll('.tab.on .chip')].find((c) => c.innerText === 'Key numbers').click()); await until(() => p.evaluate(() => document.querySelectorAll('.nr').length > 35), 25000, 'the key numbers'); await wait(900); shot('key');
await p.evaluate(() => document.querySelectorAll('.nr')[1].click()); await until(() => p.evaluate(() => !!document.querySelector('.sheet .plt svg')), 20000, 'the line of one number'); await wait(900); shot('number'); back(); await wait(700);
const pick = (q, t) => p.evaluate(([x, y]) => [...document.querySelectorAll(x)].find((e) => e.innerText.includes(y)).click(), [q, t]);
await chip('S&P 500 signs'); await many('.tab.on .nr', 40, 20000, 'the signs for the S&P 500'); await wait(900); shot('signs'); await p.evaluate(() => document.querySelector('.tab.on .nr').click()); await many('.sheet .plt svg', 1, 20000, 'one sign'); await wait(900); shot('sign'); back(); await wait(700);
await chip('Money markets'); await many('.tab.on .plt svg', 1, 25000, 'the money markets'); await wait(1200); shot('money-markets'); await p.evaluate(() => document.querySelector('.tab.on').scrollTo(0, 1150)); await wait(700); shot('money-markets-2'); await p.evaluate(() => document.querySelectorAll('.tab.on .card .row')[4].click()); await many('.sheet .plt svg', 1, 20000, 'one short rate'); await wait(900); shot('money-markets-one'); back(); await wait(700);
await chip('Repo and SOFR'); await many('.tab.on .plt svg', 5, 25000, 'the repo market'); await wait(1200); shot('repo'); await p.evaluate(() => document.querySelector('.tab.on').scrollTo(0, 700)); await wait(700); shot('repo-spikes');
await chip('Fed lending'); await many('.tab.on .io', 4, 20000, 'the Fed\'s lending'); await wait(1200); shot('fed-lending');
for (const [n, k] of [['Repo loans', 3], ['Discount window', 2], ['Dollar swaps', 1], ['Emergency programs', 1]]) { await pick('.tab.on .io', n); await many('.sheet .plt svg', k, 20000, n); await wait(1000); shot('fed-' + n.split(' ')[0].toLowerCase()); await p.evaluate(() => document.querySelector('.sheet .scroll').scrollTo(0, 720)); await wait(600); shot('fed-' + n.split(' ')[0].toLowerCase() + '-2'); back(); await wait(800); }
await chip('Fed buying'); await many('.tab.on .plt svg', 1, 20000, 'the Fed\'s buying'); await wait(1000); shot('fed-bought'); for (const n of ['At auctions', 'By the Treasury']) { await pick('.tab.on .seg button', n); await wait(1500); shot('fed-' + n.split(' ').pop().toLowerCase()); }
await chip('Fed holdings'); await many('.tab.on .nr', 4, 20000, 'what the Fed owns'); await wait(1000); shot('fed-owns'); await p.evaluate(() => document.querySelectorAll('.tab.on .nr')[1].click()); await many('.sheet .plt svg', 2, 20000, 'one holding'); await wait(900); shot('fed-owns-one'); back(); await wait(700);
await tab('Money'); await until(() => p.evaluate(() => document.querySelectorAll('.sale').length > 1), 25000, 'the auctions'); await wait(1200); shot('auctions'); await chip('Yields', 1); await until(() => p.evaluate(() => document.querySelectorAll('.tab.on .io').length === 11), 20000, 'the yields'); await wait(1500); shot('yields'); await p.evaluate(() => document.querySelectorAll('.tab.on .io')[8].click()); await until(() => p.evaluate(() => !!document.querySelector('.sheet .plt svg')), 20000, 'the 10-year since 1996'); await wait(1000); shot('yield'); back(); await wait(800);
await tab('News'); await until(() => p.evaluate(() => document.querySelectorAll('.hl').length > 5), 40000, 'the headlines'); await wait(2000); shot('news');
await tab('Share'); await until(() => p.evaluate(() => document.querySelectorAll('.rp').length > 5), 25000, 'the charts ready to post');
await p.evaluate(() => document.querySelector('.rp').click()); await until(() => p.evaluate(() => !!document.querySelector('.sheet img.shot')), 15000, 'a picture to post'); await wait(800); shot('post');
await p.evaluate(() => document.querySelector('.sheet .btn.x').click()); await wait(3000); shot('post-where');
check(/Chooser|Resolver|intentresolver/i.test(top()), "Post opens the phone's share list"); back(); await wait(1200); back(); await wait(900);
await tab('Today'); await wait(800); await tab('Chart'); await wait(6000); shot('chart');
check(await p.evaluate(() => !document.querySelector('.plot .wait')), 'the chart draws');
const [bx, by, bw, bh, d] = await p.evaluate(() => { const r = document.querySelector('.plot').getBoundingClientRect(); return [r.left, r.top, r.width, r.height, devicePixelRatio]; });
const at = (x, y) => `${Math.round((bx + bw * x) * d)} ${Math.round((by + bh * y) * d)}`;
sh(`input swipe ${at(0.3, 0.4)} ${at(0.8, 0.4)} 300`); await wait(900); shot('chart-moved');
await p.evaluate(() => document.querySelector('[aria-label="Full screen"]').click()); await wait(2500); shot('chart-turned');
check(await p.evaluate(() => innerWidth > innerHeight), 'full screen turns the phone');
check(await p.evaluate(() => document.querySelector('.plot').getBoundingClientRect().height > innerHeight * 0.55), 'and the chart takes most of it');
const turned = await p.evaluate(() => { const g = getComputedStyle(document.documentElement), r = document.querySelector('.plot').getBoundingClientRect(); return JSON.stringify({ sl: g.getPropertyValue('--sl'), sr: g.getPropertyValue('--sr'), left: r.left, right: innerWidth - r.right, angle: screen.orientation.angle }); });
check(JSON.parse(turned).right >= 40, 'and leaves the three buttons their strip ' + turned);
back(); await wait(2500);
check(await p.evaluate(() => innerWidth < innerHeight), 'the back button turns it back');
await p.evaluate(() => document.querySelector('.ch .sy').click()); await wait(1500);
const mid = (q) => p.evaluate((s) => { const r = document.querySelector(s).getBoundingClientRect(); return [Math.round((r.left + r.width / 2) * devicePixelRatio), Math.round((r.top + Math.min(30, r.height / 2)) * devicePixelRatio)].join(' '); }, q);
sh('input tap ' + await mid('.find input')); await wait(1500); sh('input text NVDA'); await wait(3500); shot('search');
check(await p.evaluate(() => /NVIDIA/i.test(document.querySelector('.sheet').innerText)), 'typing finds NVIDIA');
await p.evaluate(() => [...document.querySelectorAll('.sheet .row')].find((r) => /NVDA/.test(r.innerText)).click()); await wait(5000); shot('nvda');
back(); await wait(1200);
check(await p.evaluate(() => document.querySelector('nav.bar .on').innerText.trim() === 'Today'), 'back goes to Today');
check(top().includes('.Main'), 'and the app is still in front');

// 4. sharing
await tab('Chart'); await wait(2500);
await p.evaluate(() => document.querySelector('.kit .go').click()); await wait(2500); shot('share');
if (process.env.SEAT) {
  await p.evaluate(() => { const t = document.querySelector('.sheet textarea'); t.value = 'Test from the phone'; t.dispatchEvent(new Event('input', { bubbles: true })); t.scrollIntoView({ block: 'center' }); }); await wait(500);
  sh('input tap ' + await mid('.sheet textarea')); await wait(2000); shot('share-keyboard');
  const kb = await p.evaluate(() => ({ keys: parseInt(getComputedStyle(document.documentElement).getPropertyValue('--kb'), 10), end: document.activeElement.getBoundingClientRect().bottom, high: innerHeight }));
  check(kb.keys > 100 && kb.end <= kb.high - kb.keys + 4, 'the keyboard leaves the text in sight: ' + JSON.stringify(kb));
  sh('input keyevent 111'); await wait(900);
  await p.evaluate(() => [...document.querySelectorAll('.sheet .btn')].find((b) => /feed/.test(b.innerText)).click());
  await until(() => p.evaluate(() => /Test from the phone/.test((document.querySelector('.tab.on') || {}).innerText || '')), 25000, 'the shared chart on the feed');
  await wait(2500); shot('feed');
  check(await p.evaluate(() => !!document.querySelector('.post img')), 'the picture is on the feed, over the real address');
  await p.evaluate(() => document.querySelector('.th').click()); await wait(1500);
  check(await p.evaluate(() => document.querySelector('.th .n').innerText === '1'), 'a thumb counts');
}
await call('share', { image: 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==', name: 'x.png', text: 'My view' }); await wait(3000); shot('share-sheet');
check(/Chooser|Resolver|intentresolver/i.test(top()), "the phone's share sheet opens"); back(); await wait(1200);
// 5. told while the app is closed
sh(`pm grant ${APP} android.permission.POST_NOTIFICATIONS`);
await call('alerts', { list: [{ id: 'a1', sym: 'BTC-USD', name: 'Bitcoin', op: 'up', px: 1, stock: false }, { id: 'a2', sym: 'ETH-USD', name: 'Ether', op: 'up', px: 99999999, stock: false }, { id: 'a3', sym: 'GC=F', name: 'Gold', op: 'up', px: 1, stock: false }, { id: 'a4', sym: 'CL=F', name: 'Oil', op: 'dn', px: 100000, stock: false }] });
if (process.env.FRIEND) {
  const ask = (op, a) => fetch(process.env.FLOOR, { method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + process.env.FRIEND }, body: JSON.stringify({ op, ...a }) }).then((r) => r.json());
  const f = await ask('feed', { sort: 'new' });
  if (f.list && f.list[0]) await ask('say', { id: f.list[0].id, text: 'A friend was here' });
}
sh('input keyevent 3'); await wait(1500); sh(`cmd jobscheduler run -f ${APP} 7`);
const told = (re) => re.test(sh('dumpsys notification --noredact'));
await until(() => told(/Bitcoin is above/), 40000, 'the price notification'); await wait(4000);
check(!told(/Ether is above/), 'an alert that was not reached stays quiet');
const both = () => told(/Gold is above/) && told(/Oil is below/);
for (let i = 0; i < 12 && !both(); i++) await wait(2500);
if (!both()) { sh(`cmd jobscheduler run -f ${APP} 7`); }     // a price source can be silent once: the phone asks again every 15 minutes
check(!!await until(both, 30000, 'the alerts on gold and oil, asked again'), 'alerts on gold and oil go off too: a few days of a future have bars');
if (process.env.FRIEND) check(told(/A friend was here/), 'a message on a shared chart is told while the app is closed');
sh('cmd statusbar expand-notifications'); await wait(1800); shot('notifications'); sh('cmd statusbar collapse');
start('-a', 'open.1', '--es', 'sym', 'BTC-USD'); await wait(5000); shot('from-notification');
check(await p.evaluate(() => /Bitcoin/i.test((document.querySelector('.ch .sy') || {}).innerText || '')), 'a tapped price alert opens its chart');
sh("am start -W -a android.intent.action.VIEW -d 'ai.justhodl.app://signin?code=made-up'"); await wait(4000);
check(top().includes('.Main'), 'the way back from the sign-in reaches the app');

// 5b. large words, as set in the phone's own settings: nothing is cut off at the side and nothing stands on something else
sh('settings put system font_scale 1.3'); await wait(1500); sh(`am force-stop ${APP}`); await wait(800); start(); await wait(6000); p = await page();
await until(() => p.evaluate(() => /^\d,\d{3}\./.test((document.querySelector('.hero .v') || {}).innerText || '')), 45000, 'Today in large words');
const cut = () => p.evaluate(() => { const o = []; for (const e of document.querySelectorAll('.tab.on *, nav.bar *')) { const r = e.getBoundingClientRect(); if (r.width && r.right > innerWidth + 2 && !e.closest('.hs,.strip,.pens,svg,canvas,.lw')) o.push(e.className + ' ' + Math.round(r.right)); } for (const e of document.querySelectorAll('.tab.on button b, nav.bar span, .rng button, .pills button, .kit span, .fig b')) if (e.scrollWidth > e.clientWidth + 2 && getComputedStyle(e).textOverflow !== 'ellipsis' && getComputedStyle(e).display !== 'inline') o.push('cut: ' + e.innerText.slice(0, 20)); return o.slice(0, 6); });
for (const t of ['Today', 'Calendar', 'Markets', 'Maps', 'Numbers', 'Money', 'News', 'Share', 'Chart']) { await tab(t); await wait(t === 'Chart' ? 5000 : 2500); shot('large-' + t.toLowerCase()); const c = await cut(); check(!c.length, `large words: ${t} fits ${c.join(' | ')}`); }
sh('settings put system font_scale 1.0'); await wait(1500); sh(`am force-stop ${APP}`); await wait(800); start(); await wait(6000); p = await page();

// 5c. a page of YouTube behind the screens (Khalid, 2026-12-28: "Yes add it to my phone"): made-up pages stand in for it, nothing here opens YouTube
for (const f of ['watch', 'playlist', 'results', 'channel']) adb('push', `../desktop/test/fixtures/video/${f}.html`, `/data/local/tmp/${f}.html`);
adb('push', '../desktop/test/fixtures/video/timedtext.json', '/data/local/tmp/timedtext.json');
sh(`chmod 644 /data/local/tmp/*.html /data/local/tmp/*.json; run-as ${APP} mkdir -p files/tube; for f in watch.html playlist.html results.html channel.html timedtext.json; do run-as ${APP} cp /data/local/tmp/$f files/tube/$f; done`);
{
  const t = (f, ...a) => p.evaluate(([g, b]) => window.__tube[g](...b), [f, a]), r = {};
  for (const [k, ...a] of [['read', 'capt0000001'], ['read', 'mute0000001'], ['read', 'advt0000001'], ['read', 'rows0000001'], ['read', 'dubb0000001'], ['read', 'span0000001'], ['read', 'bots0000001'], ['list', 'PLmacromacro123wxyz', []], ['list', '@fedguy', []], ['list', 'PLshutshutshut1wxyz', []], ['find', 'fed guy']]) { const n = k + ' ' + a[0]; r[n] = await t(k, ...a).catch((e) => ({ err: String(e.message).slice(0, 200) })); console.log('     ' + n + ' ' + JSON.stringify(r[n]).slice(0, 260)); }
  check(r['read capt0000001'].stage === 'done' && /Bank reserves/.test(JSON.stringify(r['read capt0000001'].segs)), 'a video is written out on the phone');
  check(r['read advt0000001'].how === 'transcript list', 'while adverts run, the written transcript beside the video is read');
  check((r['read rows0000001'].segs || []).map((x) => x[2]).join('|') === 'The baker opens at six|7 seconds is all it takes|to sell the first loaf|and then it is quiet', 'no spoken row times in the text');
  check(r['read dubb0000001'].lang === 'en' && !r['read dubb0000001'].translated && r['read span0000001'].translated === 'es' && /Bank reserves/.test(JSON.stringify([r['read dubb0000001'].segs, r['read span0000001'].segs].map((x) => x && x[0]))), 'a dubbed video in its own English, a Spanish one translated');
  check(r['read mute0000001'].kind === 'silent' && r['read bots0000001'].kind === 'bot', 'one without captions is left for the computer, a robot question stops it');
  check(r['list PLmacromacro123wxyz'].items?.length === 3 && r['list @fedguy'].items?.length === 4 && /^UU/.test(r['list @fedguy'].as) && r['list PLshutshutshut1wxyz'].kind === 'shut', 'a playlist and a whole channel are read to the end, a private one says so');
  check(r['find fed guy'].matches?.length === 3, 'a channel is found by its name');
  const e = await p.evaluate(() => new Promise((ok) => { let got = null; window.__tube.list('PLmacromacro123wxyz', [], async (x) => { got = x; }).then((l) => ok({ first: got && got.items.length, all: l.items && l.items.length })); })); check(e.first > 0 && e.all === 3, 'the first rows of a list are handed over at once ' + JSON.stringify(e));
  const w = t('read', 'capt0000002'); await wait(300); sh('input keyevent 3'); const gone = await w.catch(() => ({ kind: 'stopped' })); await wait(1500); start(); await wait(2000); check(['stopped', undefined].includes(gone.kind), 'leaving the app ends the page: ' + (gone.kind || 'it was done before'));
}
// 5c2. the same while the app is closed and the screen is dark (Khalid, 2026-12-30): on the charger Android opens the reading page out of sight
{
  const pages = async () => { const v = await device.webView({ pkg: APP }); const x = await v.page(); return x.context().pages(); }, dark = () => /mWakefulness=(Asleep|Dozing)/.test(sh('dumpsys power | grep -m1 mWakefulness='));
  await p.evaluate(() => localStorage.setItem('jh:tubeStay', 'true')); check(await call('behind', { on: true, data: true }) === true, 'the phone can go on while the app is closed');
  sh('dumpsys battery set ac 1'); sh('dumpsys battery set status 2'); sh('dumpsys battery set level 90'); sh('input keyevent 3'); await wait(1500); sh('input keyevent 223'); await wait(1500); check(dark(), 'the screen is dark'); sh(`cmd jobscheduler run -f ${APP} 10`); await wait(5000);
  const far = await until(async () => (await pages()).find((x) => /behind=1/.test(x.url())), 40000, 'the page out of sight');
  if (far) {
    const alive = (x) => x.evaluate(() => new Promise((ok) => { let n = 0; const t = performance.now(), f = () => { n++; if (performance.now() - t < 2000) requestAnimationFrame(f); }; requestAnimationFrame(f); setTimeout(() => ok({ hidden: document.hidden, frames: n, wide: innerWidth, high: innerHeight }), 2500); }));
    const a = await alive(far); console.log('     out of sight: ' + JSON.stringify(a)); check(!a.hidden && a.frames > 5, 'the page out of sight is awake with the screen dark');
    const t = (f, ...b) => far.evaluate(([g, c]) => window.__tube[g](...c), [f, b]), w = t('read', 'advt0000001'); await wait(2500); const yt = (await pages()).find((x) => /youtube\.com/.test(x.url())); if (yt) console.log('     its page of YouTube: ' + JSON.stringify(await alive(yt).catch((e) => e.message.slice(0, 80)))); console.log('     ' + JSON.stringify(await w).slice(0, 160));
    const v = await t('read', 'capt0000001'), l = await t('list', '@fedguy', []); check(dark() && v.stage === 'done' && /Bank reserves/.test(JSON.stringify(v.segs)) && l.items?.length === 4, 'a video and a whole channel are read with the screen dark');
  }
  sh('input keyevent 224'); sh('wm dismiss-keyguard'); await wait(1000); start(); await wait(4000); check(!(await pages()).some((x) => /behind=1/.test(x.url())), 'opening the app ends it'); p = await page();
  sh('input keyevent 3'); await wait(1500); check(/JOB #.*10:.*ai\.justhodl\.app\/\.Behind|\/10: .*Behind/.test(sh(`dumpsys jobscheduler | grep Behind || true`)), 'closing it plans the next round');
  await p.evaluate(() => localStorage.removeItem('jh:tubeStay')); sh('dumpsys battery reset'); start(); await wait(2500); p = await page(); check(!crashes().length, 'nothing crashed ' + crashes().slice(0, 3).join(' | ').slice(0, 300));
}
adb('shell', `am start -W -a android.intent.action.SEND -t text/plain --es android.intent.extra.TEXT 'https://youtu.be/capt0000001?si=x' -n ${APP}/.Main`); await wait(2500); check(top().includes('.Main') && !crashes().length, 'a link shared from another app opens this one'); shot('shared');

// 5d. a newer version is offered on the first screen, although it was announced before any page listened (his phone, 2026-12-28)
const NEXT = JSON.parse(sh(`dumpsys package ${APP} | grep -m1 versionCode=`).match(/versionCode=(\d+)/)[1]) + 1, code = () => +(sh(`dumpsys package ${APP} | grep -m1 versionCode=`).match(/versionCode=(\d+)/) || [0, 0])[1];
const offer = () => { writeFileSync('/tmp/latest.json', JSON.stringify({ version: '2.0.' + (NEXT - 1000), code: NEXT, apk: 'data/desktop/phone/x.apk', sha256: createHash('sha256').update(readFileSync('out/checked-next.apk')).digest('hex') })); adb('push', '/tmp/latest.json', '/data/local/tmp/latest.json'); adb('push', 'out/checked-next.apk', '/data/local/tmp/next.apk'); sh(`chmod 644 /data/local/tmp/latest.json /data/local/tmp/next.apk; run-as ${APP} mkdir -p files/next; run-as ${APP} cp /data/local/tmp/latest.json files/next/latest.json; run-as ${APP} cp /data/local/tmp/next.apk files/next/JustHodl.apk`); };
offer(); sh(`am force-stop ${APP}`); await wait(800); start(); await wait(5000); p = await page(); await tab('Today');
check(!!await until(() => says('Version 2\\.0\\.\\d+ is ready'), 20000, 'the offer of a new version'), 'a newer version is offered on the first screen'); shot('update-offered');
sh(`run-as ${APP} rm -r files/next`);

// 6. no signal, then a newer file over the old one
await tab('Today'); await wait(3000);
sh('cmd connectivity airplane-mode enable'); await wait(3000); sh(`am force-stop ${APP}`); await wait(800); start(); await wait(7000);
p = await page();
await until(() => p.evaluate(() => document.querySelectorAll('.gauge.call').length === 4 && !!document.querySelector('.next.lead')), 30000, 'Today without a signal'); await wait(3000); shot('no-signal');
check(await p.evaluate(() => document.querySelectorAll('.ht').length >= 12 && document.querySelectorAll('.now b').length >= 9 && !!document.querySelector('.line canvas') && /^\d,\d{3}\./.test(document.querySelector('.hero .v').innerText)), 'without a signal the last figures stay on screen');
await tab('Calendar'); await wait(2500); shot('no-signal-calendar');
check(await p.evaluate(() => document.querySelectorAll('.rel').length > 5), 'the calendar too');
sh('cmd connectivity airplane-mode disable'); await wait(4000);
adb('install', '-r', 'out/checked.apk'); start(); await wait(6000); p = await page();
check(await p.evaluate(() => JSON.parse(localStorage.getItem('jh:stars')).length === 3), 'installing over it keeps the list');
// 7. signing in for real, as somebody who is not the owner: in, but no further than a closed feed
if (process.env.GUEST) {
  sh(`pm clear ${APP}`); start(); await wait(7000); p = await page();
  const press = (t) => p.evaluate((x) => [...document.querySelectorAll('button')].filter((b) => b.innerText.trim() === x).pop().click(), t);
  await press('Sign in'); await wait(900); await press('Use your e-mail'); await wait(700);
  await p.evaluate(([m, w]) => { for (const [l, v] of [['E-mail', m], ['Password', w]]) { const i = document.querySelector(`[aria-label="${l}"]`); i.value = v; i.dispatchEvent(new Event('input', { bubbles: true })); } }, [process.env.GUEST, process.env.GUEST_WORD]); await wait(500);
  await press('Sign in');
  await until(() => says('Not open yet'), 25000, 'the closed feed after a real sign-in'); await wait(800); shot('somebody-else');
  check(await p.evaluate(() => [...document.querySelectorAll('nav.bar button')].map((b) => b.innerText.trim()).join() === 'Feed,Chart,You'), 'somebody else who signs in sees no page of the system');
}
// 7b. it renews itself: he leaves the app, nobody taps anything, and the next version is in
{
  sh(`appops set ${APP} REQUEST_INSTALL_PACKAGES allow`); offer(); start(); await wait(5000);
  const before = code(); sh(`cmd jobscheduler run -f ${APP} 9 || true`); await wait(6000); check(code() === before, 'while the app is on the screen it is left alone');
  sh('input keyevent 3'); await wait(2500); console.log("     " + sh(`cmd jobscheduler run -f ${APP} 8 || true`).trim());
  check(!!await until(() => code() === NEXT, 60000, 'the next version by itself'), `it renewed itself without a tap: ${before} to ${code()}`); shot('renewed');
  start(); await wait(6000); p = await page(); check(top().includes('.Main') && !(await says('is ready')), 'and starts as the new one');
}
const mem = /TOTAL PSS:\s+(\d+)/.exec(sh(`dumpsys meminfo ${APP}`));
console.log('     memory', mem ? Math.round(mem[1] / 1024) + ' MB' : '?');
check(!crashes().length, 'nothing crashed ' + crashes().slice(0, 3).join(' | '));
if (crashes().length) console.log(adb('logcat', '-d', '-b', 'crash').split('\n').slice(0, 45).join('\n'));   // where it happened
check(!errors.length, 'no script errors ' + errors.slice(0, 4).join(' | '));
// 8. pages of the site inside the app, a light one and a full one. Last, because the pretend phone itself (drawing without a
// graphics chip) has died on the full one: then the run says so and that step counts as not tried, never as passed.
let dead = '';
try {
  for (const [u, t] of [['downloads.html', 'Downloads'], ['flow-dates.html', 'Flow dates'], ['compare-graphs.html', 'Compare graphs'], ['macro-maps.html', 'World map'], ['market-calendar.html', 'Week ahead'], ['world-curves.html', 'Yield curves']]) {
    dead = t;
    await call('site', { url: 'https://justhodl.ai/' + u, title: t }); await wait(9000); shot('site-' + u.split('.')[0]);
    check(top().includes('.Site'), 'a page of the site opens inside the app: ' + t); back(); await wait(1500);
    check(top().includes('.Main') && !crashes().length, 'and back closes it');
  }
  dead = '';
} catch (e) {
  if (!/no devices|not found|offline|closed/i.test(String(e.stderr) + e.message)) throw e;
  console.log(`NOT TRIED: the pretend phone itself stopped while it showed the page ${dead}`);
}
if (!dead) await device.close();
console.log(bad.length ? '\nPROBLEMS\n' + bad.join('\n') : '\nall good');
process.exit(bad.length ? 1 : 0);
