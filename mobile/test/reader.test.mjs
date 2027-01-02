// What a visit does with the videos that wait, with a made-up YouTube and store (Khalid, 2026-12-28: his channel stayed "Not read yet", because a
// video with adverts stood before it and JustHodl was closed before the channel's turn).
import test from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { build } from 'esbuild';
const REPO = path.join(path.dirname(fileURLToPath(import.meta.url)), '../..'), wait = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (f, ms = 15000) => { const t = Date.now(); while (!f()) { if (Date.now() - t > ms) throw new Error('waited in vain for ' + f); await wait(50); } };
const code = (await build({ entryPoints: [path.join(REPO, 'mobile/ui/src/lib/reader.js')], bundle: true, write: false, format: 'iife', globalName: 'R', plugins: [{ name: 'made-up', setup(b) {
  b.onResolve({ filter: /^text:/ }, (a) => ({ path: a.path.slice(5), namespace: 'text' })); b.onLoad({ filter: /.*/, namespace: 'text' }, async (a) => ({ contents: a.path, loader: 'text' }));
  b.onResolve({ filter: /^desk\// }, (a) => ({ path: path.join(REPO, 'desktop/src', a.path.slice(5) + '.js') }));
  b.onResolve({ filter: /^preact\/hooks$/ }, () => ({ path: 'hooks', namespace: 'x' })); b.onResolve({ filter: /\.\/(native|auth)\.js$/ }, () => ({ path: 'phone', namespace: 'x' }));
  b.onLoad({ filter: /^hooks$/, namespace: 'x' }, () => ({ contents: 'export const useEffect=0,useState=0;' })); b.onLoad({ filter: /^phone$/, namespace: 'x' }, () => ({ contents: 'export const native=(...a)=>window.phone(...a),token=async()=>"t";' }));
} }] })).outputFiles[0].text;
const UU = 'UU' + 'a'.repeat(22), row = (i) => ['chan000000' + i, 'Title ' + i, '', 60];
// a visit: what stands in localStorage from before, the store's answer, and what YouTube's page says at each look
function visit(kept, next, queue, page) {
  const w = { log: [], url: '', looks: 0, hidden: false, back: [] };
  const doc = { hidden: false, addEventListener: (n, f) => w.back.push(f), removeEventListener() {} };
  const phone = async (what, a) => {
    if (what === 'info') return { version: '2.0.99' };
    if (what === 'post') { const b = a.body && JSON.parse(a.body); if (b) w.log.push(b); else w.log.push({ get: a.url.split('?')[1] }); return { status: 200, body: JSON.stringify(b ? { ok: true } : { next, queue, seen: {} }) }; }
    if (a.do === 'net') return { metered: false };
    if (a.do === 'awake') { w.awake = a.on; return true; }
    if (a.do === 'open') { w.url = a.url; w.looks = 0; w.log.push({ open: a.url.replace('https://www.youtube.com/', '') }); return true; }
    if (a.do === 'js') { if (/^__jhList.sofar/.test(a.code)) return JSON.stringify({ title: 'x', items: [row(1), row(2)] }); return JSON.stringify(page(w.url, w.looks++)); }
    return true;
  };
  const R = new Function('window', 'document', 'localStorage', 'setTimeout', 'console', code + ';return R;')({ phone }, doc, { getItem: (k) => kept[k] ?? null, setItem: (k, v) => { kept[k] = v; }, removeItem: (k) => { delete kept[k]; } }, (f, ms) => { const t = setTimeout(f, ms); t.unref(); return t; }, { warn: (t) => w.log.push({ warn: t }) });
  w.leave = () => { doc.hidden = true; }; w.R = R; R.start(); return w;
}
const did = (w, k) => w.log.findIndex((x) => k(x)), ad = { id: 'advt0000001', tried: 1, tries: 1, kind: 'advert', next: 1, asked: 1 };
const next = (look, items) => ({ n: items.length, items, read: [], look, find: [], pause: 0 }), look = [{ id: '@one', channel: true, known: [] }];
const tube = (url, n) => (/@one/.test(url) ? { stage: 'channel', id: 'UC' + 'a'.repeat(22), title: 'One' } : /playlist/.test(url) ? (n < 3 ? { stage: 'reading', n: 2 } : { stage: 'done', n: 3, title: 'Uploads', items: [row(1), row(2), row(3)] }) : /advt/.test(url) ? { stage: 'advert' } : { stage: 'done', meta: { id: 'chan0000001', title: 'Title 1' }, track: { lang: 'en' }, how: 'captions', segs: [[0, 1, 'a']] });

test('the channel comes before a link that failed; its first rows are kept at once, and the screen stays on meanwhile', async () => {
  const kept = {}, w = visit(kept, next(look, [{ id: 'chan0000001', title: 'Title 1' }]), [ad], tube);
  await until(() => w.awake === true); await until(() => did(w, (x) => x.save) > 0); w.leave();
  const first = did(w, (x) => x.page && x.page.more), all = did(w, (x) => x.page && !x.page.more); assert.ok(first > 0 && all > first && did(w, (x) => x.save) > all);
  assert.deepEqual([w.log[first].page.as, w.log[first].page.title, w.log[first].page.items.length], [UU, 'One', 2]); assert.equal(w.log[all].page.id, UU); assert.equal(w.log[all].page.items.length, 3);
  assert.equal(did(w, (x) => /advt/.test(x.open || '')), -1); assert.equal(kept['jh:tubeDid'], '""');
});
test('put away in the middle of the list: the store hears it at the next visit, which starts with a video', async () => {
  const kept = {}, slow = (u, n) => (/playlist/.test(u) ? { stage: 'reading', n: 2 } : tube(u, n)), w = visit(kept, next(look, []), [], slow);
  await until(() => did(w, (x) => x.page && x.page.more) > 0); w.leave(); await until(() => /list stopped/.test(kept['jh:tubeDid'] || ''), 5000);
  const v = visit(kept, next([{ id: UU, channel: true, known: [] }], [{ id: 'chan0000001', title: 'Title 1' }]), [], slow); await until(() => did(v, (x) => x.save) > 0); v.leave();
  assert.match(v.log[0].get, /&did=list%20stopped%20\d+s$/); assert.equal(did(v, (x) => /playlist/.test(x.open || '')), -1);
});
test('a link he just pasted comes first, but not twice in a row when the app was closed in the middle of it', async () => {
  const fresh = { id: 'advt0000001', next: 1, asked: 1 }, kept = {}, w = visit(kept, next(look, []), [fresh], tube);
  await until(() => did(w, (x) => /advt/.test(x.open || '')) > 0); assert.equal(did(w, (x) => /@one/.test(x.open || '')), -1); await wait(900); w.leave(); await until(() => /video stopped/.test(kept['jh:tubeDid'] || ''), 5000);
  const v = visit(kept, next(look, []), [fresh], tube); await until(() => did(v, (x) => x.page && !x.page.more) > 0); v.leave(); const again = did(v, (x) => /advt/.test(x.open || '')); assert.ok(again < 0 || again > did(v, (x) => x.page && !x.page.more));
  // the phone ended the app without a word: the next visit knows it all the same
  const dead = { 'jh:tubeBegan': JSON.stringify({ what: 'video', id: 'advt0000001', at: 1 }) }, z = visit(dead, next(look, []), [fresh], tube); await until(() => did(z, (x) => /@one/.test(x.open || '')) > 0); z.leave(); assert.match(z.log[0].get, /&did=video%20closed$/);
});
