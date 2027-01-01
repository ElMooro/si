'use strict';
// Khalid, 2026-12-27: "in brain when i type in a youtube url: it should extract the audio in writing from that video and allow me to
// copy it and it should be added automatically to my brain notes". YouTube turns cloud computers away, so the app opens the video
// itself, on his own connection, in a hidden window with a session of its own and no sound, and keeps the captions the player shows
// (shared/video-reader.js). A video nobody captioned is listened to while it plays and written out on this computer with a free
// speech model (writer/), at the speed it was spoken: at 1.5 times the speed the model made half as many mistakes again (desktop/measure).
// Afterwards the app listens to a captioned video too, as a second reading, and marks the numbers, names and tickers the two do not
// agree on (shared/transcript-check.js); the words themselves stay as they were. One video at a time. It signs in nowhere and answers no "are you a robot" question.
const path = require('path');
const fs = require('fs');
const { Readable } = require('stream');
const { ModelFiles } = require('./modelfiles');
const Check = require('../shared/transcript-check.js');
const { ID, LIST, NAMED, SHELF, due, saveOf, words, pace, work, names, lists } = require('../shared/list-work.js');
const inPage = require('../shared/in-page.js');

const YT = /(^|\.)(youtube\.com|youtube-nocookie\.com|ytimg\.com|googlevideo\.com|google\.com|gstatic\.com|ggpht\.com|googleapis\.com|doubleclick\.net)$/;
const WRITER = 'https://writer.justhodl.invalid/';
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.mjs': 'text/javascript', '.wasm': 'application/wasm' };
const LARGE = 'istupakov/parakeet-tdt-0.6b-v2-onnx', LARGE_BYTES = 6.8e8;
const SLEPT = 90 * 1000, SPEED = 1, KEEP_MS = 6 * 3600 * 1000;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

class Videos {
  // standIn: tests only, a folder whose watch.html answers for YouTube (and the writer then uses no speech model)
  // room(ear): why the speech models must wait now ('assistant', 'battery'), or ''. onHeavy(true|false): they take this computer's memory, or give it back.
  constructor({ BrowserWindow, session, net, libDir, modelDir, log, userAgent, standIn = null, realWriter = false, room = () => '', onHeavy = () => {}, memoryOf = () => 0 }) {
    Object.assign(this, { room, onHeavy, memoryOf, claimed: false, heavy: false });
    Object.assign(this, { BrowserWindow, session, net, libDir, log, userAgent, standIn, realWriter });
    this.better = false;                                                                        // his yes to the larger free speech model (kept with the list of his videos)
    this.jobs = new Map(); this.chain = Promise.resolve(); this.wins = new Set();
    this.model = net && modelDir ? new ModelFiles({ fetch: (u, o) => net.fetch(u, { ...o, credentials: 'omit' }), dir: modelDir, log }) : null;
    this.reader = fs.readFileSync(path.join(__dirname, '..', 'shared', 'video-reader.js'), 'utf8');
    this.lister = fs.readFileSync(path.join(__dirname, '..', 'shared', 'playlist-reader.js'), 'utf8');
  }

  // -> {stage:'done', meta, lang, auto, how, segs} or {stage:'refused', kind, why, meta}. The same video asked for twice is read once.
  // {listen:'only'}: captions are passed over and the sound is written out, for the check; a video he asks for himself goes first.
  read(id, opt = {}, onStep) {
    if (!ID.test(String(id))) return Promise.resolve({ stage: 'refused', kind: 'address', why: 'That is not a YouTube video.' });
    for (const [k, j] of this.jobs) if (j.over && Date.now() - j.over > KEEP_MS) this.jobs.delete(k);
    const ear = opt.listen === 'only', key = ear ? id + '/ear' : id, heard = ear && this.jobs.get(id);
    if (heard && heard.over && heard.result.how === 'listened' && heard.result.second.length) return heard.promise;                            // just listened to with both models
    if (!ear) for (const j of this.jobs.values()) if ((j.ear || (j.low && !opt.low)) && !j.over && j.id !== id) j.stopped = true;   // one he asks for himself goes before the checks, the playlists and the channels
    const had = this.jobs.get(key);
    if (had && (!had.over || (had.result.stage === 'done'))) { if (onStep && !had.over) { had.ears.add(onStep); onStep(had.at); } return had.promise; }
    const job = { id, ear, low: !!opt.low, ears: new Set(onStep ? [onStep] : []), at: { id, stage: 'waiting' }, stopped: false, over: 0, result: null };
    const say = (x) => { job.at = { id, ...x }; for (const f of job.ears) { try { f(job.at); } catch (e) { job.ears.delete(f); } } };
    this.jobs.set(key, job);
    // several of a playlist stand open beside each other; all else goes one after the other
    job.promise = (opt.beside ? Promise.resolve() : this.chain).then(() => (job.stopped ? { stage: 'refused', kind: 'stopped', why: 'Stopped.' } : this.run(job, opt, say)))
      .catch((e) => ({ stage: 'refused', kind: 'fault', why: 'The app could not read this video: ' + String(e && e.message || e).slice(0, 160) }))
      .then((r) => { job.result = r; job.over = Date.now(); job.ears.clear(); this.log(`video ${r.stage} ${r.kind || r.how || ''} ${r.segs ? r.segs.length + ' lines' : ''}`); return r; });
    if (!opt.beside) this.chain = job.promise.then(() => {});
    return job.promise;
  }
  // what listens to a video that is saved already makes room for what he waits for
  rush() { for (const j of this.jobs.values()) if (j.ear && !j.over) j.stopped = true; }
  // everything at once, when something hangs that never comes back: the next look begins with empty hands
  afresh() { for (const j of this.jobs.values()) j.stopped = true; for (const w of this.wins) if (!w.isDestroyed()) w.destroy(); this.wins.clear(); this.jobs.clear(); this.chain = Promise.resolve(); this.writing = null; this.claimed = false; this.weigh(); }
  stop(id) { const j = this.jobs.get(id) || this.jobs.get(id + '/ear'); if (j && !j.over) j.stopped = true; }
  state() { return [...this.jobs.values()].map((j) => ({ ...j.at, checking: j.ear, low: j.low, over: !!j.over, stage: j.over ? j.result.stage : j.at.stage })); }
  dispose() { for (const j of this.jobs.values()) j.stopped = true; for (const w of this.wins) if (!w.isDestroyed()) w.destroy(); this.wins.clear(); }

  // the memory is his coding practice's, his assistant's or the speech models': one at a time
  claim(on) { this.claimed = !!on; this.weigh(); }
  weigh() { const h = this.claimed || !!this.writing; if (h !== this.heavy) { this.heavy = h; try { this.onHeavy(h); } catch (e) { /* the app is closing */ } } }
  shut(writer) { if (!writer) return; const mb = Math.round(this.memoryOf(writer.w) / 1024); if (mb) this.log(`speech models used ${mb} MB at most`); if (!writer.w.isDestroyed()) writer.w.destroy(); this.writing = null; this.weigh(); }
  // the larger model's files, before the video is opened: {got, size} as they come
  async bringLarge(onStep) {
    if (!this.model || (this.standIn && !this.realWriter)) return;
    const t = setInterval(() => onStep && onStep(this.model.progress()), 5000);
    try { for (const f of ['vocab.txt', 'nemo128.onnx', 'decoder_joint-model.int8.onnx', 'encoder-model.int8.onnx']) if (!await this.model.get(LARGE + '/' + f)) throw new Error('not found: ' + f); } finally { clearInterval(t); }
  }
  window(ses) {
    const w = new this.BrowserWindow({ show: false, width: 1280, height: 800, skipTaskbar: true, focusable: false,
      webPreferences: { session: ses, contextIsolation: true, nodeIntegration: false, sandbox: true, backgroundThrottling: false, autoplayPolicy: 'no-user-gesture-required' } });
    w.webContents.setAudioMuted(true);
    w.webContents.setWindowOpenHandler(() => ({ action: 'deny' }));
    this.wins.add(w); w.on('closed', () => this.wins.delete(w));
    // what he has open himself goes first on the processor
    w.webContents.on('did-start-loading', () => { try { const pid = w.webContents.getOSProcessId(); if (pid) require('os').setPriority(pid, require('os').constants.priority.PRIORITY_BELOW_NORMAL); } catch (e) { /* not allowed here */ } });
    return w;
  }
  youtube() {
    if (this.ytSes) return this.ytSes;
    const s = this.session.fromPartition('persist:youtube');
    if (this.userAgent) s.setUserAgent(this.userAgent);
    s.setPermissionRequestHandler((wc, p, cb) => cb(false));
    s.on('will-download', (e) => e.preventDefault());
    if (this.standIn) s.protocol.handle('https', (rq) => this.stand(rq));
    return (this.ytSes = s);
  }
  stand(rq) {
    const u = new URL(rq.url), f = u.pathname === '/watch' ? 'watch.html' : u.pathname === '/playlist' ? 'playlist.html' : u.pathname === '/results' ? 'results.html' : /\/playlists$/.test(u.pathname) ? 'playlists.html' : /^\/@/.test(u.pathname) ? 'channel.html' : path.basename(u.pathname) === 'timedtext' ? 'timedtext.json' : path.basename(u.pathname);
    try { return new Response(fs.readFileSync(path.join(this.standIn, f)), { headers: { 'content-type': f.endsWith('.html') ? 'text/html' : f.endsWith('.wav') ? 'audio/wav' : 'application/json' } }); } catch (e) { return new Response('', { status: 404 }); }
  }
  // the writing page: its files come from the app, the speech model from this computer's disk (modelfiles.js), and nothing else is reachable
  writerSession() {
    if (this.wSes) return this.wSes;
    const s = this.session.fromPartition('persist:writer'), here = path.join(__dirname, '..');
    s.setPermissionRequestHandler((wc, p, cb) => cb(false));
    const own = { '/': path.join(here, 'writer', 'index.html'), '/writer.js': path.join(here, 'writer', 'writer.js'), '/parakeet.js': path.join(here, 'writer', 'parakeet.js'), '/listen-cut.js': path.join(here, 'shared', 'listen-cut.js'), '/transcript-check.js': path.join(here, 'shared', 'transcript-check.js') };
    s.protocol.handle('https', async (rq) => {
      const u = new URL(rq.url);
      if (u.origin + '/' === WRITER) {
        const model = /^\/models\/(.+)$/.exec(u.pathname);
        if (model) {
          const at = this.model ? await this.model.get(decodeURIComponent(model[1])) : null;
          return at ? new Response(Readable.toWeb(fs.createReadStream(at, { highWaterMark: 1 << 20 })), { headers: { 'content-type': 'application/octet-stream', 'content-length': String(fs.statSync(at).size) } }) : new Response('', { status: 404 });
        }
        const f = own[u.pathname] || (/^\/[\w.-]+\.(js|mjs|wasm)$/.test(u.pathname) ? path.join(this.libDir, path.basename(u.pathname)) : null);
        if (!f || !fs.existsSync(f)) return new Response('', { status: 404 });
        return new Response(fs.readFileSync(f), { headers: { 'content-type': TYPES[path.extname(f)], 'cross-origin-opener-policy': 'same-origin', 'cross-origin-embedder-policy': 'require-corp' } });
      }
      return new Response('', { status: 403 });
    });
    return (this.wSes = s);
  }
  async openWriter() {
    const w = this.window(this.writerSession()); this.writing = w; this.weigh();
    await w.loadURL(WRITER + '?' + (this.standIn && !this.realWriter ? 'stand=1' + (this.says ? '&says=' + encodeURIComponent(this.says) : '') : '') + (this.better ? '&big=1' : ''));
    return { w, look: async () => ({ ...JSON.parse(await w.webContents.executeJavaScript('jhWriter.look()')), ...(this.model ? this.model.progress() : {}) }), call: (f, x) => w.webContents.executeJavaScript(`jhWriter.${f}(${x === undefined ? '' : JSON.stringify(x)})`) };
  }

  // the videos of a playlist anyone may see -> {stage:'done', title, items:[[id, title, channel, seconds]], part} or {stage:'refused', kind, why}
  // known: ids he has already, so that a list read before is read only down to them. A channel by its name (@name): which one it is, then all it put up.
  list(id, known = []) {
    if (!LIST.test(String(id)) && !NAMED.test(String(id))) return Promise.resolve({ stage: 'refused', kind: 'address', why: 'That is not a playlist.' });
    return this.turn(async () => {
      if (LIST.test(id)) return this.page('playlist?list=' + id + '&hl=en', known);
      const c = await this.page(id.split('/').map(encodeURIComponent).join('/').replace(/^%40/, '@') + '?hl=en'); if (c.stage !== 'channel') return c;
      const l = await this.page('playlist?list=UU' + c.id.slice(2) + '&hl=en', known); return l.stage === 'done' ? { ...l, as: 'UU' + c.id.slice(2), title: c.title } : l;
    }, (r) => `playlist ${r.stage} ${r.kind || (r.items || []).length}`);
  }
  // the channels and playlists with a name, as YouTube's own search shows them, for him to pick from
  find(q) {
    return this.turn(async () => {
      if (SHELF.test(q)) return this.page(q.split('/').map(encodeURIComponent).join('/').replace(/^%40/, '@') + '?hl=en');
      const at = (sp) => this.page('results?search_query=' + encodeURIComponent(String(q).slice(0, 100)) + '&sp=' + sp + '&hl=en'), a = await at('EgIQAg%3D%3D'); if (a.stage !== 'found') return a;
      const b = await at('EgIQAw%3D%3D'); return { stage: 'found', matches: [...a.matches.filter((m) => /^UC/.test(m.id)).slice(0, 6), ...(b.matches || []).filter((m) => /^PL/.test(m.id)).slice(0, 6)] };
    }, (r) => `name looked up: ${r.kind || (r.matches || []).length}`);
  }
  turn(f, say) {
    const p = this.chain.then(f).catch((e) => ({ stage: 'refused', kind: 'fault', why: 'The app could not read this page: ' + String(e && e.message || e).slice(0, 160) }));
    this.chain = p.then((r) => { this.log(say(r)); });
    return p;
  }
  async page(at, known = []) {
    const w = this.window(this.youtube()), js = (s) => within(w.webContents.executeJavaScript(s, true), 40000); let failed = '', fault = '', start = Date.now(), seen = start, n = -1, grew = start;
    w.webContents.on('will-navigate', (e, url) => { try { if (!YT.test(new URL(url).hostname)) e.preventDefault(); } catch (x) { e.preventDefault(); } });
    w.webContents.on('did-fail-load', (e, code, text, u, main) => { if (main && code !== -3) failed = text || String(code); });
    try {
      w.loadURL('https://www.youtube.com/' + at).catch(() => {});
      // a channel of thousands takes as long as it takes; only a list that stands still is given up
      while (Date.now() - grew < 90000 && Date.now() - start < 3600000) {
        await sleep(this.standIn ? 200 : 1200); this.beat = Date.now();
        if (failed) return { stage: 'refused', kind: 'net', why: 'This computer could not reach YouTube (' + failed + ').' };
        const raw = await js(inPage({ when: `/(^|\\.)youtube\\.com$/.test(location.hostname)&&document.body&&document.readyState!=='loading'`, name: '__jhList', script: this.lister, each: `${this.standIn ? 'window.__jhListQuick=800;' : ''}window.__jhListKnown=${JSON.stringify(known)};` })).catch(() => '');
        const r = raw ? JSON.parse(raw) : null, there = r && r.stage !== 'fault'; if (there && r.stage !== 'reading') return r;
        if (r && !there) fault = r.why; if (there) seen = Date.now();
        if (Date.now() - seen > 45000) return fault ? { stage: 'refused', kind: 'fault', why: fault } : { stage: 'refused', kind: 'net', why: 'YouTube did not open on this computer.' };
        if (r && r.n > n) { n = r.n; grew = Date.now(); }
      }
      return { stage: 'refused', kind: 'stuck', why: 'Reading the list took too long.' };
    } finally { if (!w.isDestroyed()) w.destroy(); }
  }
  async run(job, opt, say) {
    say({ stage: 'opening' });
    const w = this.window(this.youtube()), js = (s) => within(w.webContents.executeJavaScript(s, true), 40000);
    w.webContents.on('will-navigate', (e, url) => { try { if (!YT.test(new URL(url).hostname)) e.preventDefault(); } catch (x) { e.preventDefault(); } });
    const url = 'https://www.youtube.com/watch?v=' + job.id + '&hl=en';
    let writer = null, last = null, held = false; const kept = { segs: [], second: [], by: '', lang: '', note: '' };
    let seen = '', since = Date.now(), tick = Date.now(), slept = false, ads = 0;
    const over = (r) => ({ ...r, meta: r.meta || (last && last.meta) || null });
    try {
      let failed = null;
      w.webContents.on('did-fail-load', (e, code, text, u, main) => { if (main && code !== -3) failed = text || String(code); });
      w.loadURL(url).catch(() => {});
      const start = Date.now();
      let begun = false;
      for (;;) {
        await sleep(this.standIn ? 200 : 700); this.beat = Date.now();
        // the laptop was shut meanwhile: that time doesn't count, and a video that stays still after it is taken again later, not held against the video
        if (Date.now() - tick > SLEPT) { slept = true; since = Date.now(); this.log('the computer slept while a video played'); } tick = Date.now();
        if (job.stopped) return over({ stage: 'refused', kind: 'stopped', why: 'Stopped.' });
        if (w.isDestroyed()) return over({ stage: 'refused', kind: 'fault', why: 'The video window closed.' });
        if (failed) return over({ stage: 'refused', kind: 'net', why: 'This computer could not reach YouTube (' + failed + ').' });
        if (!begun) {
          if (Date.now() - start > 60000) return over({ stage: 'refused', kind: 'net', why: 'YouTube did not answer within a minute.' });
          // the page may move once (a consent page or a new address): the reader is put in when the video's own page is there
          const there = await js(`location.pathname==='/watch'&&!!document.body`).catch(() => false);
          if (there) { await js(this.reader + `;__jhVideo.start(${JSON.stringify(job.id)},${JSON.stringify({ listen: opt.listen !== false, only: opt.listen === 'only', speed: SPEED })})`); begun = true; } else if (Date.now() - start > 20000) { const at = await js('location.hostname').catch(() => ''); if (/consent|accounts/.test(at)) return over({ stage: 'refused', kind: 'consent', why: 'YouTube asked for something only you can answer before it shows videos on this computer.' }); }
          continue;
        }
        const raw = await js(`window.__jhVideo?__jhVideo.look():''`).catch(() => '');
        if (!raw) { begun = false; continue; }                                                  // the page was loaded again
        last = JSON.parse(raw);
        if (last.stage === 'refused') return over({ stage: 'refused', kind: slept && ['load', 'captions', 'stuck', 'advert'].includes(last.kind) ? 'net' : last.kind, why: last.why });
        if (last.stage === 'silent') return over({ stage: 'refused', kind: 'silent', why: 'Nobody has written captions for this video.' });
        if (last.stage === 'done') return { stage: 'done', meta: last.meta, ...words(last) };
        // his assistant answers (or the battery is low): the video stands still, what was heard is written down and the memory given back
        const wait = last.stage === 'refused' || last.stage === 'heard' ? '' : this.room(job.ear);
        if (wait && (writer || held)) {
          if (!held) {
            held = true; await js('__jhVideo.hold(true)');
            for (;;) { const p = await js('__jhVideo.take()'); if (!p) break; await writer.call('add', p); }
            const r = await this.finish(job, writer, last, () => {}); if (r.stage !== 'done' && r.kind !== 'words') return over(r);
            keep(kept, r); this.shut(writer); writer = null;
          }
          say({ stage: 'held', why: wait, meta: last.meta, heard: last.heard, length: last.length }); since = Date.now(); await sleep(this.standIn ? 100 : 3000); tick = Date.now(); continue;
        }
        if (held) { held = false; await js('__jhVideo.hold(false)'); since = Date.now(); continue; }
        // an advert that plays is waited out, it is not skipped: up to half an hour of it (his laptop's first night of checks, 2027-01-01: a third ended in one)
        if (!last.ad) ads = 0; else if (!ads) ads = Date.now();
        const mark = last.stage + last.heard + (last.ad && Date.now() - ads < 1800e3 ? ':' + last.ad : '');
        if (mark !== seen) { seen = mark; since = Date.now(); } else if (Date.now() - since > 300000) return over(slept ? { stage: 'refused', kind: 'net', why: 'This computer slept while the video played.' } : { stage: 'refused', kind: 'stuck', why: 'The video stopped playing on this computer.' + (last.length ? ` It stood at ${Math.round(last.heard)} of ${Math.round(last.length)} seconds${last.stage === 'advert' ? ', in an advert' : ''}${last.play ? ' (' + last.play + ')' : ''}.` : '') });
        if (last.stage === 'listening' || last.stage === 'heard' || writer) {
          if (!writer) { writer = await this.openWriter(); await writer.call('warm'); tick = Date.now(); }
          for (;;) { const p = await js('__jhVideo.take()'); if (!p) break; await writer.call('add', p); }
          const wr = await writer.look();
          if (wr.stage === 'failed') return over({ stage: 'refused', kind: 'writer', why: 'The free speech model did not start on this computer: ' + wr.why });
          say({ stage: 'listening', meta: last.meta, heard: last.heard, length: last.length, speed: SPEED, writer: wr });
          if (last.stage === 'heard') { const r = await this.finish(job, writer, last, say); if (r.stage !== 'done' && !(r.kind === 'words' && kept.segs.length)) return over(r); return over({ stage: 'done', meta: last.meta, auto: true, how: 'listened', ...keep(kept, r) }); }
          continue;
        }
        say({ stage: last.stage, meta: last.meta, auto: !!(last.track && last.track.auto) });
      }
    } finally {
      if (!w.isDestroyed()) w.destroy();
      this.shut(writer);
    }
  }
  async finish(job, writer, last, say) {
    await writer.call('end');
    for (let seen = '', since = Date.now(), tick = Date.now(); ;) {
      if (Date.now() - tick > SLEPT) since = Date.now(); tick = this.beat = Date.now();
      if (job.stopped) return { stage: 'refused', kind: 'stopped', why: 'Stopped.' };
      const wr = await writer.look();
      if (wr.stage === 'failed') return { stage: 'refused', kind: 'writer', why: 'The free speech model stopped on this computer: ' + wr.why };
      if (wr.stage === 'done') {
        this.log(`video written out: ${wr.written} windows, ${Math.round(wr.took / 1000)} s, threads ${wr.threads}`);
        if (!wr.segs.length) return { stage: 'refused', kind: 'words', why: 'No words were heard in this video.' };
        return { stage: 'done', meta: last.meta, lang: wr.from ? 'en' : wr.lang, ...(wr.from ? { translated: wr.from } : {}), auto: true, how: 'listened', segs: wr.segs, second: wr.second || [], by: wr.by, note: wr.note || '' };
      }
      say({ stage: 'writing', meta: last.meta, heard: last.heard, length: last.length, writer: wr });
      const mark = wr.stage + wr.written + wr.got;
      if (mark !== seen) { seen = mark; since = Date.now(); } else if (Date.now() - since > 600000) return { stage: 'refused', kind: 'stuck', why: 'Writing the sound out took too long on this computer.' };
      await sleep(700);
    }
  }
}

const HANGS = 12 * 60 * 1000, TIGHT_GB = .7;
// what he waits for: links, names, lists not read yet, and how many videos of his lists
const waiting = (d) => { const n = (d && d.next) || {}; return { n: n.pause ? 0 : n.n || 0, ids: new Set([...due(d && d.queue).map((q) => q.id), ...(n.pause ? [] : [...(n.look || []).map((l) => l.id), ...(n.find || [])])]) }; };
const within = (p, ms) => new Promise((ok, no) => { const t = setTimeout(() => no(new Error('no answer')), ms); Promise.resolve(p).then((r) => { clearTimeout(t); ok(r); }, (e) => { clearTimeout(t); no(e); }); });
function keep(k, r) { if (r.segs) { k.segs.push(...r.segs); k.second.push(...(r.second || [])); k.by = k.by === 'whisper' ? k.by : r.by || k.by; k.lang = k.lang || r.lang || ''; if (r.translated) k.translated = r.translated; k.note = k.note || r.note || ''; } return k; }

// The list a phone (or a page closed too early) left behind: looked at every few minutes through one of the site's own open pages,
// which is where the owner's sign-in lives. exec(js) runs in such a page.
class VideoQueue {
  constructor({ videos, exec, log, session = async () => null, everyMs = 5 * 60 * 1000, freeGb = () => 99, away = () => false, diskGb = () => 99, settleMs = 8000, restMs = 90 * 1000, awake = () => {}, version = '', direct = null }) { this.awake = awake; this.direct = direct; this.paced = null; this.sinceEar = 0; this.restMs = restMs; this.version = version; this.took = new Set(); Object.assign(this, { videos, exec, log, session, everyMs, freeGb, away, diskGb, settleMs }); this.busy = false; this.own = null; this.pc = require('crypto').randomBytes(4).toString('hex'); this.told = ''; this.toldAt = 0; }
  start() { this.first = setTimeout(() => this.look(), 25 * 1000); this.timer = setInterval(() => this.look(), this.everyMs); this.guard = setInterval(() => this.still(), 60 * 1000); }
  stop() { clearTimeout(this.first); clearInterval(this.timer); clearInterval(this.guard); }
  // Nothing gave a sign for twelve minutes while there was work: it hangs, and is begun again by itself. Asked twice, a minute apart, because a laptop that
  // just woke up has not given one yet either.
  still(now = Date.now()) {
    const quiet = this.busy && now - Math.max(this.beat || 0, this.videos.beat || 0) > HANGS; if (!quiet) { this.quiet = 0; return false; }
    if (!this.quiet) { this.quiet = 1; return false; }
    this.quiet = 0; this.log('the video list hung and is begun again'); this.turn = (this.turn || 0) + 1; this.busy = false; this.again = false; this.did = 'restarted'; this.beat = now; if (this.videos.afresh) this.videos.afresh(); this.look(); return true;
  }
  async call(method, body, query = '') {
    const now = Date.now() / 1000, own = () => (this.own && this.own.expires_at > now + 60 ? this.own.access_token : '');
    const ask = (token) => this.exec(`(${api.toString()})(${JSON.stringify(method)},${JSON.stringify(body === undefined ? null : body)},${JSON.stringify(token)},${JSON.stringify(query)})`); this.beat = Date.now();
    // This process asks by itself, past the pages: a page that hangs or is still opening must not stop the lists, nor lose what was just read
    // (his laptop, 2027-01-01: from 7:49 PM on the reader read and nothing of it arrived, and after a restart it did not get the list). The
    // chart's page is asked when that does not work.
    const straight = async () => { if (!this.direct) return null; if (!own()) this.own = await this.session().catch(() => null); const r = own() ? await within(this.direct(method, body, own(), query), 45000).catch(() => null) : null; this.beat = Date.now(); return r; };
    const fine = (x) => x && (x.ok || (x.status !== 0 && x.status !== 401 && x.status < 500)), d = await straight(); if (fine(d)) return d; if (d && d.status === 401) this.own = null;
    const r = await within(ask(own()), 45000).catch(() => null);
    if (!r) return d; if (r.ok || (r.status !== 0 && r.status !== 401)) return r;
    this.own = await this.session();
    return own() ? within(ask(own()), 45000).catch(() => null) : r;
  }
  // the list as his devices ask for it: the store then knows this computer is awake, and gives two of them different videos
  mine() { return this.call('GET', undefined, `?app=${this.pc}&kind=laptop&en=1&v=${encodeURIComponent(this.version)}${this.did || this.last ? '&did=' + encodeURIComponent(this.did || `read ${Math.round(this.last.ms / 1e4) * 10}s of ${this.last.many}`) : ''}`); }
  // now: he just added something and waits for it, so a video that is only being checked is put off
  async look(now = false) {
    if (this.busy) { this.again = true; if (now && this.videos.rush) this.videos.rush(); return 0; } this.busy = true; this.beat = Date.now(); const turn = this.turn; clearTimeout(this.on); let n = 0, more = false;
    try {
      const r = await this.mine();
      if (r && r.ok) this.videos.better = r.doc.better === true;
      for (const q of r && r.ok ? due(r.doc.queue) : []) {
        const v = await this.videos.read(q.id, { listen: true });
        if (v.stage === 'done') { const s = await this.call('PUT', { save: saveOf(v) }); if (s && s.ok) n++; else this.log(`video not saved: ${s && s.status}`); } else if (v.kind !== 'net') await this.call('PUT', { failed: q.id, why: v.why, kind: v.kind });
      }
      const doc = r && r.ok ? (n ? ((await this.mine()) || {}).doc : r.doc) : null;
      // one video he pasted himself is checked against its sound, then his playlists go on; a playlist's own videos are checked once all its words are in
      const next = work(doc);
      if (next) await names(this, next);
      this.awake(!!(next && r.doc.awake));
      // His lists come first. The check against the sound takes as long as the video itself: standing before the lists it used up every short visit
      // (his laptop, 2026-12-29 and 30: twelve minutes open, no video of the channel). It has its turn after every fifteen of them, and when they are done.
      let m = 0; if (next) { m = await lists(this, next); n += m; this.sinceEar += m; }
      if (doc && (!m || this.sinceEar >= 15)) { this.sinceEar = 0; await this.checks(doc, !!m); } else if (doc) await this.checks(doc, true, false);
      more = m > 0;
    } catch (e) { this.log(`video list ${e && e.message}`); }
    if (turn !== this.turn) return n;                                                           // it hung, and another one took over
    this.busy = false; if (this.again) { this.again = false; setTimeout(() => this.look(), 500); } else if (more && this.restMs) this.on = setTimeout(() => this.look(), 5000); return n;
  }
  // Is it written down right? First what needs no listening (does the text reach over the whole video, terms with a known spelling),
  // for every video; then one video is listened to and compared, when the larger model is there to do it.
  // as fast as list-work.js says, over all of the lists
  async rest() {
    if (!this.restMs) return; const here = !this.away(), e = this.every || this.restMs, p = pace(here && this.paced ? { ...this.paced, n: Math.min(this.paced.n, 1) } : this.paced, Date.now(), here ? Math.max(e, 60000) : e); this.paced = p.keep; await sleep(p.wait);
    for (let i = 0; i < 20 && !this.away() && this.freeGb() < TIGHT_GB; i++) { this.beat = Date.now(); await sleep(15000); }   // five minutes at most, then one all the same
  }
  // how many of a list's videos stand open at once: each takes about 0.4 GB while it opens, and while he is away
  // Windows puts aside what nobody looks at (his laptop, 2026-12-30: 0.4 GB free with the channel at work)
  // (Khalid, 2027-01-01, with his playlists being read beside him: "My system is very slow and isnt loading"). While he is at the laptop it is one at a time,
  // at most one a minute, and none while his memory is nearly full; the several at once are for when he is away from it.
  lanes() { const g = this.freeGb(); return !this.away() || g < .35 ? 1 : g < 1.2 ? 2 : 3; }
  async checks(doc, soon = false, listen = true) {
    const all = (doc && doc.videos) || [], todo = doc && doc.todo;
    for (const v of todo ? todo.check.map((id) => ({ id })) : all.filter((x) => !x.check).slice(0, 40)) { const d = await this.call('GET', undefined, '?id=' + v.id); if (d && d.ok) await this.call('PUT', { check: quickCheck(d.doc) }); }
    const v = listen && this.videos.better && unchecked(todo ? todo.ear : all)[0]; if (!v || (soon && v.from)) return;
    const w = doc.work; if (w && w.pc && w.pc !== this.pc && w.stage !== 'waiting' && Date.now() - w.at < 10 * 60000) return;   // another computer of his is at it
    const wait = (why) => this.tell({ id: v.id, stage: 'waiting', why });
    if (this.diskGb() < 3) return wait('disk');
    try { await this.videos.bringLarge((p) => this.tell({ id: v.id, stage: 'fetching', got: p.got, size: Math.max(p.size, LARGE_BYTES) }).catch(() => {})); } catch (e) { this.log(`larger speech model: ${e && e.message}`); return wait('download'); }
    if (this.videos.room(true)) return wait(this.videos.room(true));
    this.videos.claim(true);                                                                    // the coding practice lets go of its memory first
    try {
      for (let i = 0; i < 5 && this.freeGb() < (this.away() ? AWAY_GB : FREE_GB); i++) await sleep(this.settleMs);
      if (this.freeGb() < (this.away() ? AWAY_GB : FREE_GB)) { this.log(`video check waits: ${this.freeGb().toFixed(1)} GB of memory free`); return await wait('memory'); }
      await this.hear(v, doc);
    } finally { this.videos.claim(false); }
  }
  // where the work stands, for the Brain page and the phone: when it changes, and every few minutes
  async tell(x) { const k = x.stage + (x.why || ''); if (k === this.told && Date.now() - this.toldAt < 170000) return; this.told = k; this.toldAt = Date.now(); await this.call('PUT', { at: { ...x, pc: this.pc } }); }
  async hear(v, doc) {
    // it takes as long as the video: every two minutes the list is asked whether he added something meanwhile, on the phone for instance
    const had = waiting(doc), t = setInterval(async () => { const r = await this.mine().catch(() => null), w = r && r.ok ? waiting(r.doc) : null; if (w && (w.n > had.n || [...w.ids].some((x) => !had.ids.has(x)))) { this.again = true; this.videos.rush(); } }, this.askMs || 120 * 1000);
    try { return await this.ear(v); } finally { clearInterval(t); }
  }
  async ear(v) {
    const d = await this.call('GET', undefined, '?id=' + v.id); if (!d || !d.ok) return;
    const ear = await this.videos.read(v.id, { listen: 'only' }, (s) => { if (['listening', 'writing', 'held', 'advert'].includes(s.stage)) this.tell({ id: v.id, stage: s.stage === 'held' ? 'waiting' : 'listening', why: s.why, heard: s.heard, length: s.length }).catch(() => {}); });
    if (ear.kind === 'stopped' || ear.kind === 'net') return this.tell({ id: v.id, stage: 'waiting', why: ear.kind === 'net' ? 'net' : 'turn' });                                   // he asked for another video, or the line is down: again at the next look
    const c = ear.stage === 'done' && ear.by === 'parakeet' ? fullCheck(d.doc, ear) : { ...quickCheck(d.doc), tried: true, why: ear.stage !== 'done' ? ear.why : ear.translated || ear.lang !== 'en' ? 'The second listener knows English only.' : 'The larger speech model did not start on this computer.' };
    const s = await this.call('PUT', { check: c }); this.log(`video check ${c.second ? c.doubts.length + ' places, ' + Math.round(c.agree * 1000) / 10 + '% the same' : c.why} ${s && s.status}`);
  }
}
// What has to be free before both speech models start. They take 2.7 GB at most (measured in the test); Windows makes room for the rest by putting
// aside programs nobody looks at (measured by the coding practice, desktop/README.md), and more so while he is away.
const FREE_GB = 1.8, AWAY_GB = 1.2;
// which videos still wait for their second reading: at most three tries each, hours apart, the newest video first
const unchecked = (videos, now = Date.now()) => (videos || []).filter((v) => v && ID.test(v.id) && !v.translated && !(v.check && v.check.level === 2) && (!v.check || !v.check.tries || (v.check.tries < 3 && now - v.check.at > 6 * 3600 * 1000)) && /^en|^$/.test(String(v.lang || '').toLowerCase())).sort((a, b) => !!a.from - !!b.from);
const passages = (lines, list) => list.map((d) => ({ ...d, passage: Check.passage(String(lines[d.line][1]), d.from, d.to, 300) }));
function quickCheck(doc) { return { id: doc.video.id, doubts: passages(doc.lines, Check.terms(doc.lines)), cover: Check.cover(doc.lines, doc.video.seconds) }; }
// lines as they are kept against what was heard: ear.segs by the larger model, ear.second by the small one
function fullCheck(doc, ear) {
  const L = doc.lines, o = { seconds: doc.video.seconds }, v = doc.video, first = Check.compare(L, ear.segs, o), same = v.how === 'listened' && first.agree > 0.995;
  // words the larger model wrote itself are held against the small one; everything else against the larger, with the small one as the third
  const c = same ? Check.compare(L, ear.second, o) : first, sure = new Set(same ? [] : Check.agreed(L, c.doubts, ear.second, o));
  // captions a person wrote are mostly right: there only what both listeners heard otherwise is a mark
  let list = c.doubts.map((d) => ({ ...d, sure: sure.has(d) ? 2 : 1 })); if (v.how !== 'listened' && !v.auto) list = list.filter((d) => d.sure === 2);
  if (c.agree < 0.5) list = [];                                                                // not the same words at all: every line is in doubt, which the Worker writes on the notes
  const terms = Check.terms(L).filter((t) => !list.some((d) => d.line === t.line && d.from < t.to && d.to > t.from));
  return { id: v.id, doubts: passages(L, [...list, ...terms]), agree: c.agree, compared: c.compared, second: same ? 'Whisper base' : 'Parakeet and Whisper base', cover: Check.cover(L, v.seconds, ear.segs) };
}
// runs in the page
async function api(method, body, own, query) {
  let t = own || '';
  if (!t) try { if (window.JustHodlAuth && JustHodlAuth.getAccessToken) t = await JustHodlAuth.getAccessToken(); } catch (e) { t = ''; }
  if (!t) for (const k of Object.keys(localStorage)) if (/^sb-.*-auth-token$/.test(k)) { try { const v = JSON.parse(localStorage.getItem(k)); if (v && (!v.expires_at || v.expires_at * 1000 > Date.now() + 5000)) t = v.access_token || ''; } catch (e) { /* unreadable */ } }
  if (!t) return { ok: false, status: 0 };
  const r = await fetch('https://api.justhodl.ai/owner-api/brain-videos' + (query || ''), { signal: AbortSignal.timeout(30000), method, headers: { Authorization: 'Bearer ' + t, ...(body ? { 'Content-Type': 'application/json' } : {}) }, ...(body ? { body: JSON.stringify(body) } : {}), cache: 'no-store' });
  return { ok: r.ok, status: r.status, doc: await r.json().catch(() => null) };
}

module.exports = { Videos, VideoQueue, due, saveOf, unchecked, quickCheck, fullCheck, ID, LIST, NAMED };
