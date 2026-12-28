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

const ID = /^[A-Za-z0-9_-]{11}$/;
const YT = /(^|\.)(youtube\.com|youtube-nocookie\.com|ytimg\.com|googlevideo\.com|google\.com|gstatic\.com|ggpht\.com|googleapis\.com|doubleclick\.net)$/;
const WRITER = 'https://writer.justhodl.invalid/';
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.mjs': 'text/javascript', '.wasm': 'application/wasm' };
const LIST = /^(?:PL|UU|FL|OL)[A-Za-z0-9_-]{10,60}$/;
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
    if (!ear) for (const j of this.jobs.values()) if (j.ear && !j.over) j.stopped = true;
    const had = this.jobs.get(key);
    if (had && (!had.over || (had.result.stage === 'done'))) { if (onStep && !had.over) { had.ears.add(onStep); onStep(had.at); } return had.promise; }
    const job = { id, ear, ears: new Set(onStep ? [onStep] : []), at: { id, stage: 'waiting' }, stopped: false, over: 0, result: null };
    const say = (x) => { job.at = { id, ...x }; for (const f of job.ears) { try { f(job.at); } catch (e) { job.ears.delete(f); } } };
    this.jobs.set(key, job);
    job.promise = this.chain.then(() => (job.stopped ? { stage: 'refused', kind: 'stopped', why: 'Stopped.' } : this.run(job, opt, say)))
      .catch((e) => ({ stage: 'refused', kind: 'fault', why: 'The app could not read this video: ' + String(e && e.message || e).slice(0, 160) }))
      .then((r) => { job.result = r; job.over = Date.now(); job.ears.clear(); this.log(`video ${r.stage} ${r.kind || r.how || ''} ${r.segs ? r.segs.length + ' lines' : ''}`); return r; });
    this.chain = job.promise.then(() => {});
    return job.promise;
  }
  stop(id) { const j = this.jobs.get(id) || this.jobs.get(id + '/ear'); if (j && !j.over) j.stopped = true; }
  state() { return [...this.jobs.values()].map((j) => ({ ...j.at, checking: j.ear, over: !!j.over, stage: j.over ? j.result.stage : j.at.stage })); }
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
    const u = new URL(rq.url), f = u.pathname === '/watch' ? 'watch.html' : u.pathname === '/playlist' ? 'playlist.html' : path.basename(u.pathname) === 'timedtext' ? 'timedtext.json' : path.basename(u.pathname);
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

  // the videos of a playlist that anyone with its link may see -> {stage:'done', title, items:[[id, title, channel, seconds]]} or {stage:'refused', kind, why}
  list(id) {
    if (!LIST.test(String(id))) return Promise.resolve({ stage: 'refused', kind: 'address', why: 'That is not a playlist.' });
    const p = this.chain.then(() => this.readList(String(id))).catch((e) => ({ stage: 'refused', kind: 'fault', why: 'The app could not read this playlist: ' + String(e && e.message || e).slice(0, 160) }));
    this.chain = p.then((r) => { this.log(`playlist ${r.stage} ${r.kind || (r.items || []).length}`); });
    return p;
  }
  async readList(id) {
    const w = this.window(this.youtube()), js = (s) => w.webContents.executeJavaScript(s, true), start = Date.now(); let failed = '';
    w.webContents.on('will-navigate', (e, url) => { try { if (!YT.test(new URL(url).hostname)) e.preventDefault(); } catch (x) { e.preventDefault(); } });
    w.webContents.on('did-fail-load', (e, code, text, u, main) => { if (main && code !== -3) failed = text || String(code); });
    try {
      w.loadURL('https://www.youtube.com/playlist?list=' + id + '&hl=en').catch(() => {});
      while (Date.now() - start < 240000) {
        await sleep(this.standIn ? 200 : 1200);
        if (failed) return { stage: 'refused', kind: 'net', why: 'This computer could not reach YouTube (' + failed + ').' };
        const raw = await js(`location.pathname==='/playlist'&&document.body?(${this.standIn ? 'window.__jhListQuick=800,' : ''}window.__jhList||(0,eval)(${JSON.stringify(this.lister)}),__jhList.look()):''`).catch(() => '');
        const r = raw ? JSON.parse(raw) : null; if (r && r.stage !== 'reading') return r;
        if (!r && Date.now() - start > 45000) return { stage: 'refused', kind: 'net', why: 'YouTube did not open the playlist on this computer.' };
      }
      return { stage: 'refused', kind: 'stuck', why: 'Reading the playlist took too long.' };
    } finally { if (!w.isDestroyed()) w.destroy(); }
  }
  async run(job, opt, say) {
    say({ stage: 'opening' });
    const w = this.window(this.youtube()), js = (s) => w.webContents.executeJavaScript(s, true);
    w.webContents.on('will-navigate', (e, url) => { try { if (!YT.test(new URL(url).hostname)) e.preventDefault(); } catch (x) { e.preventDefault(); } });
    const url = 'https://www.youtube.com/watch?v=' + job.id + '&hl=en';
    let writer = null, last = null, held = false; const kept = { segs: [], second: [], by: '', lang: '', note: '' };
    let seen = '', since = Date.now(), tick = Date.now(), slept = false;
    const over = (r) => ({ ...r, meta: r.meta || (last && last.meta) || null });
    try {
      let failed = null;
      w.webContents.on('did-fail-load', (e, code, text, u, main) => { if (main && code !== -3) failed = text || String(code); });
      w.loadURL(url).catch(() => {});
      const start = Date.now();
      let begun = false;
      for (;;) {
        await sleep(this.standIn ? 200 : 700);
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
        if (last.stage === 'done') return { stage: 'done', meta: last.meta, lang: last.track ? last.track.lang : '', auto: !!(last.track && last.track.auto), how: last.how, segs: last.segs };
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
        const mark = last.stage + last.heard;
        if (mark !== seen) { seen = mark; since = Date.now(); } else if (Date.now() - since > 300000) return over(slept ? { stage: 'refused', kind: 'net', why: 'This computer slept while the video played.' } : { stage: 'refused', kind: 'stuck', why: 'The video stopped playing on this computer.' });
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
      if (Date.now() - tick > SLEPT) since = Date.now(); tick = Date.now();
      if (job.stopped) return { stage: 'refused', kind: 'stopped', why: 'Stopped.' };
      const wr = await writer.look();
      if (wr.stage === 'failed') return { stage: 'refused', kind: 'writer', why: 'The free speech model stopped on this computer: ' + wr.why };
      if (wr.stage === 'done') {
        this.log(`video written out: ${wr.written} windows, ${Math.round(wr.took / 1000)} s, threads ${wr.threads}`);
        if (!wr.segs.length) return { stage: 'refused', kind: 'words', why: 'No words were heard in this video.' };
        return { stage: 'done', meta: last.meta, lang: wr.lang, auto: true, how: 'listened', segs: wr.segs, second: wr.second || [], by: wr.by, note: wr.note || '' };
      }
      say({ stage: 'writing', meta: last.meta, heard: last.heard, length: last.length, writer: wr });
      const mark = wr.stage + wr.written + wr.got;
      if (mark !== seen) { seen = mark; since = Date.now(); } else if (Date.now() - since > 600000) return { stage: 'refused', kind: 'stuck', why: 'Writing the sound out took too long on this computer.' };
      await sleep(700);
    }
  }
}

function keep(k, r) { if (r.segs) { k.segs.push(...r.segs); k.second.push(...(r.second || [])); k.by = k.by === 'whisper' ? k.by : r.by || k.by; k.lang = k.lang || r.lang || ''; k.note = k.note || r.note || ''; } return k; }

// Which videos of the waiting list the app takes now: not the ones that can never be read, and the others at most three times, hours apart.
const NEVER = new Set(['private', 'members', 'age', 'words', 'address', 'refused', 'stopped']);
function due(queue, now = Date.now()) {
  return (Array.isArray(queue) ? queue : []).filter((q) => q && ID.test(q.id) && !NEVER.has(q.kind) && (q.tries || 0) < 3 && (!q.tried || now - q.tried > 6 * 3600 * 1000)).sort((a, b) => (a.asked || 0) - (b.asked || 0));
}

// The list a phone (or a page closed too early) left behind: looked at every few minutes through one of the site's own open pages,
// which is where the owner's sign-in lives. exec(js) runs in such a page.
class VideoQueue {
  constructor({ videos, exec, log, session = async () => null, everyMs = 10 * 60 * 1000, freeGb = () => 99, away = () => false, diskGb = () => 99, settleMs = 8000, restMs = 75 * 1000 }) { this.restMs = restMs; Object.assign(this, { videos, exec, log, session, everyMs, freeGb, away, diskGb, settleMs }); this.busy = false; this.own = null; this.pc = require('crypto').randomBytes(4).toString('hex'); this.told = ''; this.toldAt = 0; }
  start() { this.first = setTimeout(() => this.look(), 60 * 1000); this.timer = setInterval(() => this.look(), this.everyMs); }
  stop() { clearTimeout(this.first); clearInterval(this.timer); }
  async call(method, body, query = '') {
    const now = Date.now() / 1000, own = () => (this.own && this.own.expires_at > now + 60 ? this.own.access_token : '');
    const ask = (token) => this.exec(`(${api.toString()})(${JSON.stringify(method)},${JSON.stringify(body === undefined ? null : body)},${JSON.stringify(token)},${JSON.stringify(query)})`);
    const r = await ask(own());
    if (!r || r.ok || (r.status !== 0 && r.status !== 401)) return r;
    this.own = await this.session();
    return own() ? ask(own()) : r;
  }
  async look() {
    if (this.busy) return 0; this.busy = true; let n = 0;
    try {
      const r = await this.call('GET');
      if (r && r.ok) this.videos.better = r.doc.better === true;
      for (const q of r && r.ok ? due(r.doc.queue) : []) {
        const v = await this.videos.read(q.id, { listen: true });
        if (v.stage === 'done') { const s = await this.call('PUT', { save: saveOf(v) }); if (s && s.ok) n++; else this.log(`video not saved: ${s && s.status}`); } else if (v.kind !== 'net') await this.call('PUT', { failed: q.id, why: v.why, kind: v.kind });
      }
      const doc = r && r.ok ? (n ? ((await this.call('GET')) || {}).doc : r.doc) : null;
      // one video he pasted himself is checked against its sound, then his playlists go on; a playlist's own videos are checked once all its words are in
      const next = doc && doc.next && !doc.next.pause && (doc.next.n || doc.next.read.length) ? doc.next : null;
      if (doc) await this.checks(doc, !!next);
      if (next) n += await this.lists(next);
    } catch (e) { this.log(`video list ${e && e.message}`); }
    this.busy = false; return n;
  }
  // His ticked playlists: a few videos at each look with a rest in between, as somebody watching would. When YouTube asks for a proof that
  // nobody is a robot, or two in a row do not open, the playlists rest for hours; nothing is tried to get round it.
  async lists(next) {
    let n = 0, bad = 0;
    for (const id of next.read.slice(0, 3)) { const p = await this.videos.list(id); if (p.kind === 'net') return n; await this.call('PUT', { page: p.stage === 'done' ? { id, title: p.title, items: p.items } : { id, why: p.why } }); if (p.kind === 'bot') { await this.call('PUT', { hold: { why: p.why, ms: 6 * 3600e3 } }); return n; } if (p.stage === 'done') next = { ...next, n: next.n + 1 }; }
    // two computers of his start at different places of the same list
    const at = next.items.length > PER_LOOK ? parseInt(this.pc, 16) % next.items.length : 0;
    for (const q of [...next.items.slice(at), ...next.items.slice(0, at)].slice(0, PER_LOOK)) {
      if (this.videos.state().some((j) => !j.over && !j.checking)) return n;                      // he is writing out one himself
      if (q.listen && this.videos.room(true)) return n;
      const v = await this.videos.read(q.id, { listen: q.listen === true });
      if (v.stage === 'done') { const s = await this.call('PUT', { save: { ...saveOf(v), from: 'playlist' } }); bad = 0; if (s && s.ok) n++; else { this.log(`playlist video not saved: ${s && s.status}`); if (!s || s.status !== 422) return n; await this.call('PUT', { failed: q.id, why: 'There are no words in this video.', kind: 'words' }); } } else {
        if (v.kind === 'net' || v.kind === 'stopped') return n;
        if (v.kind === 'bot') { await this.call('PUT', { hold: { why: v.why, ms: 6 * 3600e3 } }); return n; }
        await this.call('PUT', { failed: q.id, why: v.why, kind: v.kind });
        if (['load', 'captions', 'stuck', 'step', 'advert'].includes(v.kind) && ++bad >= 2) { await this.call('PUT', { hold: { why: 'Two videos in a row did not open.', ms: 3 * 3600e3 } }); return n; }
      }
      if (q.listen) return n;                                                                   // that one took its whole length
      await sleep(this.restMs + Math.random() * this.restMs / 2);
    }
    return n;
  }
  // Is it written down right? First what needs no listening (does the text reach over the whole video, terms with a known spelling),
  // for every video; then one video is listened to and compared, when the larger model is there to do it.
  async checks(doc, soon = false) {
    const all = (doc && doc.videos) || [];
    for (const v of all.filter((x) => !x.check).slice(0, 40)) { const d = await this.call('GET', undefined, '?id=' + v.id); if (d && d.ok) await this.call('PUT', { check: quickCheck(d.doc) }); }
    const v = this.videos.better && unchecked(all)[0]; if (!v || (soon && v.from)) return;
    const w = doc.work; if (w && w.pc && w.pc !== this.pc && w.stage !== 'waiting' && Date.now() - w.at < 10 * 60000) return;   // another computer of his is at it
    const wait = (why) => this.tell({ id: v.id, stage: 'waiting', why });
    if (this.diskGb() < 3) return wait('disk');
    try { await this.videos.bringLarge((p) => this.tell({ id: v.id, stage: 'fetching', got: p.got, size: Math.max(p.size, LARGE_BYTES) }).catch(() => {})); } catch (e) { this.log(`larger speech model: ${e && e.message}`); return wait('download'); }
    if (this.videos.room(true)) return wait(this.videos.room(true));
    this.videos.claim(true);                                                                    // the coding practice lets go of its memory first
    try {
      for (let i = 0; i < 5 && this.freeGb() < (this.away() ? AWAY_GB : FREE_GB); i++) await sleep(this.settleMs);
      if (this.freeGb() < (this.away() ? AWAY_GB : FREE_GB)) { this.log(`video check waits: ${this.freeGb().toFixed(1)} GB of memory free`); return await wait('memory'); }
      await this.hear(v);
    } finally { this.videos.claim(false); }
  }
  // where the work stands, for the Brain page and the phone: when it changes, and every few minutes
  async tell(x) { const k = x.stage + (x.why || ''); if (k === this.told && Date.now() - this.toldAt < 170000) return; this.told = k; this.toldAt = Date.now(); await this.call('PUT', { at: { ...x, pc: this.pc } }); }
  async hear(v) {
    const d = await this.call('GET', undefined, '?id=' + v.id); if (!d || !d.ok) return;
    const ear = await this.videos.read(v.id, { listen: 'only' }, (s) => { if (['listening', 'writing', 'held', 'advert'].includes(s.stage)) this.tell({ id: v.id, stage: s.stage === 'held' ? 'waiting' : 'listening', why: s.why, heard: s.heard, length: s.length }).catch(() => {}); });
    if (ear.kind === 'stopped' || ear.kind === 'net') return this.tell({ id: v.id, stage: 'waiting', why: ear.kind === 'net' ? 'net' : 'turn' });                                   // he asked for another video, or the line is down: again at the next look
    const c = ear.stage === 'done' && ear.by === 'parakeet' ? fullCheck(d.doc, ear) : { ...quickCheck(d.doc), tried: true, why: ear.stage !== 'done' ? ear.why : ear.lang !== 'en' ? 'The second listener knows English only.' : 'The larger speech model did not start on this computer.' };
    const s = await this.call('PUT', { check: c }); this.log(`video check ${c.second ? c.doubts.length + ' places, ' + Math.round(c.agree * 1000) / 10 + '% the same' : c.why} ${s && s.status}`);
  }
}
// What has to be free before both speech models start. They take 2.7 GB at most (measured in the test); Windows makes room for the rest by putting
// aside programs nobody looks at (measured by the coding practice, desktop/README.md), and more so while he is away.
const FREE_GB = 1.8, AWAY_GB = 1.2;
// which videos still wait for their second reading: at most three tries each, hours apart, the newest video first
const PER_LOOK = 5;
const unchecked = (videos, now = Date.now()) => (videos || []).filter((v) => v && ID.test(v.id) && !(v.check && v.check.level === 2) && (!v.check || !v.check.tries || (v.check.tries < 3 && now - v.check.at > 6 * 3600 * 1000)) && /^en|^$/.test(String(v.lang || '').toLowerCase())).sort((a, b) => !!a.from - !!b.from);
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
const saveOf = (v) => ({ id: v.meta.id, title: v.meta.title, channel: v.meta.channel, published: v.meta.published, seconds: v.meta.seconds, lang: v.lang, auto: v.auto, how: v.how, segs: v.segs });
// runs in the page
async function api(method, body, own, query) {
  let t = own || '';
  if (!t) try { if (window.JustHodlAuth && JustHodlAuth.getAccessToken) t = await JustHodlAuth.getAccessToken(); } catch (e) { t = ''; }
  if (!t) for (const k of Object.keys(localStorage)) if (/^sb-.*-auth-token$/.test(k)) { try { const v = JSON.parse(localStorage.getItem(k)); if (v && (!v.expires_at || v.expires_at * 1000 > Date.now() + 5000)) t = v.access_token || ''; } catch (e) { /* unreadable */ } }
  if (!t) return { ok: false, status: 0 };
  const r = await fetch('https://api.justhodl.ai/owner-api/brain-videos' + (query || ''), { method, headers: { Authorization: 'Bearer ' + t, ...(body ? { 'Content-Type': 'application/json' } : {}) }, ...(body ? { body: JSON.stringify(body) } : {}), cache: 'no-store' });
  return { ok: r.ok, status: r.status, doc: await r.json().catch(() => null) };
}

module.exports = { Videos, VideoQueue, due, saveOf, unchecked, quickCheck, fullCheck, ID, LIST };
