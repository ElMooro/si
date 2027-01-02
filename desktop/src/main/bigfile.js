'use strict';
// One large file, fetched once and kept on this computer: a line that breaks (or an app that closes) goes on from where it stopped,
// and the file counts only when its fingerprint is the one written in this app.
const fs = require('fs'), path = require('path'), crypto = require('crypto');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function fingerprint(file, stopped = () => false) {
  return new Promise((res, rej) => {
    const h = crypto.createHash('sha256'), s = fs.createReadStream(file, { highWaterMark: 1 << 20 });
    s.on('data', (b) => { h.update(b); if (stopped()) s.destroy(new Error('stopped')); });
    s.on('error', rej); s.on('end', () => res(h.digest('hex')));
  });
}

// what: {url, file, sha256, size}. go() false = pause now (the part stays); rate() = most bytes a second, 0 = no limit. -> path or null when paused
async function bring({ fetch, what, dir, go = () => true, rate = () => 0, onStep = () => {}, log = () => {}, wait = 3000, tries = 10 }) {
  const file = path.join(dir, what.file), part = file + '.part', seal = file + '.ok';
  fs.mkdirSync(dir, { recursive: true });
  const sealed = () => { try { return fs.readFileSync(seal, 'utf8') === what.sha256 && fs.statSync(file).size === what.size; } catch (e) { return false; } };
  if (sealed()) return file;
  let last = null, restarted = false;
  for (let i = 0; i < tries; i++) {
    if (i) await sleep(wait * Math.min(i, 6));
    if (!go()) return null;
    let have = fs.existsSync(part) ? fs.statSync(part).size : 0;
    if (have > what.size) { fs.rmSync(part, { force: true }); have = 0; }
    let out = null;
    const stop = new AbortController();
    try {
      if (have < what.size) {
        const r = await fetch(what.url, { signal: stop.signal, headers: { 'Accept-Encoding': 'identity', ...(have ? { Range: `bytes=${have}-` } : {}) } });
        if (r.status !== 200 && r.status !== 206) throw new Error('HTTP ' + r.status);
        if (r.status === 200) have = 0;
        out = await fs.promises.open(part, have ? 'a' : 'w');
        const rd = r.body.getReader(), t0 = Date.now(); let got = have, paced = Date.now(), since = 0;
        for (;;) {
          let late; const x = await Promise.race([rd.read(), new Promise((_, no) => { late = setTimeout(() => no(new Error('nothing came for a minute')), 60000); })]).finally(() => clearTimeout(late));
          if (x.done) break;
          await out.write(x.value); got += x.value.length; since += x.value.length;
          onStep({ got, size: what.size, speed: (got - have) / Math.max(.5, (Date.now() - t0) / 1000) });
          if (!go()) { stop.abort(); await out.close(); return null; }
          const most = rate();
          if (most) { const ahead = since / most * 1000 - (Date.now() - paced); if (ahead > 50) await sleep(Math.min(ahead, 2000)); }
          if (Date.now() - paced > 5000) { paced = Date.now(); since = 0; }
        }
        await out.close(); out = null;
        if (got !== what.size) throw new Error(`stopped at ${got} of ${what.size}`);
      }
      onStep({ got: what.size, size: what.size, checking: true });
      const f = await fingerprint(part, () => !go());
      if (f !== what.sha256) { fs.rmSync(part, { force: true }); if (restarted) throw Object.assign(new Error('the file is not the one that was chosen'), { final: true }); restarted = true; throw new Error('the file came damaged: once more from the start'); }
      fs.renameSync(part, file); fs.writeFileSync(seal, what.sha256);
      return file;
    } catch (e) {
      stop.abort(); if (out) await out.close().catch(() => {});
      if (!go()) return null;
      last = e; log(`coding model: ${e && e.message}`);
      if (e.final) break;
    }
  }
  throw last;
}
module.exports = { bring, fingerprint };
