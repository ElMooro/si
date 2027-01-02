'use strict';
// The files of the free speech model (OpenAI's Whisper, MIT licence, as published on Hugging Face), fetched once and kept on this
// computer. A line that breaks goes on from where it stopped; a file counts only when all of it is there.
const fs = require('fs'), path = require('path');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

class ModelFiles {
  constructor({ fetch, dir, base = 'https://huggingface.co', log = () => {}, wait = 2000 }) { Object.assign(this, { fetch, dir, base, log, wait }); this.going = new Map(); this.seen = new Map(); }
  progress() { let got = 0, size = 0; for (const [g, s] of this.seen.values()) { got += g; size += s; } return { got, size, busy: this.going.size > 0 }; }
  // name: '<owner>/<model>/<file>' -> the path of the whole file, or null when the publisher has none by that name
  get(name) {
    if (!/^[\w.-]+\/[\w.-]+(\/[\w.-]+){1,2}$/.test(name) || name.includes('..')) return Promise.resolve(null);
    const file = path.join(this.dir, ...name.split('/'));
    if (fs.existsSync(file)) return Promise.resolve(file);
    if (!this.going.has(name)) this.going.set(name, this.bring(name, file).finally(() => this.going.delete(name)));
    return this.going.get(name);
  }
  async bring(name, file) {
    const [o, m, ...f] = name.split('/'), url = `${this.base}/${o}/${m}/resolve/main/${f.join('/')}`, part = file + '.part';
    fs.mkdirSync(path.dirname(file), { recursive: true });
    let last = null;
    for (let i = 0; i < 8; i++) {
      if (i) await sleep(this.wait * Math.min(i, 5));
      const have = fs.existsSync(part) ? fs.statSync(part).size : 0;
      let out = null;
      try {
        const r = await this.fetch(url, { headers: { 'Accept-Encoding': 'identity', ...(have ? { Range: `bytes=${have}-` } : {}) } });
        if (r.status === 404 || r.status === 401) return null;
        if (r.status === 416) { fs.rmSync(part, { force: true }); throw new Error('starts again'); }
        if (r.status !== 200 && r.status !== 206) throw new Error('HTTP ' + r.status);
        const on = r.status === 206, whole = on ? +String(r.headers.get('content-range') || '').split('/')[1] : r.headers.get('content-encoding') ? 0 : +r.headers.get('content-length') || 0;
        let got = on ? have : 0;
        out = fs.openSync(part, on ? 'a' : 'w');
        for (const rd = r.body.getReader(); ;) { const x = await rd.read(); if (x.done) break; fs.writeSync(out, x.value); got += x.value.length; this.seen.set(name, [got, whole || got]); }
        fs.closeSync(out); out = null;
        if (whole && got !== whole) throw new Error(`stopped at ${got} of ${whole}`);
        fs.renameSync(part, file);
        return file;
      } catch (e) { last = e; if (out !== null) fs.closeSync(out); this.log(`speech model ${f.join('/')}: ${e && e.message}`); }
    }
    throw last;
  }
}
module.exports = { ModelFiles };
