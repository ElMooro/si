'use strict';
// His own brain notes, searched on this computer for this computer's model only. The notes come through his own sign-in, stay in
// memory while the app is open and are written nowhere; their words never go into a web search, a log or a file.
const { words } = require('./facts');
class Notes {
  constructor({ ask, now = Date.now }) { Object.assign(this, { ask, now }); this.at = 0; this.L = null; }
  async all() {
    if (this.L && this.now() - this.at < 3600000) return this.L;
    const r = await this.ask('GET').catch(() => null), N = r && r.ok && r.doc && Array.isArray(r.doc.notes) ? r.doc.notes : null; if (!N) return this.L || [];
    this.at = this.now(); this.L = N.filter((n) => n && (n.text || n.body) && !n.deleted).map((n) => { const t = String(n.text || n.body).replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim(); return { t, w: words(`${n.title || ''} ${(n.about && n.about.title) || ''} ${t}`), d: String(n.date || n.ts || n.created || n.updated || '').slice(0, 10), v: n.kind === 'video' ? String((n.about && n.about.title) || 'video') : '' }; });
    this.df = new Map(); for (const n of this.L) for (const w of new Set(n.w)) this.df.set(w, (this.df.get(w) || 0) + 1); return this.L;
  }
  async find(q, n = 6) {
    const L = await this.all(), W = [...new Set(words(q))].filter((w) => !/^(?:note|brain|write|wrote|said|say|video|think|idea|thesis)$/.test(w)); if (!L.length || !W.length) return [];
    return L.map((x) => { let s = 0; for (const w of W) { const f = x.w.filter((y) => y === w).length; if (f) s += Math.log(1 + L.length / (this.df.get(w) || 1)) * f * 2 / (f + 1.2 * (.4 + .6 * x.w.length / 120)); } return [s, x]; }).filter((x) => x[0] > .8).sort((a, b) => b[0] - a[0]).slice(0, n)
      .map(([, x]) => { let i = 0; const lo = x.t.toLowerCase(); if (x.t.length > 360) { const at = W.map((w) => lo.indexOf(w)).filter((k) => k >= 0); i = Math.max(0, Math.min(...(at.length ? at : [0])) - 120); } const cut = x.t.slice(i, i + 360); return { t: `Khalid wrote${x.v ? `, from the video "${x.v.slice(0, 80)}"` : ''}: "${(i ? '...' : '') + cut + (x.t.length > i + 360 ? '...' : '')}"`, k: 'brain', n: 'Your brain notes', p: '/brain.html', d: /^\d{4}-\d\d-\d\d$/.test(x.d) ? x.d : '', own: true }; });
  }
}
module.exports = { Notes };
