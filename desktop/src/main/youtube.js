'use strict';
// His YouTube playlists, private ones too (Khalid, 2026-12-28: "either by b connecting to youtube on chrome or some other method").
// Google lets nobody sign in inside an app's own window, so his ordinary browser opens Google's page. What comes back is a code that is
// good once and only with a secret that never left this computer; it is changed for a key that can look at YouTube for one hour and
// change nothing. The key goes to his own store for the reading and is forgotten here.
const crypto = require('crypto');
const SUPA = 'https://bdmjenqcyvzouusfcgow.supabase.co', KEY = 'sb_publishable_W6V6OaQ9aXvpVVV9k4Lrpg_pCPuBLvB';   // public by design (auth-config.js)
const BACK = 'https://justhodl.ai/app-return.html?for=youtube-pc', SCOPE = 'https://www.googleapis.com/auth/youtube.readonly', WAIT = 10 * 60000;
const b64 = (b) => Buffer.from(b).toString('base64url');

class YouTube {
  // call(method, body): his store (VideoQueue.call); open(url): his own browser
  constructor({ fetch, call, open, log }) { Object.assign(this, { fetch, call, open, log }); this.secret = ''; this.done = null; }
  static address(challenge) { return `${SUPA}/auth/v1/authorize?provider=google&scopes=${encodeURIComponent(SCOPE)}&redirect_to=${encodeURIComponent(BACK)}&code_challenge=${challenge}&code_challenge_method=s256`; }
  // -> {ok:true, lists} or {ok:false, why, kind}. onStep(text) while it goes on.
  connect(onStep) {
    if (this.done) this.done({ ok: false, kind: 'again', why: '' });
    this.secret = b64(crypto.randomBytes(48)); this.step = onStep || (() => {});
    return new Promise((ok) => {
      const t = setTimeout(() => this.done && this.done({ ok: false, kind: 'late', why: 'Google’s page was not finished. Press Connect YouTube again.' }), WAIT); if (t.unref) t.unref();
      this.done = (r) => { clearTimeout(t); this.done = null; this.secret = ''; ok(r); };
      this.open(YouTube.address(b64(crypto.createHash('sha256').update(this.secret).digest())));
    });
  }
  // the browser's page handed the app justhodl://youtube?code=…
  async came(q) {
    if (!this.done || !this.secret) return;
    const end = this.done, v = this.secret; this.secret = '';
    if (!q.code) return end({ ok: false, kind: 'no', why: 'Google was not allowed to show YouTube, so nothing was connected.' });
    try {
      this.step('Reading your playlists');
      const h = { apikey: KEY, 'Content-Type': 'application/json' }, r = await this.fetch(SUPA + '/auth/v1/token?grant_type=pkce', { method: 'POST', headers: h, body: JSON.stringify({ auth_code: q.code, code_verifier: v }) });
      const a = r.ok ? await r.json() : null;
      if (!a || !a.provider_token) return end({ ok: false, kind: 'code', why: 'That did not come through. Press Connect YouTube again.' });
      this.fetch(SUPA + '/auth/v1/logout?scope=local', { method: 'POST', headers: { ...h, Authorization: 'Bearer ' + a.access_token } }).catch(() => {});   // only YouTube was asked for, not a sign-in
      end(await readAll((b) => this.call('PUT', b), a.provider_token, this.step));
    } catch (e) { this.log(`youtube ${e && e.message}`); end({ ok: false, kind: 'net', why: 'The line was cut. Press Connect YouTube again.' }); }
  }
}
// the lists first, then the videos of each, a list at a time
async function readAll(put, token, step) {
  const r = await put({ google: { token } }), d = r && r.doc;
  if (!r || !r.ok || !d) return { ok: false, kind: (d && d.kind) || 'net', why: (d && d.error) || 'Your brain did not answer. Try again in a moment.' };
  let n = 0; const all = (d.lists || []).filter((l) => l.src === 'google');
  for (const l of all) { step(`Reading “${l.title}” (${++n} of ${all.length})`); const x = await put({ google: { token, list: l.id } }); if (x && x.doc && /^(again|quota)$/.test(x.doc.kind)) return { ok: false, kind: x.doc.kind, why: x.doc.error }; }
  return { ok: true, lists: all.length };
}
module.exports = { YouTube, readAll };
