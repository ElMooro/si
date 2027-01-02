'use strict';
// One question to an owner-only address of our own data service, asked through one of the site's open pages, where the owner's sign-in
// lives. When that page holds none, this allowed computer gets one from the door (as for the waiting list of videos, videos.js).
class OwnerLine {
  // direct(method, body, token, path): this process asks by itself, past the pages, first (as videos.js does); a chart tab that stops
  // answering then no longer stops what is sent (the coding practice's saves stopped with it on Jan 1 2027). The page is asked when that fails.
  constructor({ exec, session = async () => null, path, direct = null }) { Object.assign(this, { exec, session, path, direct }); this.own = null; }
  async ask(method, body) {
    const now = Date.now() / 1000, own = () => (this.own && this.own.expires_at > now + 60 ? this.own.access_token : '');
    if (this.direct) {
      if (!own()) this.own = await this.session().catch(() => null);
      let d = null, t;
      if (own()) try { d = await Promise.race([Promise.resolve(this.direct(method, body === undefined ? null : body, own(), this.path)), new Promise((r) => { t = setTimeout(() => r(null), 45000); })]); } catch (e) { d = null; } finally { clearTimeout(t); }
      if (d && (d.ok || (d.status !== 0 && d.status !== 401 && d.status < 500))) return d;
      if (d && d.status === 401) this.own = null;
    }
    // a page that does not answer never holds the caller: 45 seconds at most (Khalid 2027-01-01: "My system is very slow and isnt loading")
    const go = async (token) => { let t; try { return await Promise.race([this.exec(`(${inPage.toString()})(${JSON.stringify(this.path)},${JSON.stringify(method)},${JSON.stringify(body === undefined ? null : body)},${JSON.stringify(token)})`), new Promise((r) => { t = setTimeout(() => r(null), this.waitMs || 45000); if (t.unref) t.unref(); })]); } catch (e) { return null; } finally { clearTimeout(t); } };
    const r = await go(own());
    if (!r || r.ok || (r.status !== 0 && r.status !== 401)) return r;
    this.own = await this.session().catch(() => null);
    return own() ? go(own()) : r;
  }
}
// runs in the page
async function inPage(path, method, body, own) {
  let t = own || '';
  if (!t) try { if (window.JustHodlAuth && JustHodlAuth.getAccessToken) t = await JustHodlAuth.getAccessToken(); } catch (e) { t = ''; }
  if (!t) for (const k of Object.keys(localStorage)) if (/^sb-.*-auth-token$/.test(k)) { try { const v = JSON.parse(localStorage.getItem(k)); if (v && (!v.expires_at || v.expires_at * 1000 > Date.now() + 5000)) t = v.access_token || ''; } catch (e) { /* unreadable */ } }
  if (!t) return { ok: false, status: 0 };
  try {
    // the request itself gives up after 30 seconds, so a hung one does not keep one of the page's connections
    const c = new AbortController(), k = setTimeout(() => c.abort(), 30000);
    try {
      const r = await fetch('https://api.justhodl.ai' + path, { method, headers: { Authorization: 'Bearer ' + t, ...(body ? { 'Content-Type': 'application/json' } : {}) }, ...(body ? { body: JSON.stringify(body) } : {}), cache: 'no-store', signal: c.signal });
      return { ok: r.ok, status: r.status, doc: await r.json().catch(() => null) };
    } finally { clearTimeout(k); }
  } catch (e) { return { ok: false, status: -1 }; }
}
module.exports = { OwnerLine };
