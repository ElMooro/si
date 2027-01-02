"""Press what a person presses, in a real browser, and note what does nothing, what is covered, what vanishes and what fails quietly.
Read-only for the system: a made-up sign-in, every request that is not a plain read is stopped here and written down."""
import re
import urllib.request

BASE = "https://justhodl.ai"
PHONE = dict(viewport={"width": 412, "height": 915}, device_scale_factor=2, is_mobile=True, has_touch=True,
             user_agent="Mozilla/5.0 (Linux; Android 15; Pixel 9) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36 jh-ops")
DESK = dict(viewport={"width": 1440, "height": 900},
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 jh-ops")
SKIP = re.compile(r"sign ?(in|out|up)|log ?(in|out)\b|delete account|subscribe|send (to|test|it)|google|upgrade|checkout|run (engine|now)|trigger engine|force|rebuild|print\b", re.I)
STARTS = re.compile(r"[?&](run|force|refresh|rebuild|invoke|trigger)=", re.I)

HOOK = r"""
(() => { if (window.__jp) return; const P = window.__jp = {m: [], noise: new WeakSet(), dl: 0, copy: 0, canvas: 0};
  const start = () => { new MutationObserver(l => { for (const x of l) { const t = x.target.nodeType === 1 ? x.target : x.target.parentElement; if (t) P.m.push([t, x.type, x.attributeName]); if (P.m.length > 6000) P.m.splice(0, 3000); } })
      .observe(document.documentElement, {subtree: true, childList: true, attributes: true, characterData: true}); };
  if (document.documentElement) start(); else document.addEventListener('readystatechange', start, {once: true});
  const ci = CanvasRenderingContext2D.prototype, f = ci.fillText; ci.fillText = function (t) { P.canvas = (P.canvas * 31 + String(t).length + (String(t).charCodeAt(0) || 0)) >>> 0; return f.apply(this, arguments); };
  try { const c = navigator.clipboard; if (c) { c.writeText = async t => { P.copy++; }; } } catch (e) {}
  const ac = HTMLAnchorElement.prototype.click; HTMLAnchorElement.prototype.click = function () { if (this.download || /^blob:|^data:/.test(this.href)) P.dl++; return ac.apply(this, arguments); };
  window.print = () => { P.dl++; };
})();"""

LIST = r"""(max) => { const vis = e => { const r = e.getBoundingClientRect(), s = getComputedStyle(e); return r.width > 3 && r.height > 3 && s.visibility !== 'hidden' && s.display !== 'none' && +s.opacity > 0.02; };
  const out = [], seen = {}; let n = 0;
  for (const e of document.querySelectorAll('body *')) { const t = e.tagName; if (/^(SCRIPT|STYLE|SVG|PATH|OPTION|HTML|BODY|IFRAME)$/i.test(t) && t !== 'svg') continue;
    const nat = /^(BUTTON|SELECT|SUMMARY)$/.test(t) || (t === 'INPUT' && /checkbox|radio|range/.test(e.type)) || /button|tab|switch|checkbox|menuitem/.test(e.getAttribute('role') || '');
    let ptr = false; if (!nat) { const c = getComputedStyle(e).cursor; if (c === 'pointer') { const p = e.parentElement; ptr = !p || getComputedStyle(p).cursor !== 'pointer'; } }
    if (!nat && !ptr) continue; const a = e.closest('a[href]'); if (a && !/^(#|javascript)/i.test(a.getAttribute('href') || '')) continue;
    if (e.tagName === 'LABEL' && e.querySelector('input,select')) continue; if (e.disabled || !vis(e)) continue;
    const par = e.parentElement, key = t + '.' + String(e.className && e.className.baseVal === undefined ? e.className : '').replace(/\b(on|active|sel|selected)\b/g, '').trim() + '<' + (par ? par.tagName + '.' + (par.id || String(par.className).slice(0, 40)) : '');
    const row = /^(TR|TD|TH|LI|G|RECT)$/i.test(t) || (par && par.children.length > 14); seen[key] = (seen[key] || 0) + 1; if (row && seen[key] > 3) continue;
    const id = 'p' + (n++); e.setAttribute('data-jp', id); const r = e.getBoundingClientRect();
    out.push({id, tag: t.toLowerCase(), el: e.id || '', cls: String(e.className && e.className.baseVal === undefined ? e.className : '').slice(0, 50), label: ((e.innerText || '').trim().replace(/\s+/g, ' ').slice(0, 50) || e.title || e.getAttribute('aria-label') || e.name || '').slice(0, 60),
      nat, w: Math.round(r.width), h: Math.round(r.height), x: Math.round(r.left), y: Math.round(r.top + scrollY), on: /\b(on|active|is-on|selected)\b/.test(String(e.className)) || e.getAttribute('aria-pressed') === 'true' || e.getAttribute('aria-selected') === 'true' || e.checked === true,
      where: (e.closest('section[id],main[id],div[id],header,nav,aside') || {}).id || (e.closest('header,nav,aside') || {tagName: ''}).tagName.toLowerCase()});
    if (out.length >= max) break; } return out; }"""

QUIET = "() => { const P = window.__jp; if (!P) return 0; for (const [t] of P.m) { P.noise.add(t); } const n = P.m.length; P.m.length = 0; return n; }"
MARK = r"""(id) => { const P = window.__jp, e = document.querySelector('[data-jp="' + id + '"]'); if (!P || !e) return null; P.m.length = 0; P.dl0 = P.dl; P.copy0 = P.copy; P.cv0 = P.canvas; P.url0 = location.href; P.sy0 = scrollY; P.ls0 = JSON.stringify(localStorage).length + ':' + Object.keys(localStorage).length; return e.isConnected; }"""
AFTER = r"""(id) => { const P = window.__jp, e = document.querySelector('[data-jp="' + id + '"]'); const live = P.m.filter(x => !P.noise.has(x[0]) || (e && (x[0] === e || x[0].contains(e)) )); const names = {}; for (const [t, k, a] of live) { const s = (t.id ? '#' + t.id : t.tagName.toLowerCase() + '.' + String(t.className && t.className.baseVal === undefined ? t.className : '').split(' ')[0]) + (a ? '@' + a : ''); names[s] = (names[s] || 0) + 1; }
  const toast = [...document.querySelectorAll('#toast,.toast,[role=alert],[role=status],.snack')].filter(t => t.getBoundingClientRect().height > 0 && getComputedStyle(t).visibility !== 'hidden' && +getComputedStyle(t).opacity > .1).map(t => (t.innerText || '').trim().slice(0, 160)).filter(Boolean).slice(0, 2);
  return {n: live.length, what: Object.entries(names).sort((a, b) => b[1] - a[1]).slice(0, 4).map(x => x[0]), dl: P.dl - P.dl0, copy: P.copy - P.copy0, cv: P.canvas !== P.cv0, url: location.href !== P.url0 ? location.href : '', scroll: Math.abs(scrollY - P.sy0) > 30,
    store: (JSON.stringify(localStorage).length + ':' + Object.keys(localStorage).length) !== P.ls0, gone: !e, on: e ? (/\b(on|active|is-on|selected)\b/.test(String(e.className)) || e.getAttribute('aria-pressed') === 'true' || e.getAttribute('aria-selected') === 'true' || e.checked === true) : null, toast}; }"""


def held():
    cfg = urllib.request.urlopen(urllib.request.Request(BASE + "/auth-config.js", headers={"User-Agent": DESK["user_agent"]}), timeout=30).read().decode("utf-8", "replace")
    ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", cfg) or [None, "none"])[1]
    return ("try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, "
            "token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref)


class Watch:
    """What the page asks for and what fails, by moment."""

    def __init__(self, page):
        self.errs, self.fails, self.stopped = [], [], []
        page.on("pageerror", lambda e: self.errs.append(str(e)[:220]))
        page.on("response", lambda x: self.fails.append("%d %s" % (x.status, re.sub(r"\?.*", "", x.url)[:120])) if x.status >= 400 and "/userdata/" not in x.url and "supabase" not in x.url and "private-artifact" not in x.url else None)
        page.on("dialog", self._dialog)
        self.dialogs = []

    async def _dialog(self, d):
        self.dialogs.append("%s: %s" % (d.type, d.message[:140]))
        try:
            await d.dismiss()
        except Exception:  # noqa: BLE001
            pass

    async def guard(self, ctx):
        async def go(route):
            q = route.request
            if q.method not in ("GET", "HEAD", "OPTIONS") or (STARTS.search(q.url) and "justhodl" in q.url + "lambda-url"):
                self.stopped.append("%s %s" % (q.method, re.sub(r"\?.*", "", q.url)[:120]))
                return await route.abort()
            await route.continue_()
        await ctx.route("**/*", go)

    def take(self):
        o = {"errs": self.errs[:3], "fails": sorted(set(self.fails))[:4], "stopped": sorted(set(self.stopped))[:3], "dialogs": self.dialogs[:2]}
        self.errs, self.fails, self.stopped, self.dialogs = [], [], [], []
        return {k: v for k, v in o.items() if v}


async def press(page, w, c, touch, wait=900, hold=0):
    """One press. Returns what happened: dead, covered, vanished, or fine."""
    sel = '[data-jp="%s"]' % c["id"]
    loc = page.locator(sel).first
    w.take()
    if await page.evaluate(MARK, c["id"]) is None:
        return {"r": "gone before"}
    try:
        if c["tag"] == "select":
            v = await page.evaluate("(s) => { const e = document.querySelector(s); const o = [...e.options].filter(x => !x.disabled && x.value !== e.value); return o.length ? o[0].value : null; }", sel)
            if v is None:
                return {"r": "one choice"}
            await loc.select_option(v, timeout=2500)
        elif c["tag"] == "input" and c.get("range"):
            await loc.fill(str(c["range"]), timeout=2500)
        elif touch:
            await loc.tap(timeout=2500)
        else:
            await loc.click(timeout=2500)
    except Exception as e:  # noqa: BLE001
        t = str(e)
        m = re.search(r"<([^>]{0,140})>[^\n]{0,80}intercepts pointer events", t)
        return {"r": "covered" if m else "cannot press", "by": m.group(1)[:110] if m else re.sub(r"\s+", " ", t)[-160:]}
    await page.wait_for_timeout(wait)
    try:
        a = await page.evaluate(AFTER, c["id"])
    except Exception:  # noqa: BLE001 - the page moved on
        return {"r": "left the page", "to": page.url, **w.take()}
    x = w.take()
    did = a["n"] or a["dl"] or a["copy"] or a["cv"] or a["url"] or a["scroll"] or a["store"] or a["gone"] or x.get("dialogs") or x.get("stopped")
    o = {"r": "ok" if did else "dead", "on": a["on"], "what": a["what"], **x}
    for k in ("toast", "url", "dl", "copy"):
        if a[k]:
            o[k] = a[k]
    if hold and a["on"] is not None and a["on"] != c["on"]:
        await page.wait_for_timeout(hold)
        b = await page.evaluate("(id) => { const e = document.querySelector('[data-jp=\"' + id + '\"]'); return e ? (/\\b(on|active|is-on|selected)\\b/.test(String(e.className)) || e.getAttribute('aria-pressed') === 'true' || e.getAttribute('aria-selected') === 'true' || e.checked === true) : null; }", c["id"])
        if b is not None and b != a["on"]:
            o["r"] = "did not stay"
    return o
