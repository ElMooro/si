"""Look at every live page: what it draws, where, and a picture.  argv: list file, part, parts, out dir, [phone]"""
import io, json, os, re, sys, time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "aws/ops/checks")); sys.path.insert(0, str(ROOT / "aws/shared"))
from door_browser import as_the_app, cookie
from playwright.sync_api import sync_playwright
from PIL import Image
LOOK = r"""() => {
 const vis = e => { const r = e.getBoundingClientRect(), s = getComputedStyle(e); return r.width > 0 && r.height > 0 && s.visibility !== 'hidden' && s.display !== 'none' && +s.opacity > .05; };
 const box = e => { const r = e.getBoundingClientRect(); return [Math.round(r.left + scrollX), Math.round(r.top + scrollY), Math.round(r.width), Math.round(r.height)]; };
 const near = e => { let n = e; for (let i = 0; i < 7 && n; i++) { const h = n.querySelector && n.querySelector('h1,h2,h3,h4,.title,.sec-title,figcaption'); if (h && h.textContent.trim()) return h.textContent.trim().slice(0, 70); n = n.parentElement; } return ''; };
 const marks = e => e.tagName === 'CANVAS' ? -1 : e.querySelectorAll('path,rect,circle,line,polyline,polygon').length;
 const V = [...document.querySelectorAll('svg,canvas,.plotly,[class*=heat],[class*=map]')].filter(e => (e.tagName === 'CANVAS' || e.tagName.toLowerCase() === 'svg') && vis(e) && e.getBoundingClientRect().width > 170 && e.getBoundingClientRect().height > 60)
   .filter(e => !(e.parentElement && e.parentElement.closest('svg'))).map(e => ({b: box(e), m: marks(e), k: e.tagName[0], h: near(e), j: !!e.closest('.jev'), l: !!e.closest('[class*=jlh],[id*=long-history],[class*=long-hist]'), c: (e.closest('[id]') || {}).id || ''}));
 const T = [...document.querySelectorAll('table')].filter(vis).map(e => ({b: box(e), r: e.rows.length, c: e.rows[0] ? e.rows[0].cells.length : 0, h: near(e)}));
 const H = [...document.querySelectorAll('h1,h2,h3')].filter(vis).slice(0, 60).map(e => [Math.round(e.getBoundingClientRect().top + scrollY), e.tagName, e.textContent.trim().slice(0, 90)]);
 const t = document.body.innerText || '';
 const bad = (t.match(/\bNaN\b|\bundefined\b|\bInfinity\b|\[object/g) || []).length;
 const sad = (t.match(/[^\n]{0,60}(no data|not available|unavailable|could ?n.t (be )?(read|load)|failed to load|loading…|loading\.\.\.)[^\n]{0,60}/gi) || []).slice(0, 8);
 return {title: document.title, hgt: document.documentElement.scrollHeight, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, v: V, t: T, h: H, bad, sad, words: t.split(/\s+/).length,
   jev: (window.__jhEngineView || {}).status || null, jeverr: (window.__jhEngineView || {}).error || null, jevread: (window.__jhEngineView || {}).read || null, we: [...document.querySelectorAll('.jh-we-top,.jh-we')].map(box), sib: (() => { const u = document.querySelector('.jh-we-top'); if (!u) return null; const o = []; let n = u.nextElementSibling, p = u; for (let i = 0; i < 14; i++) { if (!n) { p = p.parentElement; if (!p || p === document.body) break; n = p.nextElementSibling; o.push('UP'); continue; } const r = n.getBoundingClientRect(); if (r.height > 0) o.push(n.tagName + '#' + n.id + '.' + String(n.className).slice(0, 50) + ' ' + Math.round(r.width) + 'x' + Math.round(r.height) + ' svg' + [...n.querySelectorAll('svg,canvas')].filter(z => z.getBoundingClientRect().height > 90).length + ' tb' + n.querySelectorAll('table').length + ' kids' + n.children.length); n = n.nextElementSibling; } return o; })(), jevb: [...document.querySelectorAll('.jev')].map(box), fold: [...document.querySelectorAll('.jhfold button, .jh-fold button, [data-part]')].map(e => e.textContent.trim().slice(0, 40)).slice(0, 30)}; }"""
def main(lst, part, parts, out, phone=False):
    out = Path(out); pages = [l.strip() for l in open(lst) if l.strip()][part::parts]
    vp = {"width": 390, "height": 844} if phone else {"width": 1440, "height": 900}
    res, t0 = {}, time.time()
    with sync_playwright() as p:
        b = p.chromium.launch(args=["--no-sandbox"])
        ctx = b.new_context(viewport=vp, service_workers="block"); ctx.add_cookies([cookie(7200)]); ctx.route("**/*", as_the_app())
        def give(f):
            def go(route): route.fulfill(path=str(f))
            return go
        for f in ((ROOT / "lab/over").rglob("*") if (ROOT / "lab/over").exists() else []):
            if f.is_file(): ctx.route(re.compile("justhodl\\.ai/" + re.escape(str(f.relative_to(ROOT / "lab/over"))) + "(\\?|$)"), give(f))
        warm = ctx.new_page(); warm.goto("https://justhodl.ai/about.html", wait_until="domcontentloaded"); warm.wait_for_timeout(5000); warm.close()
        for pg in pages:
            page = ctx.new_page(); errs, docs, calls = [], {}, {}
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            def got(r):
                u = r.url.split("?")[0]
                if "/data/" in u or u.endswith((".json", ".gz")): docs[u.split("justhodl.ai")[-1][-90:]] = [r.status, int(r.headers.get("content-length") or 0)]
                if "workers.dev" in u or "api.justhodl" in u:
                    k = "/".join(u.split("/")[3:5])[:40]; calls[k] = calls.get(k, 0) + 1
            page.on("response", got)
            r = {}
            try:
                page.goto("https://justhodl.ai/" + pg, wait_until="domcontentloaded", timeout=45000)
                page.wait_for_timeout(5000)
                last = None
                for _ in range(7):
                    try: r = page.evaluate(LOOK)
                    except Exception: r = {}; page.wait_for_timeout(1500); continue
                    now = (len(r.get("v", [])), r.get("hgt"), r.get("jev"))
                    if now == last and not str(r.get("jev") or "").startswith(("wait", "load")): break
                    last = now; page.wait_for_timeout(1500)
                if phone:
                    try:
                        page.mouse.wheel(0, 700); page.wait_for_timeout(700)
                        r["edge"] = page.evaluate("()=>[innerWidth,scrollY,document.documentElement.className.includes('jh-edge-in')].concat(['.wr-handle','.jhnav-handle'].map(q=>{var e=document.querySelector(q);if(!e)return null;var b=e.getBoundingClientRect();return [Math.round(b.left),Math.round(b.right)]}))")
                        page.mouse.wheel(0, -200); page.wait_for_timeout(500)
                        r["edge2"] = page.evaluate("()=>{var e=document.querySelector('.wr-handle');return e?Math.round(e.getBoundingClientRect().left):null}")
                        page.evaluate("()=>scrollTo(0,0)"); page.wait_for_timeout(500)
                    except Exception as e: r["edge"] = str(e)[:80]
                raw = page.screenshot(type="jpeg", quality=80, full_page=True, clip={"x": 0, "y": 0, "width": vp["width"], "height": min(max(r.get("hgt") or 900, 900), 3600 if not phone else 3400)}, timeout=30000)
                im = Image.open(io.BytesIO(raw)).convert("RGB"); w = (int(os.environ.get("WIDE", "760"))) if not phone else 390
                im.resize((w, int(im.height * w / im.width)), Image.LANCZOS).save(out / (pg.replace("/", "__").replace(".html", "") + ("-phone" if phone else "") + ".jpg"), quality=70)
            except Exception as e: r["threw"] = str(e)[:200]
            r.update(errs=errs[:5], docs=docs, calls=calls); res[pg] = r
            try: page.close()
            except Exception: pass
            (out / ("look%s-%s-%d.json" % ("-phone" if phone else "", Path(lst).stem, part))).write_text(json.dumps(res))
        b.close()
    print("done", len(res), int(time.time() - t0))
if __name__ == "__main__":
    a = sys.argv; main(a[1], int(a[2]), int(a[3]), a[4], len(a) > 5 and a[5] == "phone")
