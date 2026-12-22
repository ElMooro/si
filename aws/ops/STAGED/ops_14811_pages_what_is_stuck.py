#!/usr/bin/env python3
"""ops 14811 - opens every page of the site as a signed-in visitor would (made-up sign-in, no account touched) and writes down
what is broken: script errors, files that do not load, numbers printed as NaN or undefined, sections that never stop loading.
Read-only. Khalid's own engine pages (khalid*) are not opened. Full list in aws/ops/reports/14811-page-audit.json.gz.
SHARD env/arg: none. Desktop width; the main pages are opened again at a phone's width."""
from pathlib import Path
import asyncio
import gzip
import importlib.util
import json
import re
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_14811_pages_what_is_stuck"
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0, LIMIT = time.time(), 50 * 60
SKIP_DIR = {"_partials", "archive", "chrome-extension", "desktop", "docs", "tests", "node_modules", "aws", "khalid", "ma", "ka", "web", "tools"}
PHONE = ["index", "chart", "decisions", "best-trades", "live-scorecard", "buy-check", "buy-screener", "combined-score", "regime-verdict", "pick-models",
         "sell", "theme-heat", "asset-picker", "opportunity-finder", "quant-tools", "risk-reward", "portfolio-builder", "proven-tools", "earnings-growth",
         "sector-tilt", "leaders", "bonds", "crypto-pressure", "global-markets", "calendar", "alarm-board", "crisis-score", "unemployment"]
LOOK = r"""() => { const b = document.body; if (!b) return {}; const txt = b.innerText || '';
  const bad = []; const re = /(\bNaN\b|\bundefined\b|\[object Object\]|\bInfinity\b(?! Natural| Inc))/g; let m; while ((m = re.exec(txt)) && bad.length < 6) bad.push(txt.slice(Math.max(0, m.index - 50), m.index + 40).replace(/\s+/g, ' '));
  const vis = e => { const r = e.getBoundingClientRect(); return r.width > 0 && r.height > 0; };
  const load = [...document.querySelectorAll('body *')].filter(e => e.children.length === 0 && /^\s*(loading|fetching|reading)\b.{0,60}$/i.test(e.textContent || '') && vis(e)).slice(0, 6).map(e => (e.id || (e.parentElement || {}).id || e.className || e.tagName) + ': ' + e.textContent.trim().slice(0, 60));
  const err = [...document.querySelectorAll('body *')].filter(e => e.children.length === 0 && /(failed to|could not|couldn't|unable to|not available right now|error loading|no data( |$|\.))/i.test(e.textContent || '') && vis(e)).slice(0, 8).map(e => e.textContent.trim().replace(/\s+/g, ' ').slice(0, 140));
  const deadCanvas = [...document.querySelectorAll('canvas')].filter(c => vis(c) && (c.width === 0 || c.height === 0)).length;
  return { len: txt.length, bad, load, err, title: document.title, canvas: document.querySelectorAll('canvas').length, deadCanvas, rows: document.querySelectorAll('tbody tr').length,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, head: txt.replace(/\s+/g, ' ').slice(0, 160) }; }"""


def clean(u):
    return re.sub(r"[?#].*", "", str(u))[:160]


def pages():
    out = []
    for f in sorted(ROOT.rglob("*.html")):
        rel = f.relative_to(ROOT)
        if len(rel.parts) > 2 or (len(rel.parts) == 2 and rel.parts[0] in SKIP_DIR) or "khalid" in str(rel).lower():
            continue
        out.append(str(rel))
    return out


async def visit(ctx, path, phone, res):
    page = await ctx.new_page()
    errs, cons, bad = [], [], {}
    page.on("pageerror", lambda e: errs.append(str(e).replace("\n", " ")[:200]))
    page.on("console", lambda m: cons.append(m.text.replace("\n", " ")[:200]) if m.type == "error" and "Failed to load resource" not in m.text else None)
    page.on("response", lambda r: bad.setdefault(clean(r.url), r.status) if r.status >= 400 else None)
    page.on("requestfailed", lambda r: bad.setdefault(clean(r.url), "failed " + str((r.failure or ""))[:40]) if "ERR_ABORTED" not in str(r.failure) else None)
    x = {}
    try:
        await page.goto("%s/%s" % (BASE, path), wait_until="domcontentloaded", timeout=45000)
        await page.wait_for_timeout(7000)
        for _ in range(5):
            try:
                x = await page.evaluate(LOOK)
            except Exception as e:  # noqa: BLE001
                x = {"eval": str(e)[:120]}
            if not x.get("load") and (x.get("len") or 0) > 400:
                break
            await page.wait_for_timeout(5000)
        x["url"] = clean(page.url)
    except Exception as e:  # noqa: BLE001
        x["goto"] = str(e)[:160]
    try:
        await page.close()
    except Exception:  # noqa: BLE001
        pass
    x.update(errs=list(dict.fromkeys(errs))[:6], cons=list(dict.fromkeys(cons))[:6], files={k: v for k, v in list(bad.items())[:12] if not re.search(r"/userdata/|/private-artifact|supabase|google|cloudflareinsights", k)})
    res[("phone:" if phone else "") + path] = x


async def crawl(todo, phone, res, held, log):
    from playwright.async_api import async_playwright
    async with async_playwright() as p:
        try:
            br = await p.chromium.launch(channel="chrome", headless=True)
        except Exception:  # noqa: BLE001
            subprocess.run([sys.executable, "-m", "playwright", "install", "chromium", "--with-deps"], check=False)
            br = await p.chromium.launch(headless=True)
        q = asyncio.Queue()
        for t in todo:
            q.put_nowait(t)

        async def worker():
            ctx = await br.new_context(viewport={"width": 390, "height": 844} if phone else {"width": 1440, "height": 900}, user_agent=UA,
                                       is_mobile=phone, has_touch=phone)
            await ctx.add_init_script(held)
            n = 0
            while not q.empty() and time.time() - T0 < LIMIT:
                t = q.get_nowait()
                try:
                    await asyncio.wait_for(visit(ctx, t, phone, res), 110)
                except Exception as e:  # noqa: BLE001
                    res[("phone:" if phone else "") + t] = {"goto": "gave up: " + type(e).__name__}
                n += 1
                if n % 25 == 0:                       # a fresh context keeps the memory down
                    await ctx.close()
                    ctx = await br.new_context(viewport={"width": 390, "height": 844} if phone else {"width": 1440, "height": 900}, user_agent=UA, is_mobile=phone, has_touch=phone)
                    await ctx.add_init_script(held)
            await ctx.close()
        await asyncio.gather(*[worker() for _ in range(7)])
        await br.close()


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 14811 - every page opened")
        try:
            import playwright  # noqa: F401
        except ImportError:
            subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=True)
        cfg = urllib.request.urlopen(urllib.request.Request(BASE + "/auth-config.js", headers={"User-Agent": UA}), timeout=30).read().decode("utf-8", "replace")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", cfg) or [None, "none"])[1]
        held = ("try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, "
                "token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref)
        res, todo = {}, pages()
        asyncio.run(crawl(todo, False, res, held, r.log))
        r.log("desktop: %d of %d pages opened in %d s" % (len(res), len(todo), time.time() - T0))
        ph = [p + ".html" for p in PHONE if (ROOT / (p + ".html")).exists()]
        asyncio.run(crawl(ph, True, res, held, r.log))
        out = ROOT / "aws" / "ops" / "reports" / "14811-page-audit.json.gz"
        out.write_bytes(gzip.compress(json.dumps(res).encode()))
        def n(f):
            return sum(1 for x in res.values() if f(x))
        r.log("pages %d; did not open %d; script errors %d; files missing %d; NaN or undefined %d; still loading %d; short %d; too wide on phone %d" % (
            len(res), n(lambda x: x.get("goto")), n(lambda x: x.get("errs")), n(lambda x: x.get("files")), n(lambda x: x.get("bad")), n(lambda x: x.get("load")),
            n(lambda x: (x.get("len") or 0) < 400), sum(1 for k, x in res.items() if k.startswith("phone:") and (x.get("wide") or 0) > 4)))
        import collections
        for what in ("load", "err", "files"):
            seen = collections.defaultdict(list)
            for k, x in res.items():
                for v in (["%s %s" % (c, u.replace(BASE, "")) for u, c in x["files"].items()] if what == "files" and x.get("files") else x.get(what) or []):
                    seen[re.sub(r"\d+", "#", str(v))[:110]].append(k)
            r.log("## %s: %d kinds" % (what, len(seen)))
            for v, ks in sorted(seen.items(), key=lambda t: -len(t[1]))[:130]:
                r.log("%s %d x %s: %s" % (what, len(ks), v, ", ".join(ks[:3])))
        for k, x in sorted(res.items()):
            if x.get("errs") or x.get("bad"):
                r.log("%s: %s %s" % (k, x.get("errs"), x.get("bad")))
            if x.get("goto") or (x.get("len") or 0) < 400:
                r.log("short or not open %s: %s %s %s" % (k, x.get("goto"), x.get("len"), x.get("head")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
