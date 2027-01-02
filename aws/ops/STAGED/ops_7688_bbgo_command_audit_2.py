#!/usr/bin/env python3
"""ops 7688 - re-runnable, after the chart price pause: re-runnable, read-only: does every Bloomberg-style <GO> command open a page with data and charts?

Khalid, 2026-12-13: "make sure all bloomberg commands have engine and charts and data behind them so when i click them
they open."

For each command in jh-chart-bbgo.js that opens a page (ws= workspace or href=), load that page in a real browser
and record: what it shows (text, charts, tables), messages that say data is missing, failed data requests and script
errors. Records findings and ends green; exits 1 only when the probe itself can't run.
"""
from pathlib import Path
import importlib.util
import base64
import json
import re
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7688_bbgo_command_audit_2"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = r"""() => { const n = s => document.querySelectorAll(s).length;
  const vis = el => { const r = el.getBoundingClientRect(); return r.width > 40 && r.height > 30; };
  const charts = [...document.querySelectorAll('canvas')].filter(vis).length + [...document.querySelectorAll('svg')].filter(s => vis(s) && s.querySelectorAll('path,rect,circle,polyline,line').length > 12).length;
  const t = (document.body ? document.body.innerText : '');
  const bad = (t.match(/(no data|not available|unavailable|failed to load|could not load|couldn.t load|error loading|data missing|not found|stale|offline|try again later|404)/ig) || []).slice(0, 6);
  const loading = (t.match(/loading[^\n]{0,40}/ig) || []).slice(0, 4);
  return { text: t.length, charts: charts, rows: n('table tbody tr'), bad: bad, loading: loading, title: document.title.slice(0, 90),
    nan: /NaN|undefined|\[object Object\]/.test(t), head: t.replace(/\s+/g, ' ').slice(0, 220) }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def commands():
    js = r"""global.window={};global.document={addEventListener(){},querySelector(){return null},getElementById(){return null},readyState:'loading'};
require(process.argv[1]);process.stdout.write(JSON.stringify({cat:window.jhBbGo.catalog(),re:window.jhBbGo.reroute||{}}));"""
    got = json.loads(subprocess.check_output(["node", "-e", js, str(ROOT / "jh-chart-bbgo.js")]))
    cat, rer = got["cat"], got["re"]
    rail = (ROOT / "jh-chart-tvrail.js").read_text()
    meta = dict(re.findall(r'^\s*"?([a-z0-9]+)"?:\s*\["[^"]*",\s*"([^"]+)"\]', rail, re.M))
    out = []
    for f in cat:
        if f.get("ws"):
            out.append((f["id"], f["n"], "ws " + f["ws"], (rer.get(f["ws"]) or [meta.get(f["ws"], "/alerts.html (fallback)")])[0]))
        elif f.get("href"):
            out.append((f["id"], f["n"], "href", f["href"]))
        else:
            out.append((f["id"], f["n"], ",".join(k + "=" + str(v) for k, v in f.items() if k not in ("id", "n", "g")) or "special", None))
    return out


def main():
    from ops_report import report
    A = load("ops_6846")
    with report(NAME) as r:
        r.heading("ops 7688 - re-runnable, after the chart price pause: every Bloomberg-style command: what it opens and whether that page has data")
        try:
            cmds = commands()
        except Exception as e:  # noqa: BLE001
            r.fail("could not read the command list: %s" % e)
            sys.exit(1)
        pages = sorted({c[3] for c in cmds if c[3]})
        r.kv(commands=len(cmds), pages=len(pages))
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        found, shots = {}, {}
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for href in pages:
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs, failed = [], []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:140]))

                def on_resp(resp, failed=failed):
                    u = resp.url
                    if resp.status >= 400 and ("/data/" in u or "proxy" in u or u.split("?")[0].endswith(".json") or "workers.dev" in u or "/api/" in u):
                        failed.append("%s %s" % (resp.status, u.split("?")[0][-90:]))
                page.on("response", on_resp)
                x = {}
                try:
                    page.goto(BASE + href.replace(" (fallback)", ""), wait_until="domcontentloaded", timeout=60000)
                    for _ in range(30):
                        page.wait_for_timeout(1000)
                        try:
                            x = page.evaluate(LOOK)
                        except Exception:  # noqa: BLE001
                            continue
                        if x.get("charts") and x.get("rows") and not [l for l in x.get("loading") or [] if "full history" in l]:
                            break
                    page.wait_for_timeout(1500)
                    x = page.evaluate(LOOK)
                except Exception as e:  # noqa: BLE001
                    x = {"fail": str(e)[:160]}
                x["errs"], x["failed"] = errs[:4], sorted(set(failed))[:6]
                if not x.get("fail") and (not x.get("charts") or not x.get("rows")):
                    try:
                        shots[href] = page.screenshot(type="jpeg", quality=45)
                    except Exception:  # noqa: BLE001
                        pass
                found[href] = x
                ctx.close()
            browser.close()
        r.section("by page")
        weak = []
        for href in pages:
            x = found[href]
            grade = "OK"
            if x.get("fail") or x.get("text", 0) < 400:
                grade = "EMPTY"
            elif not x.get("charts") and not x.get("rows"):
                grade = "NO CHART/TABLE"
            elif x.get("failed") or x.get("errs") or x.get("bad"):
                grade = "CHECK"
            if grade != "OK":
                weak.append(href)
            r.log("[%s] %s | %s | text %s charts %s rows %s | bad %s | loading %s | failed %s | errs %s | nan %s" % (
                grade, href, x.get("title"), x.get("text"), x.get("charts"), x.get("rows"), x.get("bad"), x.get("loading"), x.get("failed"), x.get("errs"), x.get("nan")))
            r.log("      " + str(x.get("head") or x.get("fail") or ""))
        r.section("by command")
        for c in cmds:
            r.log("%-7s %-30s %-18s %s%s" % (c[0], c[1][:30], c[2], c[3] or "(on the chart)", "   <-- weak" if c[3] in weak else ""))
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (re.sub(r"[^a-z0-9]+", "-", k.lower()).strip("-"), len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.ok("checked %s pages; %s need a look: %s" % (len(pages), len(weak), weak))


if __name__ == "__main__":
    main()
