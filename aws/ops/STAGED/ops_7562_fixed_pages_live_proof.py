#!/usr/bin/env python3
"""ops 7562 - read only: live browser proof for the favourite pages fixed in the Dec 12 audit.

Pages: ofr, treasury-noise, accuracy, momentum, institutional-footprint, alpha-atlas, political, chart-pro,
earnings, chart-macro, llm-cost. Each is opened in a real browser; the op records script errors, failed data
requests (4xx/5xx), table rows, "No data" cells and a page-specific marker. Writes only this report and its JSON twin.
"""
from pathlib import Path
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7562_fixed_pages_live_proof"
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0 Safari/537.36 jh-ops-7562"

# page -> (marker regex that must appear in the page text, minimum table rows)
PAGES = {
    "/ofr.html": (r"2026-12-\d\d|Dec(ember)? \d{1,2},? 2026", 0),
    "/treasury-noise.html": (r"2026-12-\d\d|Dec(ember)? \d{1,2},? 2026", 0),
    "/accuracy.html": (r"[Hh]it rate", 10),
    "/momentum.html": (r"Healthcare|Technology|Financ", 20),
    "/institutional-footprint.html": (r"[Aa]nalog", 0),
    "/alpha-atlas.html": (r"[Cc]ensus|fresh|stale", 0),
    "/political.html": (r"[Ll]obbying", 0),
    "/chart-pro.html": (r".", 0),
    "/earnings.html": (r"[Bb]eat", 10),
    "/chart-macro.html": (r".", 0),
    "/llm-cost.html": (r"2026-07-04|July 4, 2026", 0),
}

PROBE = r"""() => {
  const txt = document.body ? document.body.innerText : '';
  const rows = [...document.querySelectorAll('table tbody tr')].filter(r => r.offsetParent !== null && r.innerText.trim()).length;
  const nodata = [...document.querySelectorAll('*')].filter(e => e.children.length === 0 && /^\s*No data\s*$/i.test(e.textContent || '')).map(e => {
    let p = e.parentElement, lab = ''; for (let i = 0; i < 4 && p && !lab; i++) { const h = p.querySelector('h1,h2,h3,h4,.title,.lbl,.label,[class*=title]'); if (h && h.innerText.trim()) lab = h.innerText.trim().slice(0, 60); p = p.parentElement; }
    return lab || '(no label)'; });
  return { text: txt.slice(0, 200000), rows, nodata: nodata.slice(0, 20), n_nodata: nodata.length,
           loading: (txt.match(/Loading/g) || []).length, title: document.title };
}"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    out = {"pages": {}}
    with report(NAME) as r:
        r.heading("ops 7562 - fixed favourite pages, live browser proof")
        A = load("ops_6846")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        n_ok = 0
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for path, (marker, min_rows) in PAGES.items():
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs, bad = [], []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:160]))
                page.on("response", lambda resp, bad=bad: bad.append("%s %s" % (resp.status, resp.url.split("?")[0][-90:]))
                        if resp.status >= 400 and (".json" in resp.url or "justhodl" in resp.url) else None)
                row = {}
                try:
                    page.goto(BASE + path + "?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                    page.wait_for_timeout(12000)
                    st = page.evaluate(PROBE)
                    text = st.pop("text")
                    m = re.search(marker, text)
                    row = dict(st, errors=errs[:6], failed=bad[:8], marker=bool(m), marker_text=m.group(0)[:40] if m else None)
                    if path == "/political.html":
                        row["banner"] = re.findall(r"[^\n]*(?:stale|Stale|live|Live)[^\n]*", text)[:3]
                    if path == "/treasury-noise.html":
                        row["regime"] = re.findall(r"[^\n]*(?:WATCH|CALM|STRESS|regime)[^\n]*", text)[:3]
                    if path == "/earnings.html":
                        row["head"] = re.findall(r"[^\n]*(?:as of|reporters|beat rate)[^\n]*", text, re.I)[:3]
                    if path == "/institutional-footprint.html":
                        row["analog"] = re.findall(r"[^\n]*[Aa]nalog[^\n]*", text)[:3]
                    good = (not errs) and (not bad) and row["marker"] and st["rows"] >= min_rows
                    row["ok"] = good
                    n_ok += good
                except Exception as e:  # noqa: BLE001
                    row = {"ok": False, "exception": str(e)[:200], "errors": errs[:6], "failed": bad[:8]}
                out["pages"][path] = row
                (r.ok if row.get("ok") else r.fail)("%s: rows %s, No data %s %s, marker %s, errors %s, failed %s" % (
                    path, row.get("rows"), row.get("n_nodata"), row.get("nodata", [])[:5], row.get("marker_text"), row.get("errors"), row.get("failed")))
                for k in ("banner", "regime", "head", "analog"):
                    if row.get(k):
                        r.log("  %s: %s" % (k, row[k]))
                ctx.close()
            browser.close()
        r.kv(pages=len(PAGES), green=n_ok)
        (ROOT / "aws" / "ops" / "reports" / "latest" / (NAME + ".json")).write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
