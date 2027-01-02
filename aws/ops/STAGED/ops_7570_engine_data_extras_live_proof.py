#!/usr/bin/env python3
"""ops 7570 - read only: live browser proof that favourite pages now show the documents added by
config/engine-pages-extra.json in their "Engine data" section (commit 765360ba).

Khalid, 2026-12-12: "make sure all the data in the from the engine is displayed on the page". For each page the op
opens it in a real browser, lists the section's documents, opens every added document and reads its status line,
and records script errors and failed data requests. Writes only this report and its JSON twin.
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
NAME = "ops_7570_engine_data_extras_live_proof"
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0 Safari/537.36 jh-ops-7570"

PROBE = r"""(want) => {
  const host = document.querySelector('[data-jed]');
  if (!host) return {section: false};
  const docs = [...host.querySelectorAll('details.jed-doc')].map(d => d.getAttribute('data-doc'));
  for (const d of host.querySelectorAll('details.jed-doc')) { if (want.includes(d.getAttribute('data-doc'))) d.open = true; }
  return {section: true, docs};
}"""
STATUS = r"""(want) => {
  const out = {};
  for (const d of document.querySelectorAll('[data-jed] details.jed-doc')) {
    const k = d.getAttribute('data-doc'); if (!want.includes(k)) continue;
    const st = d.querySelector('.jed-st'); const tbl = d.querySelectorAll('table tr').length;
    out[k] = {status: st ? st.textContent.trim().slice(0, 120) : null, rows: tbl, text: d.innerText.length};
  }
  return out;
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
    extra = json.loads((ROOT / "config" / "engine-pages-extra.json").read_text())["pages"]
    out = {"pages": {}}
    with report(NAME) as r:
        r.heading("ops 7570 - Engine data extras, live browser proof")
        A = load("ops_6846")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        n_ok = 0
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for page_name, rows in extra.items():
                want = [d for d, _ in rows]
                path = "/" + page_name
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs, bad = [], []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:160]))
                page.on("response", lambda resp, bad=bad: bad.append("%s %s" % (resp.status, resp.url.split("?")[0][-90:]))
                        if resp.status >= 400 and ".json" in resp.url and "/userdata/" not in resp.url and "private-artifact" not in resp.url else None)
                row = {}
                try:
                    page.goto(BASE + path + "?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                    st = {}
                    for _ in range(12):
                        page.wait_for_timeout(2500)
                        st = page.evaluate(PROBE, want)
                        if st.get("section"):
                            break
                    page.wait_for_timeout(8000)
                    docs = page.evaluate(STATUS, want) if st.get("section") else {}
                    missing = [d for d in want if d not in (st.get("docs") or [])]
                    bad_docs = [d for d, v in docs.items() if not v["status"] or re.search(r"could not|fail|error|not loaded", v["status"], re.I)]
                    row = {"section": st.get("section"), "n_docs": len(st.get("docs") or []), "missing": missing, "docs": docs,
                           "bad_docs": bad_docs, "errors": errs[:6], "failed": bad[:8]}
                    row["ok"] = bool(st.get("section")) and not missing and not bad_docs and not errs
                    n_ok += row["ok"]
                except Exception as e:  # noqa: BLE001
                    row = {"ok": False, "exception": str(e)[:200], "errors": errs[:6], "failed": bad[:8]}
                out["pages"][path] = row
                (r.ok if row.get("ok") else r.fail)("%s: section %s, %s docs, missing %s, bad %s, errors %s, failed %s" % (
                    path, row.get("section"), row.get("n_docs"), row.get("missing"), row.get("bad_docs"), row.get("errors"), row.get("failed")))
                for k, v in (row.get("docs") or {}).items():
                    r.log("  %s: %s (table rows %s)" % (k, v["status"], v["rows"]))
                ctx.close()
            browser.close()
        r.kv(pages=len(extra), green=n_ok)
        (ROOT / "aws" / "ops" / "reports" / "latest" / (NAME + ".json")).write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
