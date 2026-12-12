#!/usr/bin/env python3
"""ops 7579 - run justhodl-ecb-history once more (survey of forecasters and full HICP history now admitted), then
open ecb.html and data.html in a real browser and check what they show.

Khalid, 2026-12-12: "On my favorites: Improve what needs to be improved ... make sure all the data in the from the
engine is displayed on the page". Checks: ECB page growth/inflation/production tiles read current 2026 data, the
history chart opens for core inflation, retail and spreads; data page summary reads the live catalog; no script errors.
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
NAME = "ops_7579_ecb_and_data_pages_proof"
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



ECB_JS = r"""() => { const t = id => (document.getElementById(id)||{}).innerText||''; return {
  body: document.body.innerText.slice(0, 200000), prod: t('prodgrid'), ip: t('ipyoygrid') }; }"""


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7579 - ECB history rerun and page proof")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=660, retries={"max_attempts": 0}))
        out = lam.invoke(FunctionName="justhodl-ecb-history", InvocationType="RequestResponse")
        r.log("invoke: %s" % out["Payload"].read().decode()[:300])
        s3 = boto3.client("s3", region_name="us-east-1")
        man = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/ecb-hist/_manifest.json")["Body"].read())
        rows = {x["id"]: x for x in man["series"]}
        r.kv(fresh=man["quality"].get("fresh_series"), total=man["quality"].get("total_series"), errors=json.dumps(man.get("errors"))[:200])
        for sid in ("spf_longterm", "hicp_services", "hicp_energy", "hicp_headline", "gdp_yoy", "retail_turnover", "indprod_total_yoy", "excess_liquidity"):
            x = rows.get(sid, {})
            r.log("%-18s %s %s %s first %s" % (sid, x.get("quality", {}).get("status"), x.get("latest_date"), x.get("last_observed_value"), x.get("first_date")))
        for x in man["series"]:
            if x.get("quality", {}).get("status") != "fresh":
                r.log("not fresh: %s %s %s" % (x["id"], x.get("quality", {}).get("status"), x.get("latest_date")))
        (r.ok if rows.get("spf_longterm", {}).get("quality", {}).get("status") == "fresh" else r.fail)("survey of forecasters series")
        A = load("ops_6846")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for path in ("/ecb.html", "/data.html"):
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs, bad = [], []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:160]))
                page.on("response", lambda resp, bad=bad: bad.append("%s %s" % (resp.status, resp.url.split("?")[0][-90:]))
                        if resp.status >= 400 and ".json" in resp.url and "/userdata/" not in resp.url and "private-artifact" not in resp.url else None)
                page.goto(BASE + path + "?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                page.wait_for_timeout(15000)
                if path == "/ecb.html":
                    st = page.evaluate(ECB_JS)
                    r.log("prodgrid: %s" % re.sub(r"\s+", " ", st["prod"])[:400])
                    r.log("ipyoygrid: %s" % re.sub(r"\s+", " ", st["ip"])[:400])
                    m = re.search(r"Retail Turnover[^\n]*\n?[^\n]*", st["body"])
                    r.log("retail tile: %s" % (m.group(0)[:120] if m else "missing"))
                    m = re.search(r"GDP[^\n]*\n?[^\n]*", st["body"])
                    r.log("gdp text: %s" % (m.group(0)[:120] if m else "missing"))
                    for sid in ("hicp_core", "retail_turnover", "it_de_10y_bp", "spf_longterm"):
                        page.evaluate("id => openModal(id)", sid)
                        page.wait_for_timeout(4000)
                        txt = page.evaluate("() => (document.querySelector('#modal .modal-card')||{}).innerText||''")
                        r.log("modal %s: %s" % (sid, re.sub(r"\s+", " ", txt)[:220]))
                        ok = bool(re.search(r"2026", txt)) and not re.search(r"could not|failed|no history", txt, re.I)
                        (r.ok if ok else r.fail)("modal %s shows 2026 data" % sid)
                        page.evaluate("() => closeModal()")
                    stale = bool(re.search(r"\b2025-(09|10|11|12)\b", st["prod"] + st["ip"]))
                    (r.ok if not stale else r.fail)("production tiles not stuck at late 2025")
                else:
                    roll = page.evaluate("() => (document.getElementById('roll')||{}).innerText||''")
                    r.log("roll: %s" % re.sub(r"\s+", " ", roll)[:300])
                    (r.ok if "freshest" in roll and "import alerts now" in roll else r.fail)("data page summary reads live catalog")
                (r.ok if not errs else r.fail)("%s script errors %s, failed %s" % (path, errs[:4], bad[:6]))
                ctx.close()
            browser.close()


if __name__ == "__main__":
    main()
