#!/usr/bin/env python3
"""ops 7568 - lobbying panel 2.0.0 first run and live proof (his "Rebuild it", 2026-12-12).

1. Reads the lobbying bank (data/lobbying-bank/*.json.gz) the backfill workflow wrote: records, completeness.
2. Invokes justhodl-lobbying-intel once (it reads the filings posted since its cursor, then scores).
3. Reads data/lobbying-intel.json back: quarter, counts, top rows, spikes, new entrants, clusters, bills, attribution.
4. Opens lobbying.html and political.html in a real browser: script errors, failed data requests, table rows,
   the official-source text and the stale banner.
Writes data only through the engine's own run; this report and its JSON twin are the op's only other output.
"""
from pathlib import Path
import gzip
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7568_lobbying_first_run_and_proof"
BASE = "https://justhodl.ai"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-lobbying-intel"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0 Safari/537.36 jh-ops-7568"
PROBE = r"""() => {
  const txt = document.body ? document.body.innerText : '';
  const rows = [...document.querySelectorAll('table tbody tr')].filter(r => r.offsetParent !== null && r.innerText.trim()).length;
  return { text: txt.slice(0, 200000), rows, title: document.title };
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
    import boto3
    from botocore.config import Config
    from ops_report import report
    out = {}
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    with report(NAME) as r:
        r.heading("ops 7568 - lobbying panel 2.0.0 first run and live proof")
        r.section("1. the bank")
        keys = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/lobbying-bank/").get("Contents", [])
        for o in sorted(keys, key=lambda o: o["Key"]):
            k = o["Key"]
            if k.endswith(".json.gz"):
                d = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()))
                types = {}
                for x in d["records"]:
                    types[x["t"]] = types.get(x["t"], 0) + 1
                r.log(f"{k}: {len(d['records'])} records of {d.get('count')} filings, complete {d.get('complete')}, "
                      f"next page {d.get('next_page')}, {o['Size']:,} bytes, issue names {len(d.get('issue_names') or {})}, "
                      f"types {sorted(types.items(), key=lambda x: -x[1])[:8]}")
                out.setdefault("bank", {})[k] = {"records": len(d["records"]), "complete": d.get("complete")}
            else:
                r.log(f"{k}: {s3.get_object(Bucket=BUCKET, Key=k)['Body'].read()[:400].decode()}")
        cfg = lam.get_function_configuration(FunctionName=FN)
        r.log(f"function: timeout {cfg['Timeout']} s, memory {cfg['MemorySize']} MB, modified {cfg['LastModified']}")

        r.section("2. engine run")
        t0 = time.time()
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        body = res["Payload"].read().decode("utf-8", "replace")
        import base64
        tail = base64.b64decode(res.get("LogResult") or b"").decode("utf-8", "replace")
        r.log(f"status {res.get('StatusCode')} error {res.get('FunctionError')} in {time.time() - t0:.0f}s: {body[:900]}")
        for line in tail.splitlines()[-25:]:
            if line.strip() and "REPORT" not in line[:7]:
                r.log("  " + line[:300])
        ok_run = not res.get("FunctionError") and '"ok": true' in body
        (r.ok if ok_run else r.fail)("engine run")

        r.section("3. data/lobbying-intel.json")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/lobbying-intel.json")["Body"].read())
        for k in ("version", "generated_at", "source_status", "stale_cache", "lobbying_source", "latest_filing_posted",
                  "windows", "fetch", "n_records_total", "n_public_company_reports", "n_tickers", "n_clusters",
                  "n_spike_alerts", "n_new_lobbyists", "n_bills_tracked", "attribution"):
            r.log(f"{k}: {json.dumps(doc.get(k))[:500]}")
        r.log("top 15 by score:")
        for x in doc.get("all_tickers", [])[:15]:
            r.log(f"  {x['ticker']:6} {x['score']:3} {x['client'][:40]:40} now ${x['recent_amount_usd']:,.0f} avg ${x['baseline_amount_usd']:,.0f} "
                  f"x{x['acceleration_ratio']} new issues {x['new_issues'][:3]} new {x['is_new_entrant']} bills {x['bills_mentioned'][:3]}")
        big = sorted(doc.get("all_tickers", []), key=lambda x: -x["recent_amount_usd"])[:12]
        r.log("largest spenders (match check): " + ", ".join(f"{x['ticker']} {x['client'][:28]} ${x['recent_amount_usd']/1e6:.1f}M" for x in big))
        h = doc.get("highlights") or {}
        r.log("clusters: " + json.dumps([(c["issue"], c["n_tickers"], c["baseline_n_tickers"], c["top_tickers"][:5]) for c in h.get("issue_clusters", [])[:8]])[:900])
        r.log("bills: " + json.dumps([(b["bill"], b["n_tickers"], b["tickers"][:5]) for b in h.get("bills_tracked", [])[:8]])[:700])
        r.log("new entrants: " + json.dumps([(x["ticker"], x["client"][:30], x["recent_amount_usd"]) for x in h.get("new_lobbyists", [])[:10]])[:700])
        out["doc"] = {k: doc.get(k) for k in ("version", "n_tickers", "n_clusters", "n_spike_alerts", "n_new_lobbyists", "windows", "stale_cache")}
        good_doc = (doc.get("version") == "2.0.0" and not doc.get("stale_cache") and len(doc.get("all_tickers", [])) >= 140)
        (r.ok if good_doc else r.fail)(f"output: version {doc.get('version')}, rows {len(doc.get('all_tickers', []))}, stale {doc.get('stale_cache')}")

        r.section("4. pages in a real browser")
        A = load("ops_6846")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for path, marker in (("/lobbying.html", r"lda\.gov|cannot vouch"), ("/political.html", r"[Ll]obbying")):
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs, bad = [], []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:160]))
                page.on("response", lambda resp, bad=bad: bad.append("%s %s" % (resp.status, resp.url.split("?")[0][-90:]))
                        if resp.status >= 400 and (".json" in resp.url or "justhodl" in resp.url) else None)
                page.goto(BASE + path + "?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                page.wait_for_timeout(12000)
                st = page.evaluate(PROBE)
                text = st.pop("text")
                m = re.search(marker, text)
                lines = [ln for ln in text.splitlines() if re.search(r"lda\.gov|vouch|stale|Stale|official|Quiver|2026-Q|generated", ln)][:8]
                real_bad = [b for b in bad if "/userdata/self" not in b and "/private-artifact" not in b]
                ok = (not errs) and (not real_bad) and bool(m) and "Quiver" not in text
                (r.ok if ok else r.fail)(f"{path}: rows {st['rows']}, marker {m.group(0) if m else None}, errors {errs[:4]}, failed {bad[:6]}")
                for ln in lines:
                    r.log("  " + ln[:240])
                out[path] = {"ok": ok, "rows": st["rows"], "errors": errs[:4], "failed": bad[:6]}
                shot = ROOT / "aws" / "ops" / "reports" / "latest" / (NAME + path.replace("/", "_").replace(".html", ".png"))
                try:
                    page.screenshot(path=str(shot), full_page=False)
                except Exception:  # noqa: BLE001
                    pass
                ctx.close()
            browser.close()
        (ROOT / "aws" / "ops" / "reports" / "latest" / (NAME + ".json")).write_text(json.dumps(out, indent=1, default=str))


if __name__ == "__main__":
    main()
