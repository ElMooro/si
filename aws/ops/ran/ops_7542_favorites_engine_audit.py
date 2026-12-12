#!/usr/bin/env python3
"""ops 7542 - read only: health of every engine behind the pages Khalid starred or colour-tagged, and what each page
shows in a real browser.

Khalid, 2026-12-12 02:47 UTC: "Audit the engines at my favorite and see if they need to be updated and imrpoved.
Always i wabt the leaders at the top of tables and sp500 at top in every data sorted out."

His list (ops 7514, the account blob saved 2026-12-11 20:35 UTC): 158 pages. ops_7542_fav_pages.json maps each page to
the /data documents it reads (jh-engine-pages.js map plus the data/*.json names written in the page).

Part 1, per document: S3 age and size, the freshness monitor's verdict (status, SLA, source age, content status),
the writer engine; per engine: Lambda state, reserved concurrency (0 = held), invocations and errors over 72 h.
Part 2, per page in Chromium at 1440 px with a signed-in session: script errors, /data requests that failed, broken
values on screen (NaN, undefined, Infinity, [object Object]), and every table: rows, headers, the first cells, where an
S&P 500 / SPY row sits, and whether the rows look like stocks.
Writes only this report and its JSON twin under aws/ops/reports/latest/.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7542_favorites_engine_audit"
BUCKET = "justhodl-dashboard-live"
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0 Safari/537.36 jh-ops-7542"
PAGES = json.loads((Path(__file__).parent / "ops_7542_fav_pages.json").read_text())

LOOK = r"""() => {
  const txt = (document.body && document.body.innerText) || '';
  const bad = {}; for (const w of ['NaN', 'undefined', 'Infinity', '[object Object]']) { const m = txt.match(new RegExp('(^|[^A-Za-z])' + w.replace(/[\[\]]/g, '\\$&') + '([^A-Za-z]|$)', 'g')); if (m) bad[w] = m.length; }
  const sad = []; for (const re of [/failed to load[^\n]{0,80}/i, /error loading[^\n]{0,80}/i, /no data[^\n]{0,60}/i, /unavailable[^\n]{0,60}/i, /stale[^\n]{0,60}/i, /not (yet )?available[^\n]{0,60}/i]) { const m = txt.match(re); if (m) sad.push(m[0].slice(0, 100)); }
  const spx = /^(S&P ?500|S&P|SPX|\^GSPC|SPY|SP500|\^SPX|US500)\b/i;
  const tick = /^[A-Z][A-Z0-9.\-]{0,6}$/;
  const tables = [];
  document.querySelectorAll('table').forEach((t, i) => {
    if (!t.offsetParent && t.getClientRects().length === 0) return;
    const rows = [...t.querySelectorAll('tbody tr')].filter(r => r.children.length > 1);
    if (rows.length < 3) return;
    const heads = [...t.querySelectorAll('thead th, thead td')].map(h => (h.innerText || '').trim().slice(0, 24)).slice(0, 14);
    const firsts = rows.slice(0, 40).map(r => { const c = [...r.children].map(x => (x.innerText || '').trim().split('\n')[0].slice(0, 40)); return c; });
    let spxAt = -1; firsts.forEach((c, k) => { if (spxAt < 0 && c.slice(0, 2).some(x => spx.test(x))) spxAt = k; });
    const tickers = firsts.filter(c => c.slice(0, 2).some(x => tick.test(x))).length;
    let host = t.closest('section,[id],.card,.panel'); const hid = host ? (host.id || host.className || '').toString().slice(0, 50) : '';
    const title = (() => { let n = t; for (let k = 0; k < 6 && n; k++) { n = n.previousElementSibling || n.parentElement; if (n && /^H[1-4]$/.test(n.tagName)) return n.innerText.trim().slice(0, 60); const h = n && n.querySelector && n.querySelector('h1,h2,h3,h4'); if (h && !h.contains(t)) return h.innerText.trim().slice(0, 60); } return ''; })();
    tables.push({ i, rows: rows.length, heads, first: firsts.slice(0, 3).map(c => c.slice(0, 4)), spxAt, stockish: tickers >= Math.min(3, rows.length), host: hid, title });
  });
  return { title: document.title, len: txt.length, bad, sad, tables };
}"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def doc_writers():
    """document key -> engine name, from the engine manifest the runner just regenerated."""
    out = {}
    try:
        m = json.loads((ROOT / "engine-manifest.json").read_text())
        for e in m.get("engines", []):
            for k in e.get("keys", []) or []:
                out.setdefault(k, e.get("engine"))
    except Exception:  # noqa: BLE001
        pass
    return out


def part1(r, res):
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    fm = {}
    try:
        f = json.loads(s3.get_object(Bucket=BUCKET, Key="data/_freshness-monitor.json")["Body"].read())
        for row in f.get("results", []):
            fm[row.get("key")] = row
        r.log("freshness monitor: %s, generated %s, %s stale of %s" % (f.get("status"), f.get("generated_at"), f.get("n_stale"), f.get("n_keys_tracked")))
    except Exception as e:  # noqa: BLE001
        r.log("freshness monitor not readable: %s" % str(e)[:200])
    writers = doc_writers()
    docs = {}
    for page, m in PAGES.items():
        for d, eng in m.items():
            if d.startswith("__"):
                continue
            docs.setdefault(d, eng or writers.get(d))
    r.section("documents (%d)" % len(docs))
    for d, eng in sorted(docs.items()):
        row = {"engine": eng}
        try:
            h = s3.head_object(Bucket=BUCKET, Key=d)
            row["age_h"] = round((now - h["LastModified"]).total_seconds() / 3600, 1)
            row["bytes"] = h["ContentLength"]
        except Exception as e:  # noqa: BLE001
            row["missing"] = "404" if "404" in str(e) or "Not Found" in str(e) else str(e)[:80]
        f = fm.get(d)
        if f:
            for k in ("status", "max_age_h", "source_age_h", "content_status", "note"):
                if f.get(k) is not None:
                    row["fm_" + k] = f[k]
        res["docs"][d] = row
    engines = sorted({e for e in docs.values() if e})
    r.section("engines (%d)" % len(engines))
    start = now - timedelta(hours=72)
    for e in engines:
        row = {}
        try:
            c = lam.get_function(FunctionName=e)
            cfg = c["Configuration"]
            row["state"] = cfg.get("State")
            row["modified"] = cfg.get("LastModified", "")[:19]
            row["reserved"] = (c.get("Concurrency") or {}).get("ReservedConcurrentExecutions")
            for metric in ("Invocations", "Errors"):
                st = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": e}],
                                              StartTime=start, EndTime=now, Period=259200, Statistics=["Sum"])
                row[metric.lower()] = int(sum(p["Sum"] for p in st.get("Datapoints", [])))
        except Exception as ex:  # noqa: BLE001
            row["error"] = "not a Lambda" if "ResourceNotFound" in str(ex) else str(ex)[:120]
        res["engines"][e] = row
    stale = [d for d, x in res["docs"].items() if x.get("fm_status") not in (None, "FRESH")]
    missing = [d for d, x in res["docs"].items() if x.get("missing")]
    held = [e for e, x in res["engines"].items() if x.get("reserved") == 0]
    erring = [e for e, x in res["engines"].items() if x.get("errors")]
    idle = [e for e, x in res["engines"].items() if x.get("invocations") == 0 and x.get("reserved") != 0]
    r.kv(documents=len(docs), engines=len(engines), not_fresh=len(stale), missing=len(missing), held=len(held), erring=len(erring), not_run_72h=len(idle))
    for d in stale:
        r.log("NOT FRESH %s: %s" % (d, json.dumps(res["docs"][d])))
    for d in missing:
        r.log("MISSING %s (%s)" % (d, res["docs"][d].get("engine")))
    for e in erring:
        r.log("ERRORS %s: %s" % (e, json.dumps(res["engines"][e])))
    for e in held:
        r.log("HELD %s" % e)
    for e in idle:
        r.log("NOT RUN IN 72 H %s: %s" % (e, json.dumps(res["engines"][e])))


def part2(r, res):
    A = load("ops_6846")
    ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
    held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
    sync_playwright = A.ensure_playwright(r.log)
    r.section("pages (%d)" % len(PAGES))
    with sync_playwright() as p:
        browser = A.launch(p, r.log)
        for path in sorted(PAGES):
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs, failed = [], []
            page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:160]))
            page.on("response", lambda resp, failed=failed: failed.append("%d %s" % (resp.status, resp.url.split("?")[0][-90:])) if resp.status >= 400 and "/data/" in resp.url else None)
            row = {}
            try:
                resp = page.goto(BASE + path + "?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                row["http"] = resp.status if resp else None
                page.wait_for_timeout(9000)
                row.update(page.evaluate(LOOK))
            except Exception as e:  # noqa: BLE001
                row["load_error"] = str(e)[:200]
            row["errors"] = errs[:6]
            row["failed"] = sorted(set(failed))[:10]
            res["pages"][path] = row
            r.log("%s http %s, %d tables, errors %d, failed %d, bad %s" % (path, row.get("http"), len(row.get("tables", [])), len(errs), len(set(failed)), row.get("bad")))
            ctx.close()
        browser.close()


def main():
    from ops_report import report
    res = {"generated_at": datetime.now(timezone.utc).isoformat(), "docs": {}, "engines": {}, "pages": {}}
    with report(NAME) as r:
        r.heading("ops 7542 - engines and pages behind his favourites (read only)")
        try:
            part1(r, res)
        except Exception as e:  # noqa: BLE001
            r.fail("part 1 stopped: %s" % str(e)[:300])
        try:
            part2(r, res)
        except Exception as e:  # noqa: BLE001
            r.fail("part 2 stopped: %s" % str(e)[:300])
        out = ROOT / "aws" / "ops" / "reports" / "latest" / (NAME + ".json")
        out.write_text(json.dumps(res, indent=0, default=str))
        r.log("JSON twin: %s (%d bytes)" % (out.name, out.stat().st_size))


if __name__ == "__main__":
    main()
