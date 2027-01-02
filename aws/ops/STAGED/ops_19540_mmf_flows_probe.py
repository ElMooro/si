"""ops 19540 - read-only look before money market fund flows go to the top of Inflows and outflows (Khalid, 2026-12-30 17:04 UTC: "In this
engine you should also add inflows and outflows in and out of the money market fund").

  1. what the desk's weekly industry feed and the SEC money fund bank hold today, how far back and how fresh;
  2. the flow columns in one N-MFP file of each era (2011, 2014, 2017, 2021, 2024, newest), and the totals they give;
  3. the Fed's series (H.6 weekly and monthly, Z.1 quarterly): units, first and last date;
  4. the page as he sees it, on a laptop and a phone, and the ETF flows tab of Institutional money he could not find;
  5. whether the industry's yearly book (tables 37 to 39) and monthly release open, and what they hold.
Writes nothing, starts nothing. The figures are sealed for the session that asked."""
from collections import Counter, defaultdict
from pathlib import Path
import base64
import csv
import gzip
import importlib.util
import io
import json
import sys
import time
import urllib.parse
import urllib.request
import zipfile

import boto3

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/lambdas/justhodl-sec-datasets/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402
from sealed_report import seal  # noqa: E402
import sec_derive as SD  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEHzCCAoegAwIBAgIUb/WG0E63FzQJpxEI6JIfErE90jQwDQYJKoZIhvcNAQEL
BQAwHzEdMBsGA1UEAwwUb3BzLXNlYWxlZC1tbWYtZmxvd3MwHhcNMjYxMjMwMTcw
NzUyWhcNMjcwMjA4MTcwNzUyWjAfMR0wGwYDVQQDDBRvcHMtc2VhbGVkLW1tZi1m
bG93czCCAaIwDQYJKoZIhvcNAQEBBQADggGPADCCAYoCggGBANK4YsXY3k/6eZ3L
Gvhd9ULcmleM6qBI+9R7jhiqRrxOxFLqKFY3OM8gOL5pCTK0XMHMVuq4RoRVM0uJ
bMNbIzIowXw8WJkjzqYlCyJUo3T71JR4ARm2Zx7OWHadO8OoFmc0sBo9EyiROFEH
enOVCr/xgcdcynW7FS2FXg9Pt0iMacPdO+ux1aOd/SHji8Nxz6R63V7lSSY+1rBx
hF5gc51So7czx13qRvbZZTtfp9tcjTSyvdGuU0qsMkdmsRlDANCt6nhutl4Z8cH/
/O1f2hl7c/GSk9/QR+OID2Dh16GcULQufswQGo5Fhe1wL1qVNbiVmtjYSwB7ZiyE
93YKcCJMid0E0Eo+F/owh8aQlld6j/h+mpkaP4/or7bOQ5EHQt3fOrjgTdyZlPns
fKeSbKmentlaFfAl0rZ9yP+v1V0577dUA1i2X+gFooJCvlrdQn4KEwWrWmms0HJZ
UllFhATUSHUsVYByQ5ooikuyT9oVfdTU7jfiQpuKTJ2IBUY29QIDAQABo1MwUTAd
BgNVHQ4EFgQUMMGWmIChuwegAHkrk6ZCqO9Aqw8wHwYDVR0jBBgwFoAUMMGWmICh
uwegAHkrk6ZCqO9Aqw8wDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOC
AYEAwi5TKqSQETaNNsWtgp5RdTqPJQhFv95M5aIDZ/SZreHoyHKeedtrEQkqVF4i
ydTjQ8hofhqaaXKelqdHZrwQPZjxACjVL+OJp0FhpMLp9k+K1uGzbhPYsTs1uaLt
Yo0BtBfpsv/zt0umwM0ITE8UvlVdrhbJzEaPz0AEKKaKYxg5Dr7u+/LcprfVrnbH
NWsxad8QTwVGQaUnoMyFnHJnCUyPCTOpyjLWtmBg2OhG5msUsKiSKx8VPT7VYJFY
JKJXwl66ghTBjv+XlQoBRk9ObxyC82EXCTkETYeDqFM7O06JR1Ttor+KdIkw48vT
gK+a0YS5Yk2Uny2Qcbzycn/1/zlufZxAYMcMrb0to0v8L/M7q44wW6PmWgwi/zpo
XrpxMwUmC1PwdYlNJRgOqhEeiaPI6uca8Zyy36bTzAL2DTb1jkDZP9DhYOD+OLlA
URGLujBNtu+QmohVvuSqdyEeULF3e1kc9XVDYt2+ZCzVd9JCmLFohNnePao8aWE1
CYEZ
-----END CERTIFICATE-----
"""
_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval
B = "justhodl-dashboard-live"
s3 = boto3.client("s3")
FRED = ["WRMFNS", "WRMFSL", "WIMFNS", "WIMFSL", "RMFNS", "RMFSL", "IMFNS", "IMFSL", "MMMFFAQ027S", "MMMFTAQ027S", "BOGZ1FU634090005Q", "BOGZ1FA634090005Q",
        "BOGZ1FL634090005Q", "BOGZ1FL634090005A", "BOGZ1FU634090005A", "HNOMMFQ027S", "BOGZ1FL153034005Q", "DTB3", "DFF"]


def raw(key):
    return s3.get_object(Bucket=B, Key=key)["Body"].read()


def get(key):
    b = raw(key)
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def web(url):
    for i in range(3):
        try:
            with urllib.request.urlopen(url, timeout=40) as resp:
                return json.loads(resp.read())
        except Exception as e:  # noqa: BLE001
            err = e
            time.sleep(2 * (i + 1))
    raise err


with report("ops_19540_mmf_flows_probe") as r:
    out = {}
    f = get("data/ici-fund-flows.json")
    out["ici"] = {k: f.get(k) for k in ("generated_at", "latest_week", "sources", "money_market_history", "lane")}
    out["ici_combined_tail"] = (f.get("combined_history") or [])[-6:]
    try:
        n = get("data/ici-flows.json")
        out["ici_native"] = {"generated_at": n.get("generated_at"), "mmf": n.get("mmf")}
    except Exception as e:  # noqa: BLE001
        out["ici_native"] = str(e)[:200]
    m = get("data/sec-money-funds.json")
    out["sec_head"] = {k: (v if len(json.dumps(v, default=str)) < 6000 else {"type": type(v).__name__, "len": len(v)}) for k, v in m.items()}
    out["sec_hist"] = m.get("history")
    out["sec_flows"] = (m.get("newest") or m.get("month_doc") or m).get("flows") if isinstance(m, dict) else None
    man = get("data/warm/sec-datasets/manifest.json")
    files = man["sets"]["nmfp"]["files"]
    out["nmfp_files"] = {k: {"bytes": v.get("bytes") or v.get("size"), "month": (v.get("derived") or {}).get("month"), "key": v.get("key"), "fields": sorted(v)} for k, v in files.items()}
    r.kv(nmfp_files=len(files), read=sum(1 for v in files.values() if v.get("derived")))
    names = sorted(k for k in files if "#" not in k)
    pick, eras = [], ["2011", "2014", "2017", "2021", "202405", "202407"]
    for e in eras:
        c = [k for k in names if e in k]
        if c:
            pick.append(c[len(c) // 2])
    pick += names[:1] + names[-2:]
    out["samples"] = {}
    for name in dict.fromkeys(pick):
        try:
            z = zipfile.ZipFile(io.BytesIO(raw(files[name].get("key") or "sec-datasets/raw/nmfp/" + name)))
            doc = {"members": {i.filename: i.file_size for i in z.infolist()}, "heads": {}}
            for i in z.infolist():
                if i.filename.lower().endswith((".tsv", ".txt")):
                    head = z.open(i).readline().decode("utf-8", "replace").strip()
                    if any(w in i.filename.upper() for w in ("CLASS", "SERIES", "SUBMISSION", "FLOW", "MASTER")):
                        doc["heads"][i.filename] = head
            for i in z.infolist():
                if "CLASSLEVEL" in i.filename.upper():
                    rows = csv.DictReader(io.TextIOWrapper(z.open(i), "utf-8", "replace"), delimiter="\t", quoting=csv.QUOTE_NONE)
                    tot, filled, ex = Counter(), Counter(), []
                    for row in rows:
                        filled["rows"] += 1
                        if len(ex) < 2:
                            ex.append(row)
                        for k, v in row.items():
                            if k and any(w in k.upper() for w in ("GROSS", "FLOW", "NETASSET")):
                                x = SD.fnum(v)
                                if x is not None:
                                    tot[k] += x
                                    filled[k] += 1
                    doc["class"] = {"sum": dict(tot), "filled": dict(filled), "examples": ex}
                if "SERIESLEVEL" in i.filename.upper():
                    rows = csv.DictReader(io.TextIOWrapper(z.open(i), "utf-8", "replace"), delimiter="\t", quoting=csv.QUOTE_NONE)
                    cat, ret, fee, n = Counter(), Counter(), Counter(), 0.0
                    for row in rows:
                        cat[row.get("MONEYMARKETFUNDCATEGORY") or row.get("INVESTMENTTYPE") or "?"] += 1
                        ret[str(row.get("FUNDRETAILMONEYMARKETFLAG")) + "/" + str(row.get("FUNDEXEMPTRETAILFLAG"))] += 1
                        fee[row.get("FEEDERFUNDFLAG") or "?"] += 1
                        n += SD.fnum(row.get("NETASSETOFSERIES")) or 0
                    doc["series"] = {"cat": dict(cat), "retail": dict(ret), "feeder": dict(fee), "net": n}
                if "SUBMISSION" in i.filename.upper():
                    rows = csv.DictReader(io.TextIOWrapper(z.open(i), "utf-8", "replace"), delimiter="\t", quoting=csv.QUOTE_NONE)
                    c, t = Counter(), Counter()
                    for row in rows:
                        c[row.get("REPORTDATE") or "?"] += 1
                        t[row.get("SUBMISSIONTYPE") or "?"] += 1
                    doc["dates"], doc["types"] = dict(c), dict(t)
            out["samples"][name] = doc
        except Exception as e:  # noqa: BLE001
            out["samples"][name] = {"error": str(e)[:300]}
    r.kv(samples=len(out["samples"]))
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"].strip()
    base = "https://api.stlouisfed.org/fred/"
    out["fred"] = {}
    for sid in FRED:
        try:
            q = {"series_id": sid, "api_key": key, "file_type": "json"}
            s = web(base + "series?" + urllib.parse.urlencode(q))["seriess"][0]
            o = [(x["date"], x["value"]) for x in web(base + "series/observations?" + urllib.parse.urlencode(q))["observations"] if x["value"] != "."]
            out["fred"][sid] = {"title": s["title"], "freq": s["frequency"], "units": s["units"], "sa": s["seasonal_adjustment_short"], "updated": s["last_updated"], "n": len(o), "obs": o if len(o) < 3300 else o[-60:]}
        except Exception as e:  # noqa: BLE001
            out["fred"][sid] = {"error": type(e).__name__}
        time.sleep(0.5)
    r.kv(fred=sum(1 for v in out["fred"].values() if "obs" in v))
    out["book"] = {}
    for t in (37, 38, 39):
        try:
            with urllib.request.urlopen("https://icifactbook.org/xls/26-fb-table-%d.xlsx" % t, timeout=40) as resp:
                out["book"][t] = base64.b64encode(resp.read()).decode()
        except Exception as e:  # noqa: BLE001
            out["book"][t] = "ERR " + str(e)[:80]
    r.kv(book=sum(1 for v in out["book"].values() if not v.startswith("ERR")))
    for k in ("data/etf-universe.json", "data/etf-bank.json", "data/etf-assets.json"):
        try:
            h = s3.head_object(Bucket=B, Key=k)
            d = get(k)
            out[k] = {"written": str(h["LastModified"]), "top": {a: (b if len(json.dumps(b, default=str)) < 700 else {"type": type(b).__name__, "len": len(b)}) for a, b in d.items()}}
        except Exception as e:  # noqa: BLE001
            out[k] = str(e)[:120]
    shots = {}
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, w, h in (("laptop", 1240, 760), ("phone", 390, 844)):
            kw = {"viewport": {"width": w, "height": h}}
            if w < 640:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            page.goto("https://justhodl.ai/inflows-outflows.html?n=%d" % time.time(), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(22000)
            shots[name] = page.screenshot(type="jpeg", quality=60)
            shots[name + "-full"] = page.screenshot(type="jpeg", quality=45, full_page=True)
            out[name] = safe_eval(page, """() => ({h: document.documentElement.scrollHeight, body: (b => b && [b.scrollHeight, b.clientHeight])(document.getElementById('macro-body')),
              kids: [...document.body.children].map(e => [e.tagName, e.id, String(e.className).slice(0,50), Math.round(e.getBoundingClientRect().top + scrollY), e.offsetHeight]),
              main: [...document.querySelector('main').children].map(e => [e.tagName, e.id, String(e.className).slice(0,50), Math.round(e.getBoundingClientRect().top + scrollY), e.offsetHeight]),
              cats: [...document.querySelectorAll('#macro-body .macro-cat, #macro-body [data-category-uid]')].slice(0,40).map(e => [e.textContent.trim().slice(0,60), Math.round(e.getBoundingClientRect().top)])})""")
            out[name + "_errors"] = errs[:5]
            if w > 640:
                b = page.query_selector(".jhf-bar button[data-part='ici-flows']")
                if b:
                    b.click()
                    page.wait_for_timeout(9000)
                    el = page.query_selector("#part-ici-flows")
                    out["part_text"] = el.inner_text()[:6000] if el else None
                    if el:
                        shots["part"] = el.screenshot(type="jpeg", quality=55)
            page.goto("https://justhodl.ai/institutional-money.html?tab=flows", wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(12000)
            shots[name + "-etf"] = page.screenshot(type="jpeg", quality=60)
            out[name + "_etf"] = safe_eval(page, "() => ({url: location.href, tab: (document.querySelector('.im-tab.on')||{}).textContent, text: (document.querySelector('.im-body')||document.body).innerText.slice(0,5000)})")
            ctx.close()
        ctx = br.new_context(viewport={"width": 1366, "height": 900}, locale="en-US")
        page = ctx.new_page()
        out["trends"] = {}
        for t in ("11_26", "10_26", "12_16", "12_06", "12_99"):
            try:
                resp = page.goto("https://www.ici.org/research/stats/trends_" + t, wait_until="domcontentloaded", timeout=60000)
                page.wait_for_timeout(2500)
                out["trends"][t] = {"status": resp.status if resp else None, "url": page.url, "text": page.evaluate("() => (document.querySelector('main')||document.body).innerText").strip()[:7000]}
            except Exception as e:  # noqa: BLE001
                out["trends"][t] = str(e)[:120]
        ctx.close()
        br.close()
    sealed = seal(json.dumps({"out": out, "shots": {k: base64.b64encode(v).decode() for k, v in shots.items()}}, default=str), CERT)
    r.lines.append("<!-- SEALED")
    r.lines.append(sealed)
    r.lines.append("SEALED-END -->")
    r.ok("read")
