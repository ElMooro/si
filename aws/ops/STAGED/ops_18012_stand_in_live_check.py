#!/usr/bin/env python3
"""ops 18012 - the publishers' numbers beside FRED, live (Khalid Dec 24 23:41 UTC: "Keep fred and also get those numbers from
their main sources directly"). Read-only.

  1. every engine that asks FRED carries the stand-in in its deployed package
  2. FRED cut off on purpose, here only: the same questions the engines ask, answered from the publishers, against FRED's answers
  3. numbers the publisher has and FRED does not yet: what an engine would read before and after, and which engines read them
Prints no keys."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import io
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "scripts/direct_sources"):
    sys.path.insert(0, str(ROOT / p))
NAME = "ops_18012_stand_in_live_check"
API = "https://api.stlouisfed.org/fred/series/observations?series_id=%s&api_key=%s&file_type=json"
CORE = "DGS10 DGS2 DFF SOFR WALCL WRESBAL WTREGEN RRPONTSYD CPIAUCSL PAYEMS UNRATE GDP GDPC1 M2SL INDPRO RSAFS HOUST PERMIT ICSA NFCI MORTGAGE30US DTWEXBGS UMCSENT PCEPILFE T10Y2Y T10YIE DFII10 DCOILWTICO JTSJOL TOTBKCR".split()


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import install_stand_in as I
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:3000])
            if not ok:
                fails.append(text)
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(max_pool_connections=16, retries={"max_attempts": 8, "mode": "adaptive"}))
        want = [e for e in I.engines() if "direct_stand_in" in (ROOT / "aws/lambdas" / e / "source/lambda_function.py").read_text(encoding="utf-8", errors="replace")]

        def look(e):
            for _ in range(3):
                try:
                    g = lam.get_function(FunctionName=e)
                    z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
                    src = z.read("lambda_function.py").decode("utf-8", "replace")
                    return e, "direct_stand_in.py" in z.namelist() and "import direct_stand_in" in src, g["Configuration"].get("State")
                except Exception as x:  # noqa: BLE001
                    err = type(x).__name__
                    if "NotFound" in err:
                        return e, None, err
                    time.sleep(2)
            return e, None, err
        with ThreadPoolExecutor(12) as ex:
            got = list(ex.map(look, want))
        bad = [(e, s) for e, ok, s in got if ok is False]
        r.log("not running on AWS (retired or never put there): %s" % [e for e, ok, _ in got if ok is None])
        check(not bad, "%d of %d engines carry the publishers' stand-in; without it: %s" % (sum(1 for g in got if g[1]), len(got), bad))

        key = os.environ.get("FRED_API_KEY") or boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]
        real = urllib.request.urlopen
        import direct_stand_in as D

        def ask(url):
            with real(url, timeout=60) as x:
                return x.read()
        r.section("FRED cut off on purpose: series | FRED readings | publisher readings | days that differ | newest day of each")
        off = lambda *a, **k: (_ for _ in ()).throw(urllib.error.HTTPError(a[0] if isinstance(a[0], str) else "", 503, "cut off for the test", {}, None))
        same = n = 0
        for sid in CORE:
            q = "&observation_start=1996-01-01"
            try:
                f = {o["date"]: o["value"] for o in json.loads(ask(API % (sid, key) + q))["observations"] if o["value"] != "."}
            except Exception as x:  # noqa: BLE001
                r.warn("%s: FRED %s" % (sid, type(x).__name__))
                continue
            D._real = off
            try:
                d = {o["date"]: o["value"] for o in json.loads(urllib.request.urlopen(API % (sid, "x") + q).read())["observations"]}
            except Exception as x:  # noqa: BLE001
                d = {}
                r.lines.append("- %s: no stand-in (%s)" % (sid, type(x).__name__))
            finally:
                D._real = real
            n += 1
            diff = [k for k in f if k in d and abs(float(f[k]) - float(d[k])) > max(1e-6 * abs(float(f[k])), 0.0051 if sid in ("T10YIE",) else 1e-9)]
            miss = [k for k in f if k not in d]
            same += bool(d) and len(diff) <= 0.02 * len(f) and len(miss) <= 0.02 * len(f)
            r.lines.append("%s | %d | %d | %d %s | %s %s | FRED only %d %s" % (sid, len(f), len(d), len(diff), diff[-3:], max(f), max(d) if d else "-", len(miss), miss[-3:]))
            time.sleep(0.6)
        check(same >= n - 2, "%d of %d core series read the same with FRED cut off" % (same, n))

        r.section("newer at the publisher: series | an engine's newest reading before | after | engines that read it")
        code = {e: (ROOT / "aws/lambdas" / e / "source").rglob("*.py") for e in want}
        code = {e: "\n".join(p.read_text(encoding="utf-8", errors="replace") for p in ps) for e, ps in code.items()}
        late = D.late()
        for sid in sorted(late):
            use = [e for e, t in code.items() if re.search(r"\b%s\b" % re.escape(sid), t)]
            if not use:
                continue
            q = "&sort_order=desc&limit=3"
            try:
                f = [o for o in json.loads(ask(API % (sid, key) + q))["observations"] if o["value"] != "."][0]
                d = [o for o in json.loads(urllib.request.urlopen(API % (sid, key) + q, timeout=60).read())["observations"] if o["value"] != "."][0]
                r.lines.append("%s | %s %s | %s %s | %d: %s" % (sid, f["date"], f["value"], d["date"], d["value"], len(use), ", ".join(use[:8])))
            except Exception as x:  # noqa: BLE001
                r.lines.append("%s | %s" % (sid, type(x).__name__))
            time.sleep(0.6)
        r.log("%d series are newer at their publisher right now" % len(late))
        r.section("the charts: series | newest reading they draw | FRED's newest | where the chart says it comes from")
        web = lambda u: ask(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/128 Safari/537.36"}))
        doc = json.loads(web("https://justhodl-data-proxy.raafouis.workers.dev/data/direct-late.json"))["series"]
        live = json.loads(web("https://justhodl-data-proxy.raafouis.workers.dev/data/direct-sources.json"))
        (ROOT / "aws/ops/reports/latest/ops_18012_live_days.md").write_text("".join("%s|%s|%s|%s\n" % (x["id"], x["first"], x["last"], x["fred_last"]) for x in live["series"]))
        drawn = 0
        for sid in ("UMCSENT", "MICH", "IRLTLT01EZM156N", "DGS10"):
            try:
                d = json.loads(web("https://justhodl-data-proxy.raafouis.workers.dev/series?id=" + urllib.parse.quote("fred:" + sid) + "&nocache=1"))
                rows = d.get("rows") or d.get("observations") or d.get("data") or []
                last = rows[-1]
                r.lines.append("%s | %s | %s | %s" % (sid, last, (doc.get(sid) or {}).get("after"), d.get("source")))
                drawn += sid in doc and str(last[0] if isinstance(last, list) else last.get("date"))[:10] > doc[sid]["after"]
            except Exception as x:  # noqa: BLE001
                r.lines.append("%s | %s %s" % (sid, type(x).__name__, str(x)[:80]))
        check(drawn >= 1, "%d of the charts tried draw a reading FRED does not have yet" % drawn)
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
