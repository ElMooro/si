"""ops 15707 - how the Philippine statistics office's tables answer (they came out empty) and INSEE's two big dataflows.  Read only."""
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(HERE, "../../lambdas/justhodl-national-stats/source"))
import ns_core as N  # noqa: E402
from ops_report import report  # noqa: E402

B = "https://openstat.psa.gov.ph/PXWeb/api/v1/en/DB/"
T = ["3K/E1/0063K3E1060.px", "2L/IMT/SUM/0012L4DFTS0.px", "2B/NA/QT/23QNAP/PRD/0982B5BQPQ1.px", "2M/PI/CPI/2018/0012M4ACP22.px"]


def get(u, data=None):
    h = {"User-Agent": "Mozilla/5.0 (compatible; JustHodl personal research; statistics reader)"}
    if data:
        h["Content-Type"] = "application/json"
    try:
        with urllib.request.urlopen(urllib.request.Request(u, data=data, headers=h), timeout=60) as r:
            return r.status, r.read(20_000_000).decode("utf-8-sig", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read(400).decode("utf-8", "replace")
    except Exception as e:
        return type(e).__name__, str(e)[:200]


with report("15707_philippines_format") as r:
    r.heading("ops 15707 Philippines format")
    for t in T:
        st, b = get(B + t)
        r.log("%s: %s %d" % (t, st, len(b)))
        time.sleep(1.2)
        if st != 200:
            r.log("   " + b[:300])
            continue
        m = json.loads(b)
        for v in m["variables"]:
            x = v.get("valueTexts") or v["values"]
            r.log("   %s | %s | time %s | %d: %s ... %s" % (v["code"], v.get("text"), v.get("time"), len(x), x[:6], x[-3:]))
        q, n = N.px_select(m, None, 60000, 40, "PHILIPPINES|Philippines")
        r.log("   asks %d cells: %s" % (n, {c["code"]: len(c["selection"]["values"]) for c in q["query"]}))
        for f in ("json-stat2", "json-stat"):
            q["response"]["format"] = f
            st, b = get(B + t, json.dumps(q).encode())
            r.log("   %s -> %s %d %s" % (f, st, len(b), re.sub(r"\s+", " ", b[:700])))
            if st == 200:
                try:
                    d = json.loads(b)
                    x = d.get("dataset", d)
                    r.log("   value: %s" % str(x.get("value"))[:200])
                    r.log("   series: %d" % len(N.jsonstat(d, title="t")))
                except Exception as e:
                    r.log("   %s %s" % (type(e).__name__, str(e)[:200]))
                break
            time.sleep(1.2)
    I = "https://bdm.insee.fr/series/sdmx/data/"
    for q in ("IPC-2025?detail=nodata", "IPC-2025?detail=serieskeysonly", "IPC-2025?lastNObservations=1", "COM-EXT?detail=nodata", "COM-EXT?lastNObservations=1"):
        st, b = get(I + q)
        n = len(re.findall("<Series ", b))
        r.log("INSEE %s: %s %d bytes %d series" % (q, st, len(b), n))
        if n:
            for m in re.findall("<Series [^>]*>", b)[:: max(1, n // 6)][:6]:
                r.log("   " + m[:700])
            T_ = re.findall('TITLE_EN="([^"]*)"', b)
            r.log("   all items: %s" % [x for x in T_ if re.search("all items|ensemble", x, re.I)][:25])
            r.log("   totals: %s" % [x for x in T_ if re.search("total|ensemble|all products", x, re.I)][:25])
        else:
            r.log("   " + b[:300])
        time.sleep(2.2)
    r.ok("done")
