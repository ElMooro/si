#!/usr/bin/env python3
"""ops 16413 - what Taiwan's curve can be built from, and which government yields in his lists are still blank (read only).
  Central bank of Taiwan open data (Open Government Data License): every Treasury auction; the 10-year's monthly average.
  Then the blank yield rows, as the last daily read of the lists has them, with what each bank holds."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import re
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
A = "https://www.cbc.gov.tw/public/data/OpenData/" + urllib.parse.quote("國庫局/債券科/Bond-Auction-Results.csv")


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")

    def load(k):
        try:
            b = s3.get_object(Bucket=B, Key=k)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except Exception as e:
            return {"_": type(e).__name__}
    with report("ops_16413_taiwan_inputs") as r:
        raw = urllib.request.urlopen(urllib.request.Request(A, headers={"User-Agent": "Mozilla/5.0 (compatible; data reader)"}), timeout=60).read()
        try:
            t = raw.decode("utf-8-sig")
        except UnicodeDecodeError:
            t = raw.decode("cp950")
        q = [x.split(",") for x in t.splitlines()[1:] if x.strip()]
        r.log("auctions (issue date, years, average yield, low, high, name): " + " ".join("%s/%s/%s/%s/%s/%s" % (x[1], x[2], x[-1], x[-4], x[-3], x[0]) for x in q))
        d = load("data/warm/natstats/ns-taiwan/series.json.gz")
        for x in d.get("series") or []:
            if x["id"] == "EG43M01.20":
                r.log("10Y secondary: " + " ".join("%s:%s" % (a[0][:7], a[1]) for a in x["obs"]))
            elif x["id"].startswith(("EG41", "EG43", "EG3", "EG4")):
                r.log("%s %s | %s | %d %s..%s" % (x["id"], x.get("title") or x.get("name"), x.get("freq"), len(x["obs"]), x["obs"][0], x["obs"][-1]))
        for t in ("2y", "5y", "10y", "20y", "30y"):
            x = load("data/warm/official-yields/tw-%s-tv.json" % t)
            r.log("tw-%s-tv %s: %s" % (t, [k for k in x if k not in ("observations", "points")], [(o.get("date"), o.get("value")) for o in x.get("observations") or x.get("points") or []]))
            r.log(json.dumps({k: v for k, v in x.items() if k not in ("observations", "points")}, ensure_ascii=False)[:500])
        idx = load("data/watch-barometers.json")
        ids = [x["id"] for x in idx.get("lists") or idx.get("index") or []]
        r.log("lists keys %s n=%d day=%s" % (list(idx)[:14], len(ids), idx.get("day")))
        blank, rows = {}, 0
        with ThreadPoolExecutor(24) as ex:
            for i, z in zip(ids, ex.map(lambda i: load("data/watch-barometers/l/%s.json" % i), ids)):
                rows += z.get("rows_n") or 0
                for b in z.get("blank") or []:
                    blank.setdefault(b, []).append(i)
        yl = sorted(b for b in blank if re.search(r"TVC:[A-Z]{2}\d\d(M?Y)", b))
        r.log("blank ids in all: %d; with a government yield: %d\n%s" % (len(blank), len(yl), "\n".join("%s [%d lists]" % (b, len(blank[b])) for b in yl)))
        w = load("data/world-curves.json")
        r.log("late: %s\nnotes: %s\nsources: %s" % (json.dumps(w.get("late"))[:900], json.dumps(w.get("notes"))[:900], json.dumps(w.get("sources"), ensure_ascii=False)[:1500]))
        r.log("taiwan now: %s" % json.dumps([c for c in w.get("curves") or [] if c.get("cc") == "TW"]))


main()
