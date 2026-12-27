#!/usr/bin/env python3
"""ops 19003 - read only: every yearly change row of the metric vault with the date of its last reading, and what the library (every provider's
series the system already banks) holds for the rows whose FRED series stopped. Reads our own bucket, calls no outside site, changes nothing."""
from datetime import date
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME, BUCKET = "ops_19003_yearly_rows_survey", "justhodl-dashboard-live"
WANT = {  # what the row measures -> (place, words that must all be in the name)
    "CHINA GDP": (r"china|\bchn\b", r"gdp|gross domestic"),
    "JAPAN PRODUCER PRICES": (r"japan|\bjpn\b|boj|estat", r"producer price|goods price|\bppi\b|\bcgpi\b"),
    "CHILE GDP": (r"chile|\bchl\b", r"gdp|gross domestic|imacec"),
    "SWISS INDUSTRY": (r"switzerland|swiss|\bche\b", r"industr|production"),
    "JAPAN EXPORTS": (r"japan|\bjpn\b", r"export"),
    "JAPAN PRICE INDEX": (r"japan|\bjpn\b", r"consumer price|\bcpi\b"),
}


def main():
    import boto3
    from macro_observations import CURATED_YOY
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def doc(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report(NAME) as rep:
        rows = [r for r in doc("data/tradingview.json").get("symbols") or [] if re.search(r"YY$", str(r.get("symbol"))) or "yoy" in str(r.get("unit")).lower() or "yoy" in str(r.get("resolved_via")).lower()]
        print("yearly", len(rows), "curated", len(CURATED_YOY))
        for r in sorted(rows, key=lambda r: (r["symbol"] in CURATED_YOY, r["symbol"])):
            print("v", r["symbol"], "C" if r["symbol"] in CURATED_YOY else "-", r.get("status"), r.get("value"), r.get("observation_date") or r.get("asof"), "|", r.get("source"), "|", r.get("resolved_via"), "|", str(r.get("resolution_note"))[:80])
        lib = doc("data/library/x/search.json.gz")
        lib = lib if isinstance(lib, list) else lib.get("rows") or []
        print("library", len(lib), json.dumps(lib[0])[:300])
        for what, (place, words) in WANT.items():
            hits = []
            for r in lib:
                t = " ".join(str(r[i]) for i in (0, 1, 8, len(r) - 1) if i < len(r)).lower()
                if re.search(place, t) and re.search(words, t):
                    last = str(r[5])
                    if last >= "2026-04":
                        hits.append(r)
            print("##", what, len(hits))
            hits.sort(key=lambda r: (len(str(r[1])), str(r[0])))
            for r in hits[:70]:
                print("  h", json.dumps(r, ensure_ascii=False)[:230])
        rep.kv(yearly=len(rows), library=len(lib))
    print("GREEN")


if __name__ == "__main__":
    main()
