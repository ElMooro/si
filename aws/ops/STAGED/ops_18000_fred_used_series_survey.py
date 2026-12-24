#!/usr/bin/env python3
"""ops 18000 - which FRED series the platform really uses, and which publisher banks are already fresh (read-only).

Khalid, Dec 24 2026 23:41 UTC: "Keep fred and also get those numbers from their main sources directly".
Writes one private list (private bucket prefix fred-direct/survey.json.gz) and a report of series ids and counts. Prints no keys."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import collections
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts" / "direct_sources"))
import boto3
from botocore.config import Config

B = "justhodl-dashboard-live"
s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40))


def get(k):
    try:
        b = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    except Exception:  # noqa: BLE001
        return None


def ls(p, cap=200000):
    out, tok = [], None
    while True:
        kw = {"Bucket": B, "Prefix": p}
        if tok:
            kw["ContinuationToken"] = tok
        r = s3.list_objects_v2(**kw)
        out += r.get("Contents") or []
        tok = r.get("NextContinuationToken")
        if not tok or len(out) >= cap:
            return out


def main():
    from ops_report import report
    import used_ids
    with report("ops_18000_fred_used_series_survey") as r:
        cand = used_ids.scan()
        pages = [o["Key"] for o in ls("data/warm/fred-catalog/series-meta/") if o["Key"].endswith(".json")]
        meta = {}
        with ThreadPoolExecutor(32) as ex:
            for d in ex.map(get, pages):
                for x in (d or {}).get("rows") or []:
                    if x.get("id") in cand:
                        meta[x["id"]] = x
        for sid, t in (get("data/symdir/fred-titles.json") or {}).items():
            if sid in cand and sid not in meta and t.get("title"):
                meta[sid] = {"id": sid, "title": t.get("title"), "units": t.get("units"), "freq": t.get("freq"), "obs_start": t.get("obs_start"), "obs_end": t.get("obs_end"), "popularity": t.get("pop")}
        cache = get("data/fred-cache.json") or {}
        r.section("counts")
        r.log("%d words, %d catalogue pages, %d of them FRED series; cache holds %d" % (len(cand), len(pages), len(meta), len(cache)))
        rows = []
        for sid, m in meta.items():
            c = collections.Counter(x.split(":")[0] for x in cand[sid])
            rows.append((c["engine"] + c["shared"], c["page"], c["script"] + c["config"], sid, m))
        rows.sort(key=lambda x: (-x[0], -x[1], x[3]))
        s3.put_object(Bucket=B, Key="data/warm/fred-direct/_survey.json.gz", Body=gzip.compress(json.dumps(
            {sid: {"meta": m, "where": cand[sid]} for _, _, _, sid, m in rows}).encode()), ContentType="application/gzip")
        r.section("series: id | engines | pages | other | freq | units | sa | first | last | pop | title")
        for e, p, o, sid, m in rows:
            r.lines.append("%s|%d|%d|%d|%s|%s|%s|%s|%s|%s|%s" % (sid, e, p, o, m.get("freq"), str(m.get("units"))[:40], m.get("seasonal_adj"), m.get("obs_start"), m.get("obs_end"), m.get("popularity"), str(m.get("title"))[:90]))
        r.section("watch rows served from FRED")
        fm = (get("data/warm/free-lanes/fred-map.json") or {}).get("map") or {}
        used = collections.Counter(t[0] for v in fm.values() for t in v.get("terms") or [])
        r.log("%d rows, %d series; not Nasdaq: %s" % (len(fm), len(used), " ".join(sorted(k for k in used if not k.startswith("NASDAQ")))))
        r.section("publisher banks")
        for p in ("data/warm/frbddp-full/", "data/warm/usgov/", "data/warm/fiscaldata-full/", "data/warm/dol-full/", "data/warm/nyfed-markets/", "data/warm/treasury/",
                  "data/warm/eia-series/", "data/warm/chicagofed/", "data/warm/philadelphiafed/", "data/warm/regionalfed/", "data/warm/fhfa-hpi/", "data/warm/bls/", "data/warm/bea/"):
            o = ls(p, 5000)
            r.log("%s: %d files, newest %s" % (p, len(o), max([str(x["LastModified"])[:16] for x in o] or ["-"])))
            if p.endswith(("frbddp-full/", "usgov/", "dol-full/", "chicagofed/", "treasury/")) or len(o) < 60:
                r.lines.append("; ".join("%s %dk %s" % (x["Key"][len(p):], x["Size"] // 1000, str(x["LastModified"])[5:16]) for x in o[:140]))
        o = ls("data/warm/bls-full/src/")
        by = collections.defaultdict(lambda: [0, 0, ""])
        for x in o:
            k = x["Key"].split("/")[4]
            by[k][0] += 1
            by[k][1] += x["Size"]
            by[k][2] = max(by[k][2], str(x["LastModified"])[:16])
        r.log("bls-full: " + "; ".join("%s %d files %dMB %s" % (k, v[0], v[1] // 1000000, v[2]) for k, v in sorted(by.items())))
        for sv in ("ln", "ce", "cu", "jt", "wp", "pc", "pr", "ei", "cx", "ci", "la"):
            r.lines.append("%s: " % sv + "; ".join("%s %dk" % (x["Key"].split("/")[-1], x["Size"] // 1000) for x in o if x["Key"].split("/")[4] == sv and ".data." in x["Key"]))
        o = ls("data/warm/census-us/", 30000)
        by = collections.defaultdict(lambda: [0, 0, ""])
        for x in o:
            k = x["Key"].split("/")[3]
            by[k][0] += 1
            by[k][1] += x["Size"]
            by[k][2] = max(by[k][2], str(x["LastModified"])[:16])
        r.log("census-us: " + "; ".join("%s %d %dk %s" % (k, v[0], v[1] // 1000, v[2]) for k, v in sorted(by.items())))
        r.log("lib adapters: " + ", ".join("%s" % k["Key"].split("/")[3] for k in ls("data/library/x/") if k["Key"].endswith("list.json.gz")))


if __name__ == "__main__":
    main()
