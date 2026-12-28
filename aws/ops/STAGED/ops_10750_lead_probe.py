"""ops 10750 (watchlist task, read only; second read of ops 10749 part A with the service's own answer shape): the free leads that need one reader each. Part A reads candidate series through
JustHodl's own series service (ECB, Bank of England, Eurostat routes) and prints the last readings; part B searches the
national-stats banks for each missing row's measure by country and words, so a row can be held against TradingView's value
and wired only when equal. Nothing is written."""
import gzip
import json
import pathlib
import re
import sys
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
B = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
IDS = json.loads((ROOT / "aws/ops/STAGED/ops_10750_ids.json").read_text())


def doc(s3, k):
    b = s3.get_object(Bucket=B, Key=k)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def series(sid):
    import jh_pass
    u = PROXY + "/series?id=" + urllib.parse.quote(sid, safe=":")
    h = {"User-Agent": "JustHodl watchlist probe"}
    h.update(jh_pass.headers(u))
    try:
        d = json.loads(urllib.request.urlopen(urllib.request.Request(u, headers=h), timeout=60).read())
    except Exception as e:  # noqa: BLE001
        return "ERR %s" % repr(e)[:120]
    if isinstance(d.get("obs") or d.get("observations"), list) or "last" in d:
        o = d.get("obs") or d.get("observations") or []
        return "n=%d first=%s last=%s tail=%s keys=%s" % (len(o), d.get("first"), d.get("last"), o[-3:], sorted(d.keys()))
    pts = d.get("points") or d.get("data") or d.get("observations") or d.get("series") or []
    if isinstance(pts, dict):
        pts = pts.get("points") or pts.get("data") or []
    tail = []
    for p in pts[-3:]:
        if isinstance(p, dict):
            tail.append([p.get("date") or p.get("t") or p.get("time"), p.get("value") if "value" in p else p.get("v")])
        else:
            tail.append(p)
    return "n=%d first=%s tail=%s keys=%s" % (len(pts), (pts[0] if pts else None) if not isinstance(pts[:1] and pts[0], dict) else pts[0].get("date"), tail, sorted(d.keys())[:8])


def main():
    import boto3
    s3 = boto3.client("s3")
    with report("ops_10750_lead_probe") as r:
        for row, ids in IDS["proxy"].items():
            for sid in ids:
                r.log("PX|%s|%s|%s" % (row, sid, series(sid)))
        want = IDS["natstats"]
        st = doc(s3, "data/national-stats.json")
        hits = {k: 0 for k in want}
        for p in st.get("publishers") or []:
            slug, ctry = p.get("slug"), str(p.get("country") or "")
            todo = [(k, v) for k, v in want.items() if re.search(v[0], slug + " " + ctry, re.I)]
            if not todo:
                continue
            try:
                bank = doc(s3, "data/warm/natstats/%s/series.json.gz" % slug)
            except Exception:  # noqa: BLE001
                continue
            for s in bank.get("series") or []:
                txt = "%s %s %s" % (s.get("id"), s.get("name"), s.get("unit"))
                obs = s.get("obs") or []
                if not obs or obs[-1][0] < "2025-01":
                    continue
                for k, v in todo:
                    if hits[k] < 14 and re.search(v[1], txt, re.I) and not (len(v) > 2 and re.search(v[2], txt, re.I)):
                        hits[k] += 1
                        r.log("NS|%s|%s|%s|%s|%s|%s|n=%d|%s" % (k, slug, s.get("id"), str(s.get("name"))[:100], s.get("freq"), s.get("unit"), len(obs), obs[-3:]))
        r.kv(**{"hits_" + k: v for k, v in hits.items()})
        r.ok("done")


if __name__ == "__main__":
    main()
