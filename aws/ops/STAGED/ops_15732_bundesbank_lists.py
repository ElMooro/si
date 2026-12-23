"""ops 15732 - READ-ONLY at the Bundesbank: which series each open data flow holds (identifier, English title, unit, first and last
reading).  No key.  Writes one working file for this task only (data/natstats/_dev/small6.json)."""
import concurrent.futures as cf
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (compatible; JustHodl personal research; statistics reader)", "Accept": "*/*", "Accept-Language": "en"}
KZ = "https://taldau.stat.gov.kz/en/Api/"
MO = "https://www.dsec.gov.mo/TimeSeriesApi/App/IndicatorValue/LatestSameEndPeriodv3"
BB = "https://api.statistiken.bundesbank.de/rest/data/"


def get(u, data=None, cap=120_000_000, t=200):
    try:
        h = dict(UA, **({"Content-Type": "application/json"} if data else {}))
        with urllib.request.urlopen(urllib.request.Request(u, headers=h, data=json.dumps(data).encode() if data else None), timeout=t) as r:
            return r.read(cap).decode("utf-8", "replace")
    except Exception as ex:  # noqa: BLE001
        return "ERR %s %s" % (getattr(ex, "code", type(ex).__name__), str(ex)[:120])


def buba(flow):
    t = get(BB + flow + "?lastNObservations=1")
    rows = []
    for s in re.findall(r"<generic:Series>.*?</generic:Series>", t, re.S):
        a = dict(re.findall(r'<generic:Value id="(\w+)" value="([^"]*)"', s))
        o = re.findall(r'ObsDimension value="([^"]*)".{0,60}?ObsValue value="([^"]*)"', s, re.S)
        rows.append([a.get("BBK_ID"), a.get("BBK_TITLE_ENG") or a.get("BBK_TITLE"), a.get("BBK_UNIT_ENG") or a.get("BBK_UNIT"), a.get("BBK_UNIT_MULT"), o and o[0][0], o and o[-1][0], o and o[-1][1], len(o)])
    live = [r for r in rows if r[5] and r[5][:4] in ("2025", "2026", "2027")]
    return {"n": len(rows), "live": live[:9000], "bytes": len(t), "head": "" if rows else t[:300]}


def main():
    import boto3
    from ops_report import report
    flows = "BBDL1 BBDE1 BBNZ1 BBDR1 BBIN1 BBSEI BBWCAF1 BBXE1 BBDP1 BBIM1 BBDY1 BBXS1 BBIB1 BBGFS1".split()
    with report("ops_15732_bundesbank_lists") as r:
        with cf.ThreadPoolExecutor(4) as ex:
            fs = {f: ex.submit(buba, f) for f in flows}
            out = {"de": {f: x.result() for f, x in fs.items()}}
        boto3.client("s3").put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/small6.json", Body=json.dumps(out, ensure_ascii=False).encode(), ContentType="application/json", CacheControl="no-store")
        for f, x in out["de"].items():
            r.log("%s %d series, %d live, %d bytes %s" % (f, x["n"], len(x["live"]), x["bytes"], x["head"][:80]))
        r.ok("%d flows listed" % len(out["de"]))


if __name__ == "__main__":
    main()
