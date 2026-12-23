"""ops 15730 - READ-ONLY at every publisher.  Kazakhstan's own service (search, periods, first values), Macau's values and the Bundesbank's
series lists (identifier, English title, unit, last reading).  No key.  Writes one working file for this task only
(data/natstats/_dev/small5.json)."""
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


def kz():
    out, end = {"search": {}, "idx": {}}, time.time() + 700
    words = ["industrial production", "volume index of industrial", "manufacturing", "retail trade", "short-term economic", "unemployed", "unemployment rate", "consumer price index", "producer price",
             "gross domestic product", "average monthly nominal", "construction work", "fixed capital investment", "leading indicator", "exports", "imports", "wholesale", "real wage", "business activity", "money"]
    for w in words:
        t = get(KZ + "Search?keyword=" + urllib.parse.quote(w), t=60)
        try:
            out["search"][w] = [[x.get("id"), x.get("Name") or x.get("name"), x.get("Code") or x.get("code")] for x in json.loads(t)["results"]]
        except Exception:  # noqa: BLE001
            out["search"][w] = t[:300]
        time.sleep(0.5)
    seen = {}
    for w, v in out["search"].items():
        if isinstance(v, list):
            for x in v[:14]:
                seen.setdefault(x[0], x[1])
    for i, n in list(seen.items())[:170]:
        if time.time() > end:
            break
        e = out["idx"][i] = {"n": n}
        try:
            e["p"] = json.loads(get(KZ + "GetPeriodList?indexId=%s" % i, t=60))
            q = [p["id"] for p in e["p"] if p["id"] in (4, 5)] or [p["id"] for p in e["p"] if p["id"] != 7]
            if q:
                e["s"] = [{k: s.get(k) for k in ("dicId", "names", "termIds", "termNames", "idx")} for s in json.loads(get(KZ + "GetSegmentList?indexId=%s&periodId=%s" % (i, q[0]), t=60))]
                e["q"] = q[0]
                s = e["s"][0]
                if s.get("termIds"):
                    tm = s["termIds"].replace(" ", "")
                    u = KZ + "GetIndexTreeData?p_measure_id=1&p_index_id=%s&p_period_id=%s&p_terms=%s&p_term_id=%s&p_dicIds=%s&idx=0&p_parent_id=" % (i, q[0], tm, tm.split(",")[0], ",".join(x.strip() for x in s["dicId"].split("+")))
                    t = get(u, t=60)
                    e["v"] = t[:200] + " ... " + t[-260:]
                    e["len"] = len(t)
        except Exception as ex:  # noqa: BLE001
            e["x"] = str(ex)[:150]
        time.sleep(0.35)
    return out


def macau():
    out = {}
    for name, ids, typ, per in (("a", [31001, 31002], ["VAL", "VAL"], ["Quarterly"]), ("b", [6021], ["VAL"], ["Monthly"]), ("c", [1053], ["VAL"], ["Monthly", "Quarterly"]), ("d", [31001], ["VAL"], ["Quarterly", "Yearly"]),
                                ("e", [11155, 7002, 1175], ["VAL"] * 3, ["Monthly", "Quarterly"])):
        out[name] = get(MO, {"indicator_ids": ids, "language": "en-US", "types": typ, "dataPeriods": per, "fromYear": 1990, "toYear": 2026}, t=90)[:9000]
        out[name + "n"] = get(MO, {"indicator_ids": ids, "language": "en-US", "types": typ, "dataPeriods": per, "num": 6}, t=90)[:3000]
        time.sleep(1)
    return out


def buba(flow):
    t = get(BB + flow + "?lastNObservations=1")
    rows = []
    for s in re.findall(r"<generic:Series>.*?</generic:Series>", t, re.S):
        a = dict(re.findall(r'<generic:Value id="(\w+)" value="([^"]*)"', s))
        o = re.search(r'ObsDimension value="([^"]*)".*?ObsValue value="([^"]*)"', s, re.S)
        rows.append([a.get("BBK_ID"), a.get("BBK_TITLE_ENG") or a.get("BBK_TITLE"), a.get("BBK_UNIT_ENG") or a.get("BBK_UNIT"), a.get("BBK_UNIT_MULT"), o and o.group(1), o and o.group(2)])
    live = [r for r in rows if r[4] and r[4][:4] in ("2025", "2026", "2027")]
    return {"n": len(rows), "live": live[:9000], "bytes": len(t), "head": "" if rows else t[:300]}


def main():
    import boto3
    from ops_report import report
    flows = "BBDL1 BBDE1 BBNZ1 BBDR1 BBIN1 BBSEI BBBU2 BBBK11 BBWCAF1 BBXE1 BBDP1 BBIM1 BBDY1 BBK10 BBXS1 BBIB1".split()
    with report("ops_15730_small_publisher_values") as r:
        with cf.ThreadPoolExecutor(4) as ex:
            a, b = ex.submit(kz), ex.submit(macau)
            fs = {f: ex.submit(buba, f) for f in flows}
            out = {"kz": a.result(), "mo": b.result(), "de": {f: x.result() for f, x in fs.items()}}
        boto3.client("s3").put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/small5.json", Body=json.dumps(out, ensure_ascii=False).encode(), ContentType="application/json", CacheControl="no-store")
        for f, x in out["de"].items():
            r.log("%s %d series, %d live, %d bytes %s" % (f, x["n"], len(x["live"]), x["bytes"], x["head"][:80]))
        r.ok("%d Kazakh indicators, %d Macau answers" % (len(out["kz"]["idx"]), len(out["mo"])))


if __name__ == "__main__":
    main()
