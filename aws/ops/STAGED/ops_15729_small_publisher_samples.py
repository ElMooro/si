"""ops 15729 - READ-ONLY at every publisher.  Samples of the open services found in ops 15728: Macau's time series tree, Uzbekistan's
indicator files, Kazakhstan's service page, Hong Kong's bulletin tables and Baker Hughes' terms and rig count files.  No key.  Writes one
working file for this task only (data/natstats/_dev/small4.json)."""
import base64
import concurrent.futures as cf
import json
import pathlib
import sys
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (compatible; JustHodl personal research; statistics reader)", "Accept": "*/*", "Accept-Language": "en"}
MO = "https://www.dsec.gov.mo/TimeSeriesApi/App/"
HK = "https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/"
KZ = "https://taldau.stat.gov.kz/en/Api/"
RIG = "https://rigcount.bakerhughes.com/static-files/"


def get(u, data=None, cap=30_000_000):
    try:
        h = dict(UA, **({"Content-Type": "application/json"} if data else {}))
        with urllib.request.urlopen(urllib.request.Request(u, headers=h, data=json.dumps(data).encode() if data else None), timeout=90) as r:
            b = r.read(cap)
            v = {"s": r.status, "n": len(b), "ct": r.headers.get("Content-Type")}
            if b[:2] == b"PK" or b[:4] in (b"\xd0\xcf\x11\xe0", b"%PDF"):
                v["b64"] = base64.b64encode(b).decode() if len(b) < 9_000_000 else None
            else:
                v["h"] = b.decode("utf-8", "replace")
            return v
    except Exception as ex:  # noqa: BLE001
        x = ""
        try:
            x = ex.read(300).decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            pass
        return {"s": getattr(ex, "code", None) or type(ex).__name__, "e": (str(ex) + " " + x)[:300]}


def macau():
    out, todo, end = [], [(i, [], 0) for i in (11001, 32000, 1500, 1501, 1502, 1503, 1505, 1506, 1054, 67128)], time.time() + 330
    while todo and time.time() < end:
        i, path, d = todo.pop(0)
        v = get(MO + "Indicatorv3/%s" % i)
        try:
            rows = json.loads(v["h"])["Value"] or []
        except Exception:  # noqa: BLE001
            out.append([i, path, "ERR", str(v)[:200]])
            continue
        for x in rows:
            n = (x.get("DescriptionEngl") or "").strip()
            out.append([x["IndicatorID"], path, n, x.get("IsLeafNode"), x.get("MonthlyAvailable"), x.get("QuarterlyAvailable"), x.get("YearlyAvailable"), x.get("VALAvailable")])
            if str(x.get("IsLeafNode")) != "True" and d < 3:
                todo.append((x["IndicatorID"], path + [n], d + 1))
        time.sleep(0.25)
    return out


def run(jobs):
    out = {}
    for k, u, *d in jobs:
        out[k] = get(u, *(d or []))
        time.sleep(0.6)
    return out


def main():
    import boto3
    from ops_report import report
    body = {"indicator_ids": [1500, 1505, 1506], "language": "en-US", "types": ["VAL"], "dataPeriods": ["Monthly", "Quarterly"], "fromYear": 2024, "toYear": 2026}
    groups = [
        [("mo-post", MO + "IndicatorValue/LatestSameEndPeriodv3", body), ("mo-post2", MO + "IndicatorValue/LatestSameEndPeriodv3", dict(body, num=5)), ("mo-post3", MO + "IndicatorValue/LatestSameStartPeriod", body)],
        [("uz-%d" % i, "https://api.siat.stat.uz/media/uploads/sdmx/sdmx_data_%d.json" % i) for i in (544, 1922, 4585)] + [("uz-t%d" % i, "https://api.siat.stat.uz/sdmx/%d/table/" % i) for i in (544, 1922)],
        [("kz-dev", KZ + "Dev"), ("kz-per", KZ + "GetIndexPeriods?indexId=701592"), ("kz-plist", KZ + "GetPeriodList?indexId=701592"), ("kz-seg", KZ + "GetSegmentList?indexId=701592&periodId=4"),
         ("kz-cat", KZ + "GetCatalog"), ("kz-idx", KZ + "Index")],
        [("hk-" + p.split("/")[-1], HK + p + "?pagesize=2") for p in "banking/loans-by-type-ais banking/balance-sheet-ais banking/customer-deposits-by-currency banking/residential-mortgage-survey banking/loans-by-sector-ais banking/assetquality-retailbanks banking/credit-card-lending-survey money/supply-components-all money/components-seasonally-adjusted-hkd money/currency er-ir/er-eeri-periodaverage er-ir/hk-interbank-ir-endperiod monetary-operation/monetary-base-endperiod ef-fc-resv-assets/fc-resv-assets".split()] + [("hkd-" + p, "https://apidocs.hkma.gov.hk/documentation/market-data-and-statistics/monthly-statistical-bulletin/%s/" % p) for p in ("er-ir", "monetary-operation", "ef-fc-resv-assets", "money-markets")],
        [("bh-terms", RIG + "95be6073-f5ad-464d-96aa-68748f7ae4ff"), ("bh-new", RIG + "2572201b-a707-4c7b-aee9-38b927a4a587"), ("bh-2013", RIG + "e98bcf83-c458-4a88-8f35-4ac4d77628bb"), ("bh-2000", RIG + "48162dfc-eb21-4612-8b01-72743e3ed420"),
         ("bh-old", RIG + "61a54cab-f19e-42c5-9596-d1823737aef7"), ("bh-w", RIG + "31229ebe-edd7-4277-8647-09bdc25c3dff"), ("bh-w2007", RIG + "b1528137-e6e5-473a-b39e-03793ea811b0"), ("bh-w2013", RIG + "ee2f783a-97f4-4ca1-be03-e685d301fc28")],
        [("un-t", "https://unstats.un.org/unsd/amaapi/api/file/1")],
    ]
    with report("ops_15729_small_publisher_samples") as r:
        with cf.ThreadPoolExecutor(8) as ex:
            fm = ex.submit(macau)
            out = {}
            for f in [ex.submit(run, g) for g in groups]:
                out.update(f.result())
            out["mo-tree"] = {"s": 200, "h": json.dumps(fm.result(), ensure_ascii=False)}
        boto3.client("s3").put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/small4.json", Body=json.dumps(out).encode(), ContentType="application/json", CacheControl="no-store")
        for k, v in out.items():
            r.log("%-26s %s %s %s" % (k, v["s"], v.get("n", ""), v.get("e", "")[:120]))
        r.ok("%d of %d answer" % (sum(1 for v in out.values() if v["s"] in (200, 201)), len(out)))


if __name__ == "__main__":
    main()
