"""ops 19017 - read only: producer prices of the UK, Canada, India and South Korea and retail sales of Germany and France at their offices. Writes nothing."""
import csv
import gzip
import io
import json
import re
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-tradingview" / "source")]
NAME, BUCKET = "ops_19017_big_six_probe", "justhodl-dashboard-live"
UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}


def raw(url, body=None, timeout=60):
    h = dict(UA, **({"Content-Type": "application/json"} if body else {}))
    with urllib.request.urlopen(urllib.request.Request(url, data=json.dumps(body).encode() if body else None, headers=h), timeout=timeout) as r:
        return r.read()


def main():
    import boto3
    import yearly_web as W
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def bank(slug):
        b = s3.get_object(Bucket=BUCKET, Key="data/warm/natstats/%s/series.json.gz" % slug)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)["series"]

    def yoy(o):
        d = dict(map(tuple, o))
        return [[k, round((v / d[str(int(k[:4]) - 1) + k[4:]] - 1) * 100, 2)] for k, v in o[-7:] if d.get(str(int(k[:4]) - 1) + k[4:])]

    def uk():
        for s in bank("ns-uk-ons"):
            if re.search(r"PPI|output|producer", s["name"], re.I) and re.search(r"manufactured|all ", s["name"], re.I) and s["obs"][-1][0] >= "2026-09" and s.get("freq") == "M":
                print("uk", s["id"], s["name"][:170], s.get("unit"), s["obs"][-6:], yoy(s["obs"])[-6:])

    def canada():
        m = json.loads(raw("https://www150.statcan.gc.ca/t1/wds/rest/getCubeMetadata", [{"productId": 18100265}]))[0]["object"]
        print("ca meta", m.get("cubeTitleEn"), m.get("cubeEndDate"), [(d["dimensionNameEn"], [(x["memberId"], x["memberNameEn"], x.get("terminated")) for x in d["member"][:4]]) for d in m["dimension"]])
        for c in ("1.1.0.0.0.0.0.0.0.0", "1.2.0.0.0.0.0.0.0.0"):
            r = json.loads(raw("https://www150.statcan.gc.ca/t1/wds/rest/getDataFromCubePidCoordAndLatestNPeriods", [{"productId": 18100265, "coordinate": c, "latestN": 30}]))[0]
            o = [[p["refPer"], p["value"]] for p in (r.get("object") or {}).get("vectorDataPoint", [])] if r.get("status") == "SUCCESS" else r
            print("ca", c, (r.get("object") or {}).get("vectorId") if isinstance(r.get("object"), dict) else r, o if not isinstance(o, list) else (o[-3:], yoy(o)))

    def india():
        for u in ("https://eaindustry.nic.in/", "https://eaindustry.nic.in/press_release/press_release_202611.pdf", "https://eaindustry.nic.in/download_data_2223.asp", "https://eaindustry.nic.in/indx_download_2223/monthly_index_202611.xls",
                  "https://pib.gov.in/PressReleasePage.aspx?PRID=2349238", "https://pib.gov.in/allRel.aspx?reg=3&lang=1"):
            try:
                b = raw(u)
                t = b.decode("utf-8", "replace")
                print("in", u, len(b), b[:5], re.findall(r'href="([^"]*(?:press_release|indx|download|wpi)[^"]*)"', t, re.I)[:40], [W.words(t)[max(0, m.start() - 160):m.end() + 160] for m in list(re.finditer(r"11\.92", W.words(t)))[:2]] if b[:4] != b"%PDF" else "")
            except Exception as e:
                print("in", u, type(e).__name__, str(e)[:120])

    def korea():
        for u in ("https://www.bok.or.kr/eng/bbs/E0000634/list.do?menuNo=400069", "https://www.bok.or.kr/eng/singl/newsData/list.do?menuNo=400423", "https://www.bok.or.kr/portal/singl/newsData/list.do?menuNo=201263",
                  "https://www.bok.or.kr/eng/main/main.do", "https://ecos.bok.or.kr/"):
            try:
                t = raw(u).decode("utf-8", "replace")
                print("kr", u, len(t), [(h, W.words(x)[:120]) for h, x in re.findall(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', t, re.S) if re.search(r"producer|생산자", x, re.I)][:12])
            except Exception as e:
                print("kr", u, type(e).__name__, str(e)[:120])

    def oecd():
        for flow, key in (("OECD.SDD.STES,DSD_KEI@DF_KEI,4.0", "KOR+IND+CAN+GBR.M.PP......"), ("OECD.SDD.STES,DSD_KEI@DF_KEI,4.0", "DEU+FRA.M.TOVM.GR.G47.Y.GY"), ("OECD.SDD.TPS,DSD_PRICES_PPI@DF_PRICES_PPI,1.0", "KOR+IND+CAN+GBR.M.......")):
            try:
                t = raw("https://sdmx.oecd.org/public/rest/data/%s/%s?format=csvfile&startPeriod=2026-05" % (flow, key)).decode("utf-8", "replace")
                acc = {}
                for r in csv.DictReader(io.StringIO(t)):
                    acc.setdefault(tuple(r.get(k) for k in ("REF_AREA", "MEASURE", "UNIT_MEASURE", "ACTIVITY", "ADJUSTMENT", "TRANSFORMATION")), []).append((r["TIME_PERIOD"], r["OBS_VALUE"][:7]))
                for k, v in list(acc.items())[:60]:
                    print("oe", k, sorted(v))
            except Exception as e:
                print("oe", key, type(e).__name__, str(e)[:160])

    def ours():
        for sid in ("DEUSLRTTO01GYSAM", "FRASLRTTO01GYSAM"):
            try:
                b = s3.get_object(Bucket=BUCKET, Key="data/warm/direct/s/%s.json.gz" % sid)["Body"].read()
                d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
                print("own", sid, d["ok"], d.get("source"), d["obs"][-8:])
            except Exception as e:
                print("own", sid, str(e)[:100])
        for slug in ("ns-imf-prices", "ns-india", "ns-world-bank-gem", "ns-imf-money"):
            try:
                for s in bank(slug):
                    if re.search(r"PPI|WPI|producer|wholesale", s["id"] + s["name"], re.I) and re.search(r"KOR|IND|CAN|GBR|India|Korea|Canada|Kingdom", s["id"] + s["name"]):
                        print("own", slug, s["id"], s["name"][:120], s["obs"][-4:])
            except Exception as e:
                print("own", slug, str(e)[:100])

    def insee():
        for u in ("https://bdm.insee.fr/series/sdmx/data/ICA-2021-COMMERCE?lastNObservations=2", "https://bdm.insee.fr/series/sdmx/data/IVC-2021?lastNObservations=2", "https://bdm.insee.fr/series/sdmx/dataflow/FR1/all"):
            try:
                t = raw(u).decode("utf-8", "replace")
                print("fr", u, len(t), re.findall(r'id="([^"]*(?:COMMERCE|IVC|VENTE|DETAIL|ICA)[^"]*)"', t)[:40])
            except Exception as e:
                print("fr", u, type(e).__name__, str(e)[:120])
    with report(NAME) as rep:
        def one(f):
            t = time.time()
            try:
                f()
            except Exception as e:
                print(f.__name__, type(e).__name__, str(e)[:200])
            print("took", f.__name__, round(time.time() - t))
        with ThreadPoolExecutor(8) as p:
            list(p.map(one, (uk, canada, india, korea, oecd, ours, insee)))
        rep.kv(done=1)
    print("GREEN")


if __name__ == "__main__":
    main()
