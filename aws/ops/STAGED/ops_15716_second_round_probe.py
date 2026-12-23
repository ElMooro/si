"""ops 15716 - READ-ONLY at the publishers; writes one development file (data/natstats/_dev/round2c.json).
What the free publishers not wired yet send: Ukraine's central bank directory, Switzerland's statistics office, Portugal's and
Russia's central banks, Luxembourg, Taiwan's central bank, and the yearly world sets of Transparency International and the
Institute for Economics and Peace. Also whether the World Bank bank already carries SIPRI's and EDGAR's series."""
import json
import pathlib
import re
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import boto3

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (compatible; personal research; statistics reader)", "Accept": "*/*", "Accept-Language": "en"}
OUT = {}


def get(url, timeout=30, cap=4_000_000):
    t = time.time()
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as h:
        b, buf = h.read(262144), []
        while b:
            buf.append(b)
            if sum(map(len, buf)) > cap or time.time() - t > 45:
                break
            b = h.read(262144)
        return b"".join(buf), h.headers.get("content-type"), h.geturl()


def one(key, url, keep=60000, **k):
    try:
        b, ct, u = get(url, **k)
        OUT[key] = {"url": url, "n": len(b), "ct": ct, "at": u, "body": b[:keep].decode("utf-8", "replace")}
        return b
    except Exception as ex:  # noqa: BLE001
        OUT[key] = {"url": url, "err": "%s %s" % (type(ex).__name__, str(ex)[:120])}


def russia():
    for p, t, m in ((14, 25, 2), (14, 27, 2), (14, 29, None), (18, 37, 2), (18, 38, 2), (5, 6, None), (5, 7, None), (5, 8, None), (9, 13, None), (9, 14, None), (9, 15, None), (9, 16, None), (11, 19, None), (11, 20, None), (11, 22, None), (33, 128, None), (34, 132, 149), (21, 55, None)):
        one("ru|%s" % t, "https://www.cbr.ru/dataservice/data?y1=2026&y2=2100&publicationId=%s&datasetId=%s%s" % (p, t, "&measureId=%s" % m if m else ""), keep=60000)
        time.sleep(.4)


def post(key, url, body=b"{}", keep=900000):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=dict(UA, **{"Content-Type": "application/json", "X-Requested-With": "XMLHttpRequest"}), data=body), timeout=40) as h:
            t = h.read()
            OUT[key] = {"url": url, "n": len(t), "ct": h.headers.get("content-type"), "body": t[:keep].decode("utf-8", "replace")}
    except Exception as ex:  # noqa: BLE001
        OUT[key] = {"url": url, "err": "%s %s" % (type(ex).__name__, str(ex)[:120])}


def taiwan():
    post("tw|tree", "https://cpx.cbc.gov.tw/Tree/GetJsonTreeData")
    for f in ("EF01M01", "EF15M01", "EF17M01", "EG2AM01", "EF05M01", "BP01M01"):
        one("tw|" + f, "https://cpx.cbc.gov.tw/API/DataAPI/Get?FileName=" + f, keep=200000)
        time.sleep(.4)
    one("tw|dg1", "https://nstatdb.dgbas.gov.tw/dgbasall/webMain.aspx?k=engmain", keep=60000)
    for c in ("A030101015", "A030501015", "A040107010", "A018101010", "A046401010", "A093102020", "A050101010", "A018203010", "A030102015"):
        one("tw|dg|" + c, "https://nstatdb.dgbas.gov.tw/dgbasAll/webMain.aspx?sdmx/%s/1+2+3+4+5+6+7+8+9+10+11+12.1+2+3+4..M.&startTime=2025-10" % c, keep=9000)
        time.sleep(.5)
    for k, u in (("moea", "https://dmz26.moea.gov.tw/GMWeb/investigate/InvestigateDA.aspx"), ("open", "https://data.gov.tw/api/v2/rest/dataset/6564"), ("open2", "https://data.gov.tw/api/v2/rest/dataset/6099")):
        one("tw|" + k, u, keep=9000)


def main():
    with report("15716_second_round_probe") as r:
        r.heading("What the free publishers of the second round send: read only")
        with ThreadPoolExecutor(6) as ex:
            for f in [ex.submit(x) for x in (russia, taiwan)]:
                try:
                    f.result()
                except Exception as e:  # noqa: BLE001
                    r.log("ERR %s %s" % (type(e).__name__, str(e)[:160]))
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/round2c.json", Body=json.dumps(OUT, ensure_ascii=False).encode(), ContentType="application/json")
        for k, v in OUT.items():
            if v.get("err") or not k.startswith("ch|"):
                r.log("%s: %s" % (k, v.get("err") or "%d bytes %s" % (v["n"], v.get("links", "") and v["links"][:3])))
        r.ok("%d answers kept" % sum(1 for v in OUT.values() if not v.get("err")))


main()
