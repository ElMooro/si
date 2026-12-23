"""ops 15715 - READ-ONLY at the publishers; writes one development file (data/natstats/_dev/round2b.json).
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


def ukraine():
    b = "https://bank.gov.ua/NBUStatService/v1/statdirectory/"
    for t, q in [("inflation", "period=m&date=%s" % d) for d in ("200001", "200501", "200701", "201001", "201301", "202610")] + [("economicactivity", "period=m&date=%s" % d) for d in ("200501", "201001", "201201", "202610")] + [
            ("economicactivity", "period=q&date=201001"), ("economicactivity", "period=q&date=202607"), ("labormarket", "period=m&date=201001"), ("labormarket", "period=m&date=202609"), ("labormarket", "period=q&date=201001"), ("labormarket", "period=q&date=202607"),
            ("monetary", "date=20030101"), ("monetary", "date=20100101"), ("res", "date=200401"), ("res", "date=201001"), ("key", "date=20010101"), ("key", "date=20100101"), ("budget", "period=m&date=201201"), ("survey", "period=m&date=20200101"), ("survey", "period=m&date=20261101")]:
        one("ua|%s|%s" % (t, q), b + t + "?" + q + "&json", keep=230000)
        time.sleep(.5)


def swiss():
    base = "https://www.pxweb.bfs.admin.ch/api/v1/en/"
    b = one("ch|list", base, keep=100)
    for x in json.loads(b or b"[]"):
        i = x["dbid"]
        if i[5:7] in ("03", "02", "06", "10", "11", "05", "04"):
            one("ch|" + i, base + i + "/" + i + ".px", keep=1500)
            time.sleep(.8)


def russia():
    for p, t, m in ((14, 25, 2), (14, 27, 2), (14, 29, None), (18, 37, 2), (18, 38, 2), (5, 5, None), (5, 6, None), (5, 7, None), (5, 8, None), (8, 9, None), (8, 11, None), (9, 13, None), (9, 14, None), (11, 23, None), (33, 128, None), (34, 132, 149), (21, 55, None)):
        one("ru|%s" % t, "https://www.cbr.ru/dataservice/data?y1=1990&y2=2100&publicationId=%s&datasetId=%s%s" % (p, t, "&measureId=%s" % m if m else ""), keep=9000)
        time.sleep(.4)


def taiwan():
    b = one("tw|js", "https://cpx.cbc.gov.tw/Scripts/side-panel-tree.js", keep=20000)
    one("tw|bundle", "https://cpx.cbc.gov.tw/bundles/Tree", keep=30000)
    for f in ("EF01M01", "EF15M01", "EF17M01", "EF1AM01", "EG2AM01", "EG28M01", "BP01M01", "EG33M01", "EG51M01", "EF33M01", "EF05M01", "BP05Q01", "FA01M01"):
        one("tw|" + f, "https://cpx.cbc.gov.tw/API/DataAPI/Get?FileName=" + f, keep=2500)
        time.sleep(.4)
    for k, u in (("dg1", "https://nstatdb.dgbas.gov.tw/dgbasall/webMain.aspx?k=engmain"), ("dg2", "https://nstatdb.dgbas.gov.tw/dgbasAll/webMain.aspx?sdmx/A030101015/1+2+3+4.1+2..M.&startTime=2025"), ("ndc", "https://index.ndc.gov.tw/n/json/data/eco/indicators"), ("ndc2", "https://index.ndc.gov.tw/n/en")):
        one("tw|" + k, u, keep=30000)


def main():
    with report("15715_second_round_probe") as r:
        r.heading("What the free publishers of the second round send: read only")
        with ThreadPoolExecutor(6) as ex:
            for f in [ex.submit(x) for x in (ukraine, swiss, russia, taiwan)]:
                try:
                    f.result()
                except Exception as e:  # noqa: BLE001
                    r.log("ERR %s %s" % (type(e).__name__, str(e)[:160]))
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/round2b.json", Body=json.dumps(OUT, ensure_ascii=False).encode(), ContentType="application/json")
        for k, v in OUT.items():
            if v.get("err") or not k.startswith("ch|"):
                r.log("%s: %s" % (k, v.get("err") or "%d bytes %s" % (v["n"], v.get("links", "") and v["links"][:3])))
        r.ok("%d answers kept" % sum(1 for v in OUT.values() if not v.get("err")))


main()
