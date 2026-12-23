"""ops 15717 - READ-ONLY at the publishers; writes one development file (data/natstats/_dev/round2d.json).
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


def taiwan():
    for lib in ("dgbasAll", "dgbasall"):
        for m in ("a1120m", "a1130m", "engmain", "e1120m"):
            one("tw|menu|%s|%s" % (lib, m), "https://nstatdb.dgbas.gov.tw/%s/webMain.aspx?sys=100&funid=%s" % (lib, m), keep=1500000)
            time.sleep(.5)
    for c in ("A030101015", "A030102015", "A030501015", "A093102020"):
        one("tw|dg|" + c, "https://nstatdb.dgbas.gov.tw/dgbasAll/webMain.aspx?sdmx/%s/%s.1..M.&startTime=2025-10" % (c, "+".join(map(str, range(1, 420)))), keep=90000)
        one("tw|dga|" + c, "https://nstatdb.dgbas.gov.tw/dgbasAll/webMain.aspx?sdmx/%s/1+2...M.&startTime=1950" % c, keep=300)
        time.sleep(.5)


def heads():
    for f in ("EF03M01", "EFA4M01", "EF07M01", "EF10M01", "EF12M01", "EF23M01", "EF25M01", "EFA1M01", "EF99M01", "EG27M01", "EG2BM01", "EG2WM01", "EG37M01", "EG41M01", "EG43M01", "EG46M01", "EG52M01", "BPP2Q01", "EG21M01", "EGA4M01", "EF70M01", "EG02M01", "EG73M01"):
        b = one("tw|" + f, "https://cpx.cbc.gov.tw/API/DataAPI/Get?FileName=" + f, keep=0)
        try:
            j = json.loads(b.decode("utf-8-sig", "replace"))
            OUT["tw|" + f]["heads"] = {"meta": {k: j["meta"].get(k) for k in ("title", "units", "last_updated")}, "st": {k: [x.get("data") if isinstance(x, dict) else x for x in v] for k, v in j["data"]["structure"].items()}, "n": len(j["data"]["dataSets"]), "a": j["data"]["dataSets"][0][:8], "z": j["data"]["dataSets"][-1]}
        except Exception as ex:  # noqa: BLE001
            OUT["tw|" + f]["err2"] = str(ex)[:200]
        time.sleep(.4)


def main():
    with report("15717_second_round_probe") as r:
        r.heading("What the free publishers of the second round send: read only")
        with ThreadPoolExecutor(6) as ex:
            for f in [ex.submit(x) for x in (taiwan, heads)]:
                try:
                    f.result()
                except Exception as e:  # noqa: BLE001
                    r.log("ERR %s %s" % (type(e).__name__, str(e)[:160]))
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/round2d.json", Body=json.dumps(OUT, ensure_ascii=False).encode(), ContentType="application/json")
        for k, v in OUT.items():
            if v.get("err") or not k.startswith("ch|"):
                r.log("%s: %s" % (k, v.get("err") or "%d bytes %s" % (v["n"], v.get("links", "") and v["links"][:3])))
        r.ok("%d answers kept" % sum(1 for v in OUT.values() if not v.get("err")))


main()
