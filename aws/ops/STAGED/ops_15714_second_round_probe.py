"""ops 15714 - READ-ONLY at the publishers; writes one development file (data/natstats/_dev/round2.json).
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
    for t, q in (("inflation", "period=m&date=202609"), ("economicactivity", "period=m&date=202609"), ("economicactivity", "period=q&date=202604"), ("labormarket", "period=m&date=202601"), ("labormarket", "period=q&date=202101"),
                 ("budget", "period=m&date=202608"), ("balanceofpayments", "start=20260601&end=20260901"), ("grossextdebt", "date=202604"), ("res", "date=202610"), ("monetary", "date=20261001"), ("key", "date=20261201"),
                 ("survey", "period=m&date=20261001"), ("inflation", "period=m&date=199601"), ("inflation", "start=202001&end=202612&period=m"), ("economicactivity", "start=202001&end=202612&period=m")):
        one("ua|%s|%s" % (t, q), b + t + "?" + q + "&json", keep=25000)
        time.sleep(.6)


def swiss():
    base = "https://www.pxweb.bfs.admin.ch/api/v1/en/"
    b = one("ch|list", base, keep=100)
    for x in json.loads(b or b"[]"):
        i = x["dbid"]
        if i[5:7] in ("03", "02", "06", "09", "10", "11", "05", "04"):
            one("ch|" + i, base + i + "/" + i + ".px", keep=2500)
            time.sleep(1.1)


def portugal():
    for d in (3, 6, 12, 13, 20, 21, 22, 28, 31, 39, 41, 44, 47, 48, 49, 50, 51, 53, 54, 134, 139, 188, 206, 209):
        one("pt|%d" % d, "https://bpstat.bportugal.pt/data/v1/domains/%d/datasets/?lang=EN" % d, keep=5000)
        time.sleep(.5)


def russia():
    b = one("ru|pubs", "https://www.cbr.ru/dataservice/publications", keep=9000)
    for p in json.loads(b or b"[]"):
        if p.get("NoActive"):
            continue
        s = one("ru|ds|%s" % p["id"], "https://www.cbr.ru/dataservice/datasets?publicationId=%s" % p["id"], keep=6000)
        time.sleep(.4)
        for x in (json.loads(s) if s else [])[:12]:
            one("ru|me|%s" % x["id"], "https://www.cbr.ru/dataservice/measures?datasetId=%s" % x["id"], keep=3000)
            time.sleep(.3)


def world():
    for k, u in (("ti", "https://www.transparency.org/en/cpi/2025"), ("iep", "https://www.visionofhumanity.org/public-release-data/"), ("iep2", "https://www.visionofhumanity.org/maps/"), ("tw", "https://cpx.cbc.gov.tw/Tree/TreeSelect")):
        b = one(k, u, keep=0)
        if b:
            OUT[k]["links"] = sorted(set(re.findall(r'https?://[^\s"\'<>]+\.(?:xlsx|csv|zip|json)', b.decode("utf-8", "replace"))))[:60]
            OUT[k]["text"] = re.sub(r"\s+", " ", re.sub(r"<(script|style).*?</\1>|<[^>]+>", " ", b.decode("utf-8", "replace"), flags=re.S))[:4000]


def main():
    with report("15714_second_round_probe") as r:
        r.heading("What the free publishers of the second round send: read only")
        with ThreadPoolExecutor(6) as ex:
            for f in [ex.submit(x) for x in (ukraine, swiss, portugal, russia, world)]:
                try:
                    f.result()
                except Exception as e:  # noqa: BLE001
                    r.log("ERR %s %s" % (type(e).__name__, str(e)[:160]))
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/round2.json", Body=json.dumps(OUT, ensure_ascii=False).encode(), ContentType="application/json")
        for k, v in OUT.items():
            if v.get("err") or not k.startswith("ch|"):
                r.log("%s: %s" % (k, v.get("err") or "%d bytes %s" % (v["n"], v.get("links", "") and v["links"][:3])))
        r.ok("%d answers kept" % sum(1 for v in OUT.values() if not v.get("err")))


main()
