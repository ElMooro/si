"""ops 15901 - READ-ONLY at every source.  Second look for the vendor coverage check: does EODHD keep a page for each blank
European fund code and which indexes does it list; which countries does Trading Economics list for each measure whose rows are
still blank; do Euronext's own index pages list the blank codes.  One working file (data/watchlist/_dev/), removed after the match."""
import gzip
import html
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET, KEY = "justhodl-dashboard-live", "data/watchlist/_dev/vendor-lists-2.json"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
      "Accept-Encoding": "gzip"}
IN = json.loads((pathlib.Path(__file__).with_name("ops_15901_in.json")).read_text())


def ask(url, cap=20_000_000, timeout=25):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
            b = r.read(cap)
            if b[:2] == b"\x1f\x8b":
                b = gzip.decompress(b)
            return {"s": r.status, "u": r.geturl(), "t": b.decode("utf-8-sig", "replace")}
    except Exception as ex:  # noqa: BLE001
        return {"s": getattr(ex, "code", None) or type(ex).__name__, "e": str(ex)[:200], "t": ""}


def rows(t):
    out = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", t, re.S | re.I):
        c = [html.unescape(re.sub(r"<[^>]+>", " ", x)).strip() for x in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S | re.I)]
        c = [re.sub(r"\s+", " ", x) for x in c]
        if any(c):
            out.append(c[:6])
    return out


def plain(t, n=6000):
    t = re.sub(r"(?is)<(script|style).*?</\1>", " ", t)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", t)))[:n]


def main():
    out = {}
    with ThreadPoolExecutor(5) as ex:
        base = "https://eodhd.com/financial-summary/"
        for c, v in zip(IN["eod"], ex.map(lambda c: (time.sleep(.3), ask(base + c))[1], IN["eod"])):
            tt = re.search(r"<title>(.*?)</title>", v["t"], re.S)
            h1 = re.search(r"<h1[^>]*>(.*?)</h1>", v["t"], re.S)
            out["eods:" + c] = {"s": v["s"], "u": v.get("u"), "title": html.unescape(tt.group(1)).strip()[:160] if tt else None,
                                "h1": plain(h1.group(1), 160) if h1 else None}
        for u in IN["text"]:
            v = ask(u)
            out["text:" + u] = {"s": v["s"], "e": v.get("e"), "t": plain(v["t"], 400000)}
        for u, v in zip(IN["te"], ex.map(lambda u: (time.sleep(1), ask("https://tradingeconomics.com/country-list/" + u))[1], IN["te"])):
            out["te:" + u] = {"s": v["s"], "e": v.get("e"), "links": sorted(set(re.findall(r"href='?\"?/([a-z-]+/[a-z0-9-]+)['\"]", v["t"])))}
        for p, v in zip(range(0, 60), ex.map(lambda p: (time.sleep(.5), ask("https://live.euronext.com/en/products/indices/list?page=%d" % p))[1], range(0, 60))):
            out["enx:%d" % p] = {"s": v["s"], "rows": rows(v["t"])}
    import boto3
    boto3.client("s3").put_object(Bucket=BUCKET, Key=KEY, Body=gzip.compress(json.dumps(out).encode()),
                                  ContentType="application/json", ContentEncoding="gzip", CacheControl="no-store")
    with report("15901_vendor_coverage_lists_2") as r:
        r.section("What each public list answered")
        for k, v in out.items():
            if k.startswith(("te:", "text:")):
                r.log("%s: %s, %d links, %d characters" % (k[:90], v["s"], len(v.get("links") or []), len(v.get("t") or "")))
        r.log("EODHD pages answering: %d of %d" % (sum(1 for k, v in out.items() if k.startswith("eods:") and v["s"] == 200), len(IN["eod"])))
    if len(out) < 20:
        sys.exit(1)


if __name__ == "__main__":
    main()
