"""ops 15900 - READ-ONLY at every source.  Reads the public
coverage lists that data vendors publish (DTN IQFeed symbol guide, QuoteMedia index lists, Twelve Data catalogues, EODHD
exchange pages) and a few free publishers' index pages, so blank watchlist rows can be matched code by code.  Keeps them in one
working file for this task only (data/watchlist/_dev/vendor-lists.json.gz), removed when the match is done."""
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

BUCKET, KEY = "justhodl-dashboard-live", "data/watchlist/_dev/vendor-lists.json"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
      "Accept-Encoding": "gzip"}
IN = json.loads((pathlib.Path(__file__).with_name("ops_15900_in.json")).read_text())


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
    with ThreadPoolExecutor(6) as ex:
        g = "https://ws1.dtn.com/IQ/Guide/"
        idx = ask(g)
        links = sorted(set(re.findall(r'href="([^"#]+\.html)"', idx["t"], re.I)))
        out["iq_links"] = links
        want = [x for x in links if re.search(r"indices|futures|0803068E|eurex|sgx|mcx|stat|indicator", x, re.I)]
        want += ["indices_%s.html" % x for x in ("stocks", "nyse_global", "cme_sp", "eurex", "dj", "cboe", "ftse", "tse", "russell", "rates")]
        want = sorted(set(want))
        for u, v in zip(want, ex.map(lambda u: ask(urllib.parse.urljoin(g, u)), want)):
            out["iq:" + u] = {"s": v["s"], "rows": rows(v["t"]) or plain(v["t"])}
        for u, v in zip(IN["qm"], ex.map(ask, IN["qm"].values())):
            out["qm:" + u] = {"s": v["s"], "e": v.get("e"), "t": v["t"][:3_000_000]}
        td = {k: "https://api.twelvedata.com/" + k for k in ("indices", "exchanges", "bonds", "commodities", "indices/list")}
        for u, v in zip(td, ex.map(ask, td.values())):
            out["td:" + u] = {"s": v["s"], "t": v["t"][:3_000_000]}
        # EODHD: index and government bond lists, page by page, slowly
        for code in ("INDX", "GBOND", "MONEY"):
            first = ask("https://eodhd.com/exchange/%s?page=1" % code)
            m = re.search(r"of\s+(\d+)", plain(first["t"], 400000))
            n = min(int(m.group(1)) if m else 1, 160)
            allr = rows(first["t"])
            for v in ex.map(lambda p: (time.sleep(.5), ask("https://eodhd.com/exchange/%s?page=%d" % (code, p)))[1], range(2, n + 1)):
                allr += rows(v["t"])
            out["eod:" + code] = {"s": first["s"], "pages": n, "rows": allr, "h": plain(first["t"], 800)}
            if code == "INDX":
                m = re.search(r'href="([^"]*/)([A-Z0-9^&_.-]+)\.INDX"', first["t"])
                base = urllib.parse.urljoin("https://eodhd.com/", m.group(1)) if m else None
                out["eod_link"] = base
        todo = IN["eod"] if base else []
        for c, v in zip(todo, ex.map(lambda c: (time.sleep(.3), ask(base + c))[1], todo)):
            tt = re.search(r"<title>(.*?)</title>", v["t"], re.S)
            out["eods:" + c] = {"s": v["s"], "u": v.get("u"), "title": html.unescape(tt.group(1)).strip()[:160] if tt else None}
        for u, v in zip(IN["free"], ex.map(ask, IN["free"])):
            out["free:" + u] = {"s": v["s"], "u": v.get("u"), "e": v.get("e"), "rows": rows(v["t"])[:200], "h": plain(v["t"], 5000)}
    import boto3
    boto3.client("s3").put_object(Bucket=BUCKET, Key=KEY, Body=gzip.compress(json.dumps(out).encode()),
                                  ContentType="application/json", ContentEncoding="gzip", CacheControl="no-store")
    with report("15900_vendor_coverage_lists") as r:
        r.section("What each public list answered")
        for k, v in out.items():
            if not k.startswith("eods:") and isinstance(v, dict):
                r.log("%s: %s, %d rows, %d characters" % (k[:90], v["s"], len(v.get("rows") or []) if isinstance(v.get("rows"), list) else 0, len(v.get("t") or "")))
        ok = sum(1 for k, v in out.items() if k.startswith("eods:") and v["s"] == 200)
        r.log("EODHD listing pages answering: %d of %d" % (ok, len(IN["eod"])))
    if len(out) < 20:
        sys.exit(1)


if __name__ == "__main__":
    main()
