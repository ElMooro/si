"""ops 15902 - READ-ONLY at every source.  Do three free official places hold the blank NASDAQ: and CBOE: index rows?
FRED republishes Nasdaq's daily index release under the id NASDAQ<code>; Cboe serves a daily history file per index;
Nasdaq shows each index on a public page.  Each blank
code is asked for by its exact name and the first and last reading are written down; nothing is wired here.  Last step: the two
working files that ops 15900 and 15901 of this same check left under data/watchlist/_dev/ are removed (this check wrote them,
the match is finished)."""
import csv
import html
import io
import json
import pathlib
import re
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"
MINE = ["data/watchlist/_dev/vendor-lists.json", "data/watchlist/_dev/vendor-lists-2.json"]
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"}
IN = json.loads((pathlib.Path(__file__).with_name("ops_15902_in.json")).read_text())


def ask(url, timeout=25):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
            return r.status, r.read(6_000_000).decode("utf-8", "replace")
    except Exception as ex:  # noqa: BLE001
        return getattr(ex, "code", None) or type(ex).__name__, ""


def fred(code):
    time.sleep(.4)
    s, t = ask("https://fred.stlouisfed.org/graph/fredgraph.csv?id=NASDAQ" + code)
    r = [x for x in csv.reader(io.StringIO(t)) if len(x) == 2 and re.match(r"\d{4}-\d\d-\d\d$", x[0]) and x[1] not in ("", ".")]
    return s, len(r), r[0] if r else None, r[-1] if r else None


def cboe(code):
    time.sleep(.3)
    s, t = ask("https://cdn-api.cboe.com/api/global/delayed_quotes/charts/historical/_%s.json" % code)
    s2, t2 = ask("https://cdn.cboe.com/api/global/us_indices/daily_prices/%s_History.csv" % code)
    try:
        d = [x for x in json.loads(t).get("data") or [] if x.get("close")]
    except Exception:  # noqa: BLE001
        d = []
    c = [x for x in t2.splitlines()[1:] if x[:1].isdigit()]
    return s, len(d), [d[0].get("date"), d[-1].get("date"), d[-1].get("close")] if d else None, s2, len(c), c[-1][:80] if c else None


def giw(code):
    """Nasdaq's own public index page: the index's name and last close, when it knows the code."""
    time.sleep(.6)
    s, t = ask("https://indexes.nasdaq.com/Index/Overview/" + code)
    h = re.search(r"<h1[^>]*>(.*?)</h1>", t, re.S)
    p = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", re.sub(r"(?is)<(script|style).*?</\1>", " ", t))))
    d = re.search(r"DATA AS OF ([\d/]+)\s+([\d,.]+)", p, re.I)
    return s, re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", h.group(1))).strip()[:90] if h else None, d.groups() if d else None


def main():
    with report("15902_free_index_check") as r, ThreadPoolExecutor(4) as ex:
        r.section("FRED, by exact code")
        ok = 0
        for c, v in zip(IN["fred"], ex.map(fred, IN["fred"])):
            ok += v[1] > 0
            r.log("FRED NASDAQ%s | %s | %d readings | %s | %s" % (c, v[0], v[1], v[2], v[3]))
        r.section("Cboe, by exact code")
        ok2 = 0
        for c, v in zip(IN["cboe"], ex.map(cboe, IN["cboe"])):
            ok2 += bool(v[1] or v[4])
            r.log("CBOE %s | chart %s %d %s | csv %s %d %s" % ((c,) + v))
        r.section("Nasdaq's own index pages, by exact code")
        for c, v in zip(IN["fred"], ex.map(giw, IN["fred"])):
            r.log("GIW %s | %s | %s | %s" % ((c,) + v))
        r.kv(fred_answers=ok, fred_asked=len(IN["fred"]), cboe_answers=ok2, cboe_asked=len(IN["cboe"]))
        import boto3
        s3 = boto3.client("s3")
        for k in MINE:
            s3.delete_object(Bucket=BUCKET, Key=k)
            r.log("removed this check's own working file " + k)


if __name__ == "__main__":
    main()
