"""ops 15401 - read-only: what MSTR, BMNR and BTBT say in their own filings (coins, cash, debt, preferred, shares, change of business).

Reads SEC filings only and prints the sentences that carry a figure or the change of business, for the Portfolio engine's company model
(Khalid, 2026-12-22 04:12 UTC). Changes nothing.
"""
import gzip
import html
import json
import re
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "JustHodl Research admin@justhodl.ai", "Accept-Encoding": "gzip"}


def get(url):
    for k in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=40) as h:
                raw = h.read()
                time.sleep(0.25)
                return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
        except Exception as e:  # noqa: BLE001
            err = e
            time.sleep(1 + k)
    raise err


def text(raw):
    t = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", raw.decode("utf-8", "replace"))
    t = re.sub(r"(?i)</(tr|p|div|li)>", "\n", t)
    t = html.unescape(re.sub(r"<[^>]+>", " ", t)).replace("\xa0", " ")
    return re.sub(r"[ \t]+", " ", t)


with report("ops_15402_portfolio_filing_texts") as r:
    r.heading("Company filings (read only)")

    def index(cik):
        s = json.loads(get("https://data.sec.gov/submissions/CIK%010d.json" % cik))
        rows = []
        recs = [s["filings"]["recent"]] + [json.loads(get("https://data.sec.gov/submissions/" + f["name"])) for f in s["filings"].get("files") or []]
        for rec in recs:
            for i in range(len(rec["form"])):
                rows.append((rec["filingDate"][i], rec["form"][i], rec["items"][i], rec["accessionNumber"][i], rec["primaryDocument"][i]))
        return rows

    def docs(cik, acc):
        base = "https://www.sec.gov/Archives/edgar/data/%d/%s/" % (cik, acc.replace("-", ""))
        j = json.loads(get(base + "index.json"))
        return base, [x["name"] for x in j["directory"]["item"]]

    out = ROOT / "lab" / "out"
    for name, cik in (("MSTR", 1050446), ("BMNR", 1829311), ("BTBT", 1710350)):
        rows = sorted(index(cik), reverse=True)
        ks = [x for x in rows if x[1] == "8-K" and re.search("7.01|8.01", x[2])][:9]
        qs = [x for x in rows if x[1] in ("10-Q", "10-K")][:1]
        for x in ks + qs:
            base, names = docs(cik, x[3])
            for n in names:
                if not n.lower().endswith((".htm", ".html")) or "index" in n or re.match(r"R\d", n):
                    continue
                t = text(get(base + n))
                (out / ("%s_%s_%s_%s.txt" % (name, x[0], x[1].replace("-", ""), n[:40]))).write_text(t)
                r.log("%s %s %s %s %d" % (name, x[0], x[1], base + n, len(t)))
