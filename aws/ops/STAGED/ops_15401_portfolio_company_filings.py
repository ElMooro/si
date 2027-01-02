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


with report("ops_15401_portfolio_company_filings") as r:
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

    def show(name, cik, acc, only, words, width=420, most=30, skip=()):
        try:
            base, names = docs(cik, acc)
            for n in names:
                if not n.lower().endswith((".htm", ".html", ".txt")) or "index" in n or not re.search(only, n) or n.startswith("R"):
                    continue
                t = text(get(base + n))
                r.log("--- %s %s (%d chars)" % (name, base + n, len(t)))
                seen, k = set(), 0
                for m in re.finditer(words, t, re.I):
                    a = max(0, m.start() - width // 2)
                    if any(abs(a - b) < width * 0.7 for b in seen):
                        continue
                    seen.add(a)
                    r.log("  .. " + re.sub(r"\s+", " ", t[a:a + width]))
                    k += 1
                    if k >= most:
                        break
        except Exception as e:  # noqa: BLE001
            r.log("%s %s %s" % (name, acc, str(e)[:120]))

    ix = {}
    for t, cik in (("MSTR", 1050446), ("BMNR", 1829311), ("BTBT", 1710350)):
        ix[t] = index(cik)
        r.log("%s %d filings, first %s" % (t, len(ix[t]), ix[t][-1][0]))
    r.section("latest weekly statements")
    show("MSTR", 1050446, "0001193125-26-504333", r"mstr-2026", r"bitcoin holdings|USD Reserve|USD Cash|shares sold|Aggregate|repurchase|outstanding", most=16)
    show("BMNR", 1829311, "0001493152-26-057580", r"ex99", r"comprised of|marketable securities|shares outstanding|preferred|annualized|moonshot", most=14)
    show("BTBT", 1710350, "0001213900-26-128444", r"ex99|8k", r"ETH|LsETH|loan|convertible|cash|shares outstanding", most=16)
    show("BTBT", 1710350, "0001213900-26-126026", r"ex99|8k", r"bid price|180|reverse|compliance", most=8)
    r.section("change of business")
    for t, cik, lo, hi, w in (("MSTR", 1050446, "2020-07-20", "2020-09-20", r"bitcoin"), ("BMNR", 1829311, "2025-06-25", "2025-07-20", r"ethereum|treasury"),
                              ("BMNR", 1829311, "2021-07-01", "2021-10-30", r"bitcoin|mining"), ("BTBT", 1710350, "2025-06-20", "2025-07-12", r"ethereum|treasury"),
                              ("BTBT", 1710350, "2020-02-01", "2020-09-30", r"bitcoin|mining|miners"), ("BTBT", 1710350, "2023-10-01", "2024-02-15", r"AI|GPU"), ("BTBT", 1710350, "2025-08-01", "2025-08-20", r"WhiteFiber")):
        rows = [x for x in ix[t] if lo <= x[0] <= hi and x[1] in ("8-K", "6-K")]
        r.log("%s %s..%s: %s" % (t, lo, hi, [(x[0], x[1], x[2], x[3]) for x in rows][:14]))
        n = 0
        for x in sorted(rows):
            if n >= 3:
                break
            try:
                base, names = docs(cik, x[3])
                body = ""
                for nm in names:
                    if nm.lower().endswith((".htm", ".html")) and "index" not in nm and not nm.startswith("R"):
                        body += text(get(base + nm))
                m = re.search(w, body, re.I)
                if m:
                    n += 1
                    r.log("%s %s %s: %s" % (t, x[0], base, re.sub(r"\s+", " ", body[max(0, m.start() - 300):m.start() + 500])))
            except Exception as e:  # noqa: BLE001
                r.log(str(e)[:100])
    r.section("latest quarterly report, parent items")
    for t, cik, w in (("BTBT", 1710350, r"convertible notes|4\.00%|parent|bridge loan|WhiteFiber convertible|principal amount"), ("BMNR", 1829311, r"moonshot|Beast|general and administrative|staking rewards|Series A Perpetual|convertible|warrants outstanding"),
                      ("MSTR", 1050446, r"class A common stock outstanding|class B common|liquidation preference|aggregate principal|annual dividend|USD Reserve")):
        q = [x for x in ix[t] if x[1] in ("10-Q", "10-K")][0]
        r.log("%s %s" % (t, q))
        show(t, cik, q[3], re.escape(q[4]), w, width=520, most=22)
