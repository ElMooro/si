#!/usr/bin/env python3
"""ops 9100 - read-only probe for the event-driven desk and the stat-arb scanner.

Khalid, 2026-12-17 05:06 UTC: "I like these build all of them" (items 8 and 9: merger arbitrage spreads with implied
deal odds from SEC filings, index addition candidates, spin-offs, activist stakes; cointegrated pairs and baskets).
Before the engines are written: what the banked EDGAR index holds for deal forms over the last year, whether SEC
answers a byte range on a filing's main document from a runner, how deal terms read in SC TO-T / DEFM14A / PREM14A /
SC 14D9 / S-4 text, and what FMP answers for the M&A feed, S&P 500 change history and 30-year daily prices.
Prints no key or link with a key.
"""
from pathlib import Path
import gzip, html, json, re, sys, time, urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_9100_event_desk_sources_probe"
BUCKET = "justhodl-dashboard-live"
DEAL_FORMS = {"SC TO-T", "SC 14D9", "DEFM14A", "PREM14A", "DEFM14C", "PREM14C", "S-4", "425", "SC 13E3", "SC TO-C", "SC14D9C"}


def get(url, headers, rng=None, timeout=30):
    h = dict(headers)
    if rng:
        h["Range"] = "bytes=0-%d" % rng
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, b""
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, b""


def text_of(raw):
    t = raw.decode("utf-8", "replace")
    t = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", t)
    t = re.sub(r"(?s)<[^>]+>", " ", t)
    t = html.unescape(t).replace("\xa0", " ")
    return re.sub(r"\s+", " ", t)


def main():
    import boto3
    from ops_report import report
    from edgar import USER_AGENT
    from managed_secret import managed_secret
    sec = {"User-Agent": USER_AGENT, "Accept-Encoding": "identity"}
    s3 = boto3.client("s3", region_name="us-east-1")
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    with report(NAME) as r:
        r.heading("ops 9100 - event desk + stat-arb sources")
        r.section("Banked EDGAR quarters")
        rows = []
        for q in ["2025/QTR4", "2026/QTR1", "2026/QTR2", "2026/QTR3", "2026/QTR4"]:
            k = "data/warm/edgar-filings/%s.json.gz" % q
            try:
                raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
                doc = json.loads(gzip.decompress(raw))
                fl = doc.get("filings") or []
                if q == "2026/QTR4":
                    r.log("row sample: %s | keys %s" % (json.dumps(fl[0])[:300], list(doc.keys())[:10]))
                deal = [f for f in fl if (f.get("form") or "").strip() in DEAL_FORMS]
                rows += deal
                r.log("%s: %d filings, %d deal-form filings" % (q, len(fl), len(deal)))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (q, type(e).__name__))
        by = {}
        for f in rows:
            by[f.get("form")] = by.get(f.get("form"), 0) + 1
        r.log("deal forms over the window: %s" % json.dumps(by))

        r.section("SEC ticker list")
        st, raw = get("https://www.sec.gov/files/company_tickers.json", sec)
        tick = {}
        if st == 200:
            for v in json.loads(raw).values():
                tick.setdefault(str(v["cik_str"]), v["ticker"])
        r.log("company_tickers status %s, %d ciks" % (st, len(tick)))

        r.section("Deal filing text samples")
        picks, seen = [], set()
        for form in ["SC TO-T", "DEFM14A", "PREM14A", "SC 14D9", "S-4", "SC 13E3", "425"]:
            n = 0
            for f in sorted(rows, key=lambda x: x.get("date") or "", reverse=True):
                if f.get("form") != form or n >= 3:
                    continue
                cik = str(f.get("cik") or "").lstrip("0")
                if (cik, form) in seen:
                    continue
                seen.add((cik, form))
                picks.append(f)
                n += 1
        pat = re.compile(r"(?i)[^.]{0,220}(\$\s?\d{1,4}(?:\.\d{1,4})?\s*(?:per share|in cash|per Share)|exchange ratio|shares of [A-Z][^.]{0,60}common stock for each|expected to (?:close|be completed|be consummated)[^.]{0,120})[^.]{0,160}")
        for f in picks:
            path = f.get("path") or f.get("file") or ""
            m = re.search(r"edgar/data/(\d+)/([\d-]+)\.txt", path)
            if not m:
                r.log("no path parse: %s" % json.dumps(f)[:200])
                continue
            cik, acc = m.group(1), m.group(2)
            base = "https://www.sec.gov/Archives/edgar/data/%s/%s/" % (cik, acc.replace("-", ""))
            st, raw = get(base + "index.json", sec)
            time.sleep(0.15)
            items = json.loads(raw).get("directory", {}).get("item", []) if st == 200 else []
            docs = [i["name"] for i in items if re.search(r"\.(htm|html|txt)$", i["name"], re.I) and "index" not in i["name"].lower()]
            main_doc = docs[0] if docs else None
            st2, raw2 = get(base + main_doc, sec, rng=400000) if main_doc else ("none", b"")
            time.sleep(0.15)
            t = text_of(raw2)
            hits = [h.group(0).strip()[:420] for h in pat.finditer(t[:300000])][:6]
            r.log("%s %s %s (%s ticker %s) index %s docs %s main %s range-status %s bytes %d" % (
                f.get("date"), f.get("form"), (f.get("company") or "")[:40], cik, tick.get(cik), st, docs[:5], main_doc, st2, len(raw2)))
            for h in hits:
                r.log("    | " + h)

        r.section("FMP")
        def fmp(path):
            url = "https://financialmodelingprep.com/stable/" + path + ("&" if "?" in path else "?") + "apikey=" + key
            st, raw = get(url, {"User-Agent": "justhodl/1.0"}, timeout=60)
            try:
                return st, json.loads(raw)
            except Exception:  # noqa: BLE001
                return st, None
        st, d = fmp("mergers-acquisitions-latest?page=0&limit=100")
        r.log("M&A latest %s n=%s sample %s" % (st, len(d or []), json.dumps((d or [None])[0])[:500]))
        st, d = fmp("historical-sp500-constituent")
        r.log("sp500 changes %s n=%s first %s last %s" % (st, len(d or []), json.dumps((d or [None])[-1])[:300], json.dumps((d or [None])[0])[:300]))
        if d:
            yrs = {}
            for x in d:
                y = str(x.get("date") or x.get("dateAdded") or "")[:4]
                yrs[y] = yrs.get(y, 0) + 1
            r.log("changes by year: %s" % json.dumps(dict(sorted(yrs.items()))))
        st, d = fmp("sp500-constituent")
        r.log("sp500 constituent %s n=%s sample %s" % (st, len(d or []), json.dumps((d or [None])[0])[:300]))
        for sym in ["KO", "MNA", "XLK", "SPY"]:
            st, d = fmp("historical-price-eod/dividend-adjusted?symbol=%s&from=1990-01-01" % sym)
            rows_ = d if isinstance(d, list) else (d or {}).get("historical", []) if isinstance(d, dict) else []
            r.log("%s adj %s n=%d oldest %s newest %s" % (sym, st, len(rows_), json.dumps(rows_[-1])[:200] if rows_ else None, json.dumps(rows_[0])[:200] if rows_ else None))
        st, d = fmp("batch-quote?symbols=SPY,KO")
        r.log("batch-quote %s %s" % (st, json.dumps(d)[:300]))
    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)
