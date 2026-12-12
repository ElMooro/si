#!/usr/bin/env python3
"""ops 7565 - read only: how fast and how wide the official lobbying feed (lda.gov LDA API) can be read anonymously.

For the lobbying panel rebuild (his "Rebuild it", 2026-12-12 04:49 UTC). Checks the largest page size, time per page,
whether quick repeats are throttled, the client-name filter, filing types, and the SEC ticker list. Writes only this report.
"""
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7565_lda_paging_probe"
API = "https://lda.gov/api/v1/"
UA = "JustHodl lobbying reader (personal research)"


def get(path, ua=UA):
    t0 = time.time()
    req = urllib.request.Request(path if path.startswith("http") else API + path, headers={"User-Agent": ua, "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=90) as r:
            body = r.read()
            hd = {k: v for k, v in r.headers.items() if k.lower().startswith(("x-", "retry", "ratelimit"))}
            return r.status, json.loads(body), time.time() - t0, hd, len(body)
    except urllib.error.HTTPError as e:
        return e.code, (e.read()[:300].decode("utf-8", "replace")), time.time() - t0, dict(e.headers), 0
    except Exception as e:  # noqa: BLE001
        return None, str(e)[:200], time.time() - t0, {}, 0


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7565 - lda.gov paging probe")
        r.section("page size")
        for ps in (25, 100, 500, 1000):
            st, d, dt, hd, n = get("filings/?filing_year=2026&filing_period=third_quarter&page_size=%d" % ps)
            got = len(d.get("results") or []) if isinstance(d, dict) else None
            r.log("page_size %d -> %s in %.1f s, %s results, %d bytes, headers %s, next %s" % (
                ps, st, dt, got, n, hd, (d.get("next") or "")[-80:] if isinstance(d, dict) else str(d)[:200]))
        r.section("quick repeats")
        codes = []
        t0 = time.time()
        for i in range(20):
            st, d, dt, hd, n = get("filings/?filing_year=2026&filing_period=third_quarter&page_size=25&page=%d" % (i + 2))
            codes.append((st, round(dt, 1)))
            if st == 429:
                r.log("429 after %d requests, headers %s, body %s" % (i + 1, hd, str(d)[:200]))
                break
        r.log("20 quick pages in %.0f s: %s" % (time.time() - t0, codes))
        r.section("filters")
        for q in ("filings/?client_name=alphabet&filing_year=2026&page_size=25",
                  "filings/?client_name=microsoft&filing_year=2026&page_size=25",
                  "filings/?filing_dt_posted_after=2026-12-10&page_size=25&ordering=dt_posted",
                  "filings/?filing_year=2026&filing_period=third_quarter&filing_type=Q3&page_size=5",
                  "constants/filing/filingtypes/"):
            st, d, dt, hd, n = get(q)
            if isinstance(d, dict):
                res = d.get("results") or []
                r.log("%s -> %s %.1f s count %s; %s" % (q, st, dt, d.get("count"), [
                    (x.get("client", {}).get("name"), x.get("registrant", {}).get("name"), x.get("filing_type"), x.get("filing_period"),
                     x.get("income"), x.get("expenses")) for x in res[:6]]))
            else:
                r.log("%s -> %s %.1f s %s" % (q, st, dt, json.dumps(d)[:900] if isinstance(d, list) else str(d)[:300]))
        r.section("SEC ticker list")
        st, d, dt, hd, n = get("https://www.sec.gov/files/company_tickers.json", ua="JustHodl research admin@justhodl.ai")
        r.log("sec company_tickers -> %s %.1f s, %s entries" % (st, dt, len(d) if isinstance(d, dict) else str(d)[:200]))
        r.ok("probe ran")


if __name__ == "__main__":
    main()
