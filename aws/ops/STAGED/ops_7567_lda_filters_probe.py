#!/usr/bin/env python3
"""ops 7567 - read only: which lda.gov filters work, for the lobbying panel rebuild (his "Rebuild it", 2026-12-12).

ops 7565 hit the anonymous throttle (15 requests a minute) before the filter checks ran. This repeats them slowly
(one request every 5 s): posted-after with a date and with a date-time, ordering by posted time, filing type,
client name, and the shape of one quarterly report and one registration. Writes only this report.
"""
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7567_lda_filters_probe"
API = "https://lda.gov/api/v1/"
UA = "JustHodl lobbying reader (personal research)"


def get(path):
    time.sleep(5)
    t0 = time.time()
    req = urllib.request.Request(API + path, headers={"User-Agent": UA, "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=90) as r:
            return r.status, json.loads(r.read()), time.time() - t0
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300].decode("utf-8", "replace"), time.time() - t0
    except Exception as e:  # noqa: BLE001
        return None, str(e)[:200], time.time() - t0


def brief(b):
    if not isinstance(b, dict):
        return str(b)[:200]
    res = b.get("results") or []
    rows = [(x.get("filing_type"), x.get("filing_year"), x.get("filing_period"), (x.get("dt_posted") or "")[:19],
             (x.get("client") or {}).get("name"), x.get("income"), x.get("expenses")) for x in res[:4]]
    return f"count {b.get('count')}, next {str(b.get('next'))[:160]}, first rows {rows}"


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7567 - lda.gov filters probe")
        tests = [
            "filings/?filing_dt_posted_after=2026-12-10&ordering=dt_posted",
            "filings/?filing_dt_posted_after=2026-12-10T12:00:00&ordering=dt_posted",
            "filings/?filing_dt_posted_after=2026-12-10&ordering=dt_posted&page=2",
            "filings/?filing_dt_posted_after=2026-10-01&ordering=-dt_posted",
            "filings/?filing_year=2026&filing_period=third_quarter&filing_type=Q3",
            "filings/?filing_year=2026&filing_period=third_quarter&ordering=dt_posted",
            "filings/?client_name=alphabet&filing_year=2026",
            "filings/?filing_year=2026&filing_period=fourth_quarter",
            "filings/?filing_year=2025&filing_period=third_quarter",
            "constants/filing/lobbyingactivityissues/",
        ]
        for t in tests:
            st, b, dt = get(t)
            r.log(f"{t} -> {st} {dt:.1f}s | {brief(b) if not t.startswith('constants') else str(b)[:600]}")
        r.section("one quarterly report, keys")
        st, b, dt = get("filings/?filing_year=2026&filing_period=third_quarter&filing_type=Q3")
        if isinstance(b, dict) and b.get("results"):
            x = b["results"][0]
            r.log(f"keys {sorted(x)}")
            r.log(f"registrant keys {sorted((x.get('registrant') or {}))}")
            r.log(f"client keys {sorted((x.get('client') or {}))}")
            la = (x.get("lobbying_activities") or [{}])[0]
            r.log(f"activity keys {sorted(la)}; code {la.get('general_issue_code')} {la.get('general_issue_code_display')}; desc {str(la.get('description'))[:200]}")
        r.ok("probe done")


if __name__ == "__main__":
    main()
