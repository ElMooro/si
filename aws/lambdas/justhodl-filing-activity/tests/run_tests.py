"""Offline tests for justhodl-filing-activity: a synthetic master index and nightly JSON, no network, no AWS."""
import gzip
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import lambda_function as L  # noqa: E402

HEAD = "Description: Master Index\n\n\nCIK|Company Name|Form Type|Date Filed|Filename\n" + "-" * 80 + "\n"


def idx(lines):
    return gzip.compress((HEAD + "\n".join(lines) + "\n").encode("latin-1"))


def test_idx_and_build():
    a = idx(["320193|APPLE INC|8-K|2025-05-02|x", "320193|APPLE INC|8-K|2025-05-09|x", "999|SMALL CO|NT 10-K|2025-05-03|x",
             "999|SMALL CO|10-K|2025-05-20|x", "998|OTHER|8-K/A|2025-05-20|x", "997|FUND|D|2025-04-01|x"])
    pa = L.count_rows(L.idx_rows(a))
    assert pa["monthly"]["2025-05"]["events"] == 2 and pa["filers_8k"]["2025-05"] == 1, pa
    assert "events" not in pa["monthly"].get("2025-06", {}) and pa["all"]["2025-05"] == 5
    js = gzip.compress(json.dumps({"filings": [{"cik": "0000320193", "company": "APPLE INC", "form": "8-K", "date": "2026-05-04"},
                                               {"cik": "0000000999", "company": "SMALL CO", "form": "NT 10-K", "date": "2026-05-04"},
                                               {"cik": "0000000999", "company": "SMALL CO", "form": "NT 10-K", "date": "2026-05-04"},
                                               {"cik": "0000000999", "company": "SMALL CO", "form": "15-12G", "date": "2026-05-06"}]}).encode())
    pb = L.count_rows(L.json_rows(js))
    assert pb["monthly"]["2026-05"]["late_annual"] == 2 and len([w for w in pb["watch"] if w[4] == "late_annual"]) == 1, pb
    now = datetime(2026, 6, 15, tzinfo=timezone.utc)
    d = L.build([pa, pb], now, {"map": {"320193": "AAPL", "999": "SMLL"}}, {"AAPL"})
    assert d["first_month"] == "2025-04" and d["last_month"] == "2026-05", d["first_month"]
    yc = d["year_change"]
    assert yc["through"] == "2026-05" and yc["events"]["last_3m"] == 1 and yc["events"]["year_before_3m"] == 2 and yc["events"]["change_pct"] == -50.0, yc
    w = d["watch"]["dereg"]
    assert w and w[0][2] == "SMLL" and w[0][1] == "SMALL CO", w
    assert "company event filings" in L.reading(d)
    print("ok build")


def test_groups():
    assert L.FORM_GROUP["SCHEDULE 13D"] == "activist" and L.FORM_GROUP["424B4"] == "ipo_priced"
    assert len(set(L.FORM_GROUP)) == sum(len(g[2]) for g in L.GROUPS), "a form sits in two groups"
    print("ok groups")


if __name__ == "__main__":
    test_idx_and_build()
    test_groups()
