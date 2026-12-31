"""Pure tests of bk_build (no network)."""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import bk_build as B  # noqa: E402


def hit(d, cik, items=("1.03", "9.01"), form="8-K", name="LESLIE'S, INC.  (LESLQ)  (CIK 0001821806)", sic="5990", adsh=None):
    return {"file_date": d, "form": form, "items": list(items), "ciks": [cik.zfill(10)], "display_names": [name], "sics": [sic], "biz_states": ["AZ"], "adsh": adsh or (cik + d)}


def test_parse_keeps_only_original_8k_with_item_103():
    f = B.parse_hit(hit("2026-12-28", "1821806"))
    assert f["n"] == "Leslie'S, Inc." or f["n"].lower().startswith("leslie"), f
    assert f["t"] == "LESLQ" and f["cik"] == "1821806" and f["sec"] == "Retail and restaurants"
    assert B.parse_hit(hit("2026-12-28", "1", form="8-K/A")) is None
    assert B.parse_hit(hit("2026-12-28", "1", items=("8.01", "9.01"))) is None
    assert B.parse_hit(hit("2026-12-11", "1355848", name="Kartoon Studios, Inc.  (TOON)  (CIK 0001355848)", sic="7812"))["sec"] == "Media and telecom"
    assert B.sector("2834") == "Biotech and drugs" and B.sector("1311") == "Energy" and B.sector("") == "Other"


def test_cases_count_a_company_once_in_two_years():
    fs = [B.parse_hit(hit(d, "7")) for d in ("2020-01-10", "2020-03-01", "2023-05-01")] + [B.parse_hit(hit("2020-02-01", "8", sic="2834"))]
    c = B.new_cases(fs)
    assert [x["d"] for x in c] == ["2020-01-10", "2020-02-01", "2023-05-01"]
    rows = B.monthly(c, "2019-01", "2023-06")
    assert rows[-1]["s12"] == 1 and rows[[r["m"] for r in rows].index("2020-12")]["s12"] == 2


def test_warn_test_and_build():
    ms = B.months("2004-09", "2026-11")
    fs = []
    for i, m in enumerate(ms):
        k = 30 if m[:4] in ("2008", "2019", "2021") else 5
        for j in range(k):
            fs.append(B.parse_hit(hit(m + "-15", "%d%04d" % (i + 1, j), sic="2834" if j % 2 else "5812")))
    spx, v = {}, 100.0
    for m in B.months("2006-01", "2026-12"):
        spx[m] = v
        y = m[:4]
        v *= 0.97 if y in ("2009", "2020", "2022") else 1.01
    doc = B.build(fs, spx, date(2026, 12, 31))
    assert doc["counts"]["cases"] == len(fs) and doc["years"][0]["y"] == 2004
    assert doc["sectors"][0]["sec"] in ("Biotech and drugs", "Retail and restaurants")
    t = doc["test"]
    assert t["verdict"] == "held up in both periods", t
    assert "public companies told the SEC" in doc["read"]


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
