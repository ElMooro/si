"""Offline tests for justhodl-private-markets: synthetic Form D and BDC zips, no network, no AWS."""
import io
import os
import sys
import zipfile
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import lambda_function as L  # noqa: E402


def tsv(rows):
    return "\n".join("\t".join(r) for r in rows) + "\n"


def formd_zip():
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        z.writestr("2026Q3_d/FORMDSUBMISSION.tsv", tsv([
            ["ACCESSIONNUMBER", "FILING_DATE", "SUBMISSIONTYPE", "TESTORLIVE"],
            ["a1", "05-SEP-2026", "D", "LIVE"], ["a2", "10-SEP-2026", "D", "LIVE"],
            ["a3", "11-SEP-2026", "D/A", "LIVE"], ["a4", "12-SEP-2026", "D", "TEST"],
            ["a5", "15-SEP-2025", "D", "LIVE"]]))
        z.writestr("2026Q3_d/ISSUERS.tsv", tsv([
            ["ACCESSIONNUMBER", "IS_PRIMARYISSUER_FLAG", "CIK", "ENTITYNAME", "STATEORCOUNTRY", "ENTITYTYPE", "YEAROFINC_VALUE_ENTERED"],
            ["a1", "YES", "0000123", "Acme Robots Inc", "CA", "Corporation", "2021"],
            ["a2", "YES", "456", "Blue Fund LP", "DE", "Limited Partnership", ""],
            ["a5", "YES", "789", "Old Co", "NY", "Corporation", ""]]))
        z.writestr("2026Q3_d/OFFERING.tsv", tsv([
            ["ACCESSIONNUMBER", "INDUSTRYGROUPTYPE", "INVESTMENTFUNDTYPE", "ISAMENDMENT", "TOTALOFFERINGAMOUNT", "TOTALAMOUNTSOLD", "TOTALNUMBERALREADYINVESTED", "MINIMUMINVESTMENTACCEPTED"],
            ["a1", "Other Technology", "", "false", "20000000", "12,000,000", "14", "0"],
            ["a2", "Pooled Investment Fund", "Private Equity Fund", "false", "Indefinite", "300000000", "40", "250000"],
            ["a3", "Biotechnology", "", "true", "5000000", "1000000", "3", "0"],
            ["a4", "Biotechnology", "", "false", "5000000", "999", "3", "0"],
            ["a5", "Other Technology", "", "false", "1000000", "6000000", "2", "0"]]))
    return b.getvalue()


def bdc_zip():
    head = ["adsh", "cik", "name", "ddate", "qtrs", "form", "filed", "period", "Industry Sector Axis", "Investment, Identifier Axis",
            "Investment Type Axis", "Investment Interest Rate", "Investment, Basis Spread, Variable Rate", "Investment Owned, Cost", "Investment Owned, Fair Value"]
    rows = [head,
            ["x1", "0001", "Alpha BDC", "20260930", "0", "10-Q", "20261105", "20260930", "Software [Member]", "Loan A", "First lien", "0.11", "0.055", "100", "99"],
            ["x1", "0001", "Alpha BDC", "20260930", "0", "10-Q", "20261105", "20260930", "Software [Member]", "Loan A", "First lien", "0.11", "0.055", "100", "99"],
            ["x1", "0001", "Alpha BDC", "20260930", "0", "10-Q", "20261105", "20260930", "Retail [Member]", "Loan B", "First lien", "0.12", "0.065", "100", "70"],
            ["x1", "0001", "Alpha BDC", "20251231", "0", "10-Q", "20261105", "20260930", "Retail [Member]", "Loan B", "First lien", "0.12", "0.065", "100", "95"],
            ["x1", "0001", "Alpha BDC", "20260930", "0", "10-Q", "20261105", "20260930", "Retail [Member]", "", "", "", "", "200", "169"]]
    for i in range(5):
        rows.append(["y%d" % i, str(10 + i), "Beta %d" % i, "20260930", "0", "10-Q", "20261110", "20260930", "Health [Member]", "Loan", "", "", "0.05", "50", "50"])
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        z.writestr("datasets/soi.tsv", tsv(rows))
        z.writestr("datasets/sub.tsv", "adsh\n")
    return b.getvalue()


def test_formd():
    p = L.formd_part(formd_zip())
    m = p["monthly"]["2026-09"]
    assert m["Technology"][0] == 1 and m["Technology"][1] == 12e6, m
    assert m["Private equity funds"][0] == 1 and m["Private equity funds"][2] == 0, m      # "Indefinite" offered stays out
    assert m["Health care"][3] == 1 and m["Health care"][0] == 0, m                        # amendment counted apart, test filing ignored
    now = datetime(2026, 10, 1, tzinfo=timezone.utc)
    fd = L.build_formd([p], now)
    assert fd["last_month"] == "2026-09" and fd["year_change"]["notices_pct"] == 100.0, fd["year_change"]
    assert fd["largest_fund_raises_90d"][0][1] == "Blue Fund LP" and fd["largest_company_raises_90d"][0][2] == "123"
    print("ok formd")


def test_bdc():
    p = L.bdc_part(bdc_zip())
    f = p["filings"]["x1"]
    assert f["n"] == 2 and f["cost"] == 200 and f["fv"] == 169, f   # duplicate and prior-period rows and blank identifiers dropped
    assert f["b80"] == 100 and f["b90"] == 100
    bd = L.build_bdc([p])
    q = bd["quarters"][-1]
    assert q[0] == "2026-09" and q[1] == 6 and q[3] == 450 and q[4] == 419, q
    assert bd["bdcs"][0][0] == "Alpha BDC" and bd["industries"][0][0] in ("Health", "Software", "Retail")
    assert abs(q[7] - 22.22) < 0.01, q
    print("ok bdc")


def test_bdc_old_labels():
    """Files before mid-2026 label cost and fair value 'Adjusted cost basis' / 'Initial fair value of Investment'."""
    head = ["adsh", "cik", "name", "ddate", "form", "filed", "period", "Investment, Identifier Axis", "Investment Owned, Cost",
            "Investment Owned, Fair Value", "Adjusted cost basis", "Initial fair value of Investment",
            "Investment, Industry Sector [Extensible Enumeration]"]
    rows = [head,
            ["o1", "1", "Old BDC", "20250331", "10-Q", "20250505", "20250331", "Loan A", "", "", "100", "70", "http://fasb.org/us-gaap/2024#SoftwareMember"],
            ["o1", "1", "Old BDC", "20250331", "10-Q", "20250505", "20250331", "Loan B", "50", "50", "", "", ""]]
    import io as _io, zipfile as _zf
    b = _io.BytesIO()
    with _zf.ZipFile(b, "w") as z:
        z.writestr("soi.tsv", "\n".join("\t".join(r) for r in rows))
    f = L.bdc_part(b.getvalue())["filings"]["o1"]
    assert f["n"] == 2 and f["cost"] == 150 and f["fv"] == 120 and f["b80"] == 100, f
    assert "Software" in f["ind"], f["ind"]
    print("ok bdc old labels")


def test_reading():
    now = datetime(2026, 10, 1, tzinfo=timezone.utc)
    s = L.reading(L.build_formd([L.formd_part(formd_zip())], now), L.build_bdc([L.bdc_part(bdc_zip())]))
    assert "BDC loans" in s and "notices" in s, s
    print("ok reading")


def test_sector():
    assert L.sector_of("Pooled Investment Fund", "Venture Capital Fund") == "Venture capital funds"
    assert L.sector_of("Pooled Investment Fund", "Hedge Fund") == "Hedge funds"
    assert L.sector_of("Commercial Banking", "") == "Banks and finance"
    assert L.sector_of("Restaurants", "") == "Other companies"
    print("ok sector")


if __name__ == "__main__":
    test_formd()
    test_bdc()
    test_bdc_old_labels()
    test_reading()
    test_sector()
