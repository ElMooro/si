"""A Form 4 line that the banked feed repeats counts once, in every engine that adds the feed up."""
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "aws/shared"))
import insider_feed as F  # noqa: E402

REAL = json.loads((ROOT / "aws/lambdas/justhodl-insider-cluster-scanner/tests/fixtures/insider_feed.json").read_text(encoding="utf-8"))["rows"]


def test_real_rows_that_sat_in_several_day_files_and_under_three_tickers():
    out = F.fold(REAL)
    whole = {json.dumps({k: v for k, v in r.items() if k != "symbol"}, sort_keys=True) for r in REAL}
    assert len(REAL) == 175 and len(out) == len(whole) < 60, (len(out), len(whole))
    gt = [r for r in out if r["companyCik"] == "0001567892"]
    assert gt and {r["symbol"] for r in gt} == {"MNK"}, "a company's old tickers are not three companies"


def row(**k):
    return dict({"symbol": "AAA", "companyCik": "0000000007", "reportingName": "Jane Doe", "reportingCik": "11", "transactionType": "P-Purchase",
                 "transactionDate": "2026-12-01", "securitiesTransacted": 100, "price": 10, "securitiesOwned": 1000, "url": "https://www.sec.gov/a/1"}, **k)


def test_real_separate_purchases_all_stay():
    lots = [row(), row(securitiesOwned=1100), row(transactionDate="2026-12-02"), row(reportingCik="12", reportingName="Bob Roe", securitiesOwned=500, url="https://www.sec.gov/a/2"), row(transactionType="S-Sale")]
    assert F.fold(lots) == lots
    no_count = [row(securitiesTransacted=None), row(securitiesTransacted=None)]
    assert F.fold(no_count) == no_count, "with no share count there is nothing to compare"


def test_one_joint_filing_is_one_buyer_and_an_amendment_is_not_a_second_purchase():
    assert F.fold([row(), row(reportingCik="12", reportingName="Fund GP")]) == [row()]
    assert F.fold([row(), row(url="https://www.sec.gov/a/9")]) == [row()]


def test_the_ticker_the_book_knows_is_kept():
    r = [row(symbol="OLDQ"), row(symbol="NEW")]
    assert F.fold(r, known=lambda s: s == "NEW")[0]["symbol"] == "NEW" and r[0]["symbol"] == "OLDQ"


def test_every_engine_that_adds_the_banked_feed_up_counts_lines_once():
    for fn in ("insider-radar", "insider-sell-cluster", "insider-buyback-confluence", "ignition"):
        src = (ROOT / f"aws/lambdas/justhodl-{fn}/source/lambda_function.py").read_text(encoding="utf-8")
        assert "insider_feed.fold(" in src, fn
