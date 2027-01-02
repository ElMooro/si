"""Tests for justhodl-etf-global's readers. Run: python run_tests.py"""
import gzip
import io
import os
import sys
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import eg_read as R  # noqa: E402


def test_an_identifier_is_told_by_its_shape_and_a_ticker_or_a_date_is_not():
    for v in ("037833100", "US0378331005", "BBG000B9XRY4", "78462F103"):
        assert R.id_shaped(v), v
    for v in ("AAPL", "SPY", "2026-11-27", "20261127", "11/27/2026", "728.140359", "1066682116", "", None, "BRK.B", "Equity"):
        assert not R.id_shaped(v), v


def test_a_row_is_handed_on_without_any_identifier():
    names = ["as_of_date", "composite_ticker", "constituent_ticker", "constituent_name", "weight", "market_value", "cusip", "isin", "figi", "sedol", "security_identifier"]
    row = ["2026-11-27", "SPY", "AAPL", "Apple Inc", "7.1", "55123456789.12", "037833100", "US0378331005", "BBG000B9XRY4", "2046251", "X1"]
    out = R.safe_row(names, row)
    assert out == {"as_of_date": "2026-11-27", "composite_ticker": "SPY", "constituent_ticker": "AAPL", "constituent_name": "Apple Inc", "weight": "7.1", "market_value": "55123456789.12"}
    # a file with no line of names: a value shaped like an identifier is still left out
    bare = R.safe_row(None, ["2026-11-27", "SPY", "037833100", "Apple Inc"])
    assert bare == {"col1": "2026-11-27", "col2": "SPY", "col4": "Apple Inc"}
    assert [c for c in names if R.SECRET_COL.search(c)] == ["cusip", "isin", "figi", "sedol", "security_identifier"]


def test_a_part_of_a_file_is_read_whatever_wraps_it():
    text = "date|ticker|shares\n2026-11-27|SPY|1066682116\n2026-11-27|IVV|900000000\n"
    assert R.as_text(text.encode()) == text and R.as_text(gzip.compress(text.encode())) == text
    assert R.as_text(gzip.compress(text.encode() * 4000)[:900]).startswith("date|ticker|shares")           # a gzip stream cut by a byte range gives what it holds
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("a.csv", text)
    assert R.as_text(buf.getvalue()) == text and R.as_text(buf.getvalue()[:40]) == ""                      # a cut zip has no directory: nothing, not a crash
    rows, d = R.rows_of(text)
    assert d == "|" and rows[0] == ["date", "ticker", "shares"] and R.is_names(rows[0]) and not R.is_names(rows[1])
    assert R.rows_of("2026-11-27,SPY,1\n")[1] == "," and R.rows_of("") == ([], ",")
    tail, _d = R.rows_of("7|x\n2026-11-25|SPY|1\n2026-11-27|SPY|2\n2026-11-27|IVV|3\n", drop_first=True)   # the end of a file starts mid-line
    assert R.dates_in(tail) == {"2026-11-25": 1, "2026-11-27": 2}


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
