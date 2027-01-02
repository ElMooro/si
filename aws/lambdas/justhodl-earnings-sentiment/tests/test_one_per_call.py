"""One call is one record, under the company's main US line, and none is dated in the future."""
import importlib.util, sys, types
from datetime import date
from pathlib import Path
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
SRC = Path(__file__).resolve().parents[1] / "source"
sys.path[:0] = [str(SRC), str(SRC.parents[2] / "shared")]
sys.modules.setdefault("managed_secret", types.SimpleNamespace(managed_secret=lambda *a, **k: "x"))
sys.modules.setdefault("anthropic_shim", types.ModuleType("anthropic_shim"))
spec = importlib.util.spec_from_file_location("callpulse", SRC / "lambda_function.py")
L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)


def rec(s, name="Bank of America Corporation", d="2026-07-14", y=2026, q=2):
    return {"symbol": s, "name": name, "transcript_date": d, "fiscal_year": y, "quarter": q, "overall_sentiment": 80}


def test_listings_merge_and_a_wrong_date_goes():
    rows = [rec(s) for s in ("BAC-PM", "BAC.SW", "0Q16.L", "BAC", "BML-PJ")] + [rec("BAC", q=1, d="2026-04-14"), rec("DAKT", "Daktronics", "3009-08-25", 2010, 1)]
    out, repeats, bad = L.one_per_call(rows, date(2026, 12, 23))
    assert [r["symbol"] for r in out] == ["BAC", "BAC"] and repeats == 4 and bad == 1
    assert out[0]["also_listed_as"] == ["0Q16.L", "BAC-PM", "BAC.SW", "BML-PJ"]
    again, repeats, bad = L.one_per_call(out, date(2026, 12, 23))
    assert again == out and repeats == 0


def test_home_line_before_foreign_lines():
    assert sorted(["ERIBR.HE", "ERIXF", "ERIC", "ERCG.DE"], key=L.listing_order)[0] == "ERIC"
