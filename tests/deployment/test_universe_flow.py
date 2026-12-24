"""Fund flows from the ETF universe's daily files, in the shape the leaders and strength rows carry."""
import io
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "aws/shared"))
import universe_flow as U  # noqa: E402

COLS = ["date", "flow_usd", "shares", "nav", "source"]


def doc(n=30, **over):
    rows = [["2026-%02d-%02d" % (11 + i // 28, 1 + i % 28), 1000.0 * (i + 1), 10, 5.0, "issuer"] for i in range(n)]
    return dict({"t": "XLK", "aum": 1000000, "series_columns": COLS, "series": rows}, **over)


def test_windows_are_sums_of_the_newest_days():
    d = doc()
    f = U.universe_flow(d, "XLK", "2026-12-03")
    assert f["current"] and f["effective"] == "2026-12-02" and f["age_days"] == 1
    assert f["w1"] == {"usd": 30000, "pct_aum": 3.0, "start": "2026-12-02", "end": "2026-12-02"}
    assert f["w5"]["usd"] == sum(1000 * i for i in range(26, 31)) and f["w21"]["start"] == d["series"][-21][0]
    assert f["w63"] is None


def test_old_or_foreign_files_give_no_window():
    old = U.universe_flow(doc(), "XLK", "2026-12-20")
    assert not old["current"] and old["w1"] is None and old["w5"] is None
    assert U.universe_flow(doc(), "XLF", "2026-12-03") is None
    assert U.universe_flow({}, "XLK", "2026-12-03") is None
    gap = doc()
    gap["series"][-3][1] = None
    f = U.universe_flow(gap, "XLK", "2026-12-03")
    assert f["w1"] and f["w5"] is None


def test_read_takes_a_missing_file_as_no_answer():
    class S3:
        def get_object(self, Bucket, Key):
            if Key != "data/etf-universe/f/XLK.json":
                raise KeyError(Key)
            return {"Body": io.BytesIO(json.dumps(doc()).encode())}
    assert U.read(S3(), "b", "XLK", "2026-12-03")["current"] and U.read(S3(), "b", "ZZZ", "2026-12-03") is None


def test_both_engines_use_it():
    for e in ("leaders", "strength"):
        t = (ROOT / ("aws/lambdas/justhodl-%s/source/lambda_function.py" % e)).read_text(encoding="utf-8")
        assert "import universe_flow" in t and "universe_flow.read(" in t
