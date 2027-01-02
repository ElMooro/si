"""The record is every week the rule fired, not a hand-picked list of market lows (2026-12-23)."""
import json
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))


class _Any:
    def __getattr__(self, name):
        return _Any()

    def __call__(self, *a, **k):
        return _Any()


sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: _Any(), resource=lambda *a, **k: _Any())
sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "test")
sys.modules.pop("lambda_function", None)
import lambda_function as L  # noqa: E402


from datetime import date, timedelta

F = ["date", "spx", "vix", "vix3m", "vvix", "vix9d"]


def weeks(fires, n=120):
    d0, out = date(2022, 1, 7), []
    for i in range(n):
        hot = i in fires
        out.append([(d0 + timedelta(days=7 * i)).isoformat(), 4000.0 + 10 * i, 40.0 if hot else 15.0, 32.0 if hot else 18.0,
                    150.0 if hot else 90.0, 45.0 if hot else 13.0])
    return {"fields": F, "weekly": out}


def test_the_rule_finds_its_own_dates():
    rows, since = L.rule_record(weeks({10, 12, 40, 118}))
    assert [r["date"] for r in rows] == ["2022-03-18", "2022-10-14", "2024-04-12"] and since == "2022-01-07"
    assert rows[0]["fwd_1m_pct"] == round(50 / 4100 * 100, 2) and rows[-1]["fwd_3m_pct"] is None
    f = L.summarise_forwards(rows)
    assert f["1m"]["n"] == 2 and f["1m"]["win_rate_pct"] == 100.0


def test_no_record_gives_no_figures():
    rows, since = L.rule_record({})
    f = L.summarise_forwards(rows)
    assert rows == [] and since is None and f["1m"]["return_pct"] is None and f["1m"]["n"] == 0
    for state in ("NULL", "WARM", "ARMED", "FIRED"):
        assert L.build_why_now(state, {}, dict(f, since=None))
        assert L.build_trade_ticket(state, 700, f)


def test_the_words_do_not_promise_an_edge():
    rows, _ = L.rule_record(weeks({10, 40}))
    f = dict(L.summarise_forwards(rows), since="2022")
    text = L.build_why_now("NULL", {"vix": 17, "vix3m": 20, "vix9d": 15}, f)
    assert "2 times since 2022" in text and "extraordinary" not in text


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
