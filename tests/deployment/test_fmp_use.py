"""The daily count of FMP's data plan (scripts/fmp_use.py)."""
import importlib.util
import os

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
spec = importlib.util.spec_from_file_location("fmp_use", os.path.join(ROOT, "scripts", "fmp_use.py"))
U = importlib.util.module_from_spec(spec)
spec.loader.exec_module(U)


def test_lines_are_added_up_by_engine_and_endpoint():
    a, b = U.add_up({"x": ['[fmp-guard] use {"quote":[2,10,30]}\n', "other", '[fmp-guard] use {"quote":[1,1,1],"profile":[1,5,9]}', "[fmp-guard] use {broken"], "y": []})
    assert a == {"x": [4, 16, 40]} and b == {"quote": [3, 11, 31], "profile": [1, 5, 9]}


def test_the_alarm_counts_thirty_days_and_one_day():
    days = {"2027-01-%02d" % d: 2.0 for d in range(1, 31)}
    assert U.verdict(days, "2027-01-31")[0] is False
    assert U.verdict({**days, "2027-01-30": 4.5}, "2027-01-31")[0] is True                    # one day above the line
    assert U.verdict({"2027-01-%02d" % d: 3.9 for d in range(1, 31)}, "2027-01-31")[0] is False  # 117 GB
    assert U.verdict({**{"2026-12-%02d" % d: 50.0 for d in range(1, 10)}, **days}, "2027-01-31")[0] is False      # older days have left the window
    assert "0.00 GB" in U.verdict({}, "2027-01-31")[1]


if __name__ == "__main__":
    test_lines_are_added_up_by_engine_and_endpoint()
    test_the_alarm_counts_thirty_days_and_one_day()
    print("ok")
