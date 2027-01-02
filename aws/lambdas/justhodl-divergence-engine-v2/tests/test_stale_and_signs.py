"""A pair with a leg that stopped is marked stale and leaves the ranking; the two dollar-quoted pairs carry the right
sign (2026-12-23: 11 of 71 pairs used figures from 2023 to 2025 and were called normal)."""
import ast
import pathlib
import statistics
from datetime import date, datetime, timedelta, timezone

SRC = pathlib.Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"
TODAY = date(2026, 12, 23)


def load():
    keep = [n for n in ast.parse(SRC.read_text(encoding="utf-8")).body
            if (isinstance(n, ast.FunctionDef) and n.name in ("latest_z_score", "leg_age", "compute_divergence"))
            or (isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") in ("Z_FLAG_THRESHOLD", "Z_EXTREME_THRESHOLD", "RELATIONSHIPS"))]
    ns = {"statistics": statistics, "datetime": datetime, "timezone": timezone}
    exec(compile(ast.Module(body=keep, type_ignores=[]), str(SRC), "exec"), ns)
    return ns


def series(last, step, n=40, slope=1.0):
    return [{"date": (last - timedelta(days=step * (n - 1 - i))).isoformat(), "value": 100 + slope * i + (i % 3)} for i in range(n)]


def run(ns, a, b, polarity=1):
    rel = ("x", "X", ("fred", "A"), ("etf", "B"), polarity, "fx", "", 60)
    return ns["compute_divergence"](rel, {("fred", "A"): a, ("etf", "B"): b}, TODAY)


def test_a_stopped_leg_makes_the_pair_stale():
    ns = load()
    dead = run(ns, series(date(2024, 3, 1), 30), series(TODAY, 1))
    assert dead["status"] == "stale" and dead["stale_legs"][0]["series"] == "A" and dead["divergence_z"] is not None
    assert run(ns, series(TODAY, 1), series(date(2025, 1, 8), 1))["status"] == "stale"


def test_normal_publication_delays_are_not_stale():
    ns = load()
    for last, step in ((date(2026, 12, 15), 1), (date(2026, 12, 5), 7), (date(2026, 9, 1), 30), (date(2026, 7, 1), 91)):
        got = run(ns, series(last, step), series(TODAY, 1))
        assert got["status"] != "stale" and got["stale_legs"] == [], (last, step)


def test_one_strong_dollar_is_not_a_gap():
    ns = load()
    signs = {r[0]: r[4] for r in ns["RELATIONSHIPS"]}
    assert signs["eur_jpy_dxy"] == -1 and signs["krw_semis"] == -1
    euro, yen = series(TODAY, 1, slope=-1.0), series(TODAY, 1, slope=1.0)
    assert abs(run(ns, euro, yen, signs["eur_jpy_dxy"])["divergence_z"]) < 0.5 < 3 < abs(run(ns, euro, yen, 1)["divergence_z"])


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            fn(); print("ok", name)
