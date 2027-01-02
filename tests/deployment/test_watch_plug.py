"""The engines that take his watchlists into their score ask for a reading that the daily run tests, and leave without it unharmed."""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TAKERS = (("crisis-scorecard", "crisis-score"), ("canary-warroom", "canaries"), ("decision-desk", "decisions"), ("regime-verdict", "regime-verdict"))


def _engine(name):
    return (ROOT / ("aws/lambdas/justhodl-%s/source/lambda_function.py" % name)).read_text(encoding="utf-8")


def test_the_targets_are_tested_ones():
    table = (ROOT / "scripts/watch_barometers/plug.py").read_text(encoding="utf-8")
    for engine, target in TAKERS:
        s = _engine(engine)
        assert "import watch_plug" in s and '"%s"' % target in s, engine
        row = next(x for x in table.splitlines() if x.startswith('    ("%s",' % target))
        assert row.rstrip(",").endswith('"in")'), row
    assert table.count('"in"),') == len(TAKERS)


def test_those_that_read_the_crisis_score_and_the_lists_count_them_once():
    for engine in ("alarm-board", "buy-check"):
        assert 'get("without_lists")' in _engine(engine), engine


def test_his_own_engine_is_left_alone():
    assert "watch_plug" not in "".join(p.read_text(encoding="utf-8") for p in (ROOT / "aws/lambdas/justhodl-khalid").rglob("*.py"))
