"""Industry leaders heat map (Khalid, 2026-12-14: "Add another heatmaps that show each industry leaders")."""
from __future__ import annotations

import gzip
import importlib.util
import json
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
NY = ZoneInfo("America/New_York")


def _mod():
    spec = importlib.util.spec_from_file_location("leaders_map", ROOT / "aws/lambdas/justhodl-market-map/source/leaders_map.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class _Body:
    def __init__(self, b):
        self.b = b

    def read(self):
        return self.b


class _S3:
    def __init__(self, objs):
        self.objs, self.put = objs, {}

    def get_object(self, Bucket, Key):
        if Key not in self.objs:
            raise KeyError(Key)
        return {"Body": _Body(self.objs[Key])}

    def put_object(self, Bucket, Key, Body, **k):
        self.put[Key] = json.loads(Body)


def _leaders():
    row = lambda t, ind, mc, px, adr=False: {"ticker": t, "name": t + " Inc", "sector": "Technology", "industry": ind,
        "mcap": mc, "px": px, "adr": adr, "rank": 1, "rank_us": 1, "h": {"d": 1.0, "w": 2.0, "m": 3.0, "q": 4.0, "h": 5.0, "y": 6.0},
        "vs": {"d": 0.5, "w": 1.0, "m": 1.5, "q": 2.0, "h": 2.5, "y": 3.0}, "strength": 80.0, "ad": {"score": 20.0, "label": "ACCUMULATION"},
        "smart": {"verdict": "BUYING"}, "cross": {"type": "GOLDEN", "fresh": True}}
    return {"as_of": "2026-12-11", "generated_at": "x", "benchmark": {"ticker": "SPY", "px": 100.0, "h": {"d": 0.2, "w": 1.0}},
            "rows": [row("AAA", "Software", 2e12, 50.0), row("BRK-B", "Insurance", 1e12, 500.0), row("CCC", "Software", 1e10, 10.0)],
            "industries": [{"industry": "Software", "sector": "Technology", "mcap_usd": 2.01e12, "leader": "AAA"}]}


def _today(session, stamp_ny):
    ms = int(stamp_ny.timestamp() * 1000)
    rows = {"SPY": [0, 0, 0, 101.0, 0, None, ms], "AAA": [0, 0, 0, 55.0, 0, None, ms], "BRK.B": [0, 0, 0, 490.0, 0, None, ms]}
    rows.update({"Z%04d" % i: [0, 0, 0, 1.0, 0, None, ms] for i in range(1100)})
    return gzip.compress(json.dumps({"session": session, "as_of": "t", "fields": ["o", "h", "l", "c", "v", "vw", "updated_ms"], "rows": rows}).encode())


def test_day_change_comes_from_todays_bar_and_a_name_without_a_trade_is_blank():
    m = _mod()
    s3 = _S3({m.LEADERS_KEY: json.dumps(_leaders()).encode(),
              m.TODAY_KEY: _today("2026-12-14", datetime(2026, 12, 14, 11, 0, tzinfo=NY))})
    n, n_live, session = m.build(s3)
    out = s3.put[m.OUT_KEY]
    t = {x["t"]: x for x in out["tiles"]}
    assert (n, n_live, session) == (3, 2, "2026-12-14")
    assert t["AAA"]["d"] == 10.0 and t["AAA"]["vs_d"] == 9.0 and t["AAA"]["mc"] == round(2.2e12)
    assert t["BRK-B"]["d"] == -2.0                      # dash ticker found under the bar's dot form
    assert t["CCC"]["d"] is None and t["CCC"]["stale"]  # no trade today: blank, never last session's move
    assert t["AAA"]["m"] == 3.0 and out["benchmark"]["d"] == 1.0
    assert out["n_industries"] == 2


def test_without_a_newer_session_the_leaders_close_is_used():
    m = _mod()
    s3 = _S3({m.LEADERS_KEY: json.dumps(_leaders()).encode(),
              m.TODAY_KEY: _today("2026-12-11", datetime(2026, 12, 11, 11, 0, tzinfo=NY))})
    m.build(s3)
    out = s3.put[m.OUT_KEY]
    assert out["live"] is False and out["session"] == "2026-12-11"
    assert all(x["d"] == 1.0 and not x["stale"] for x in out["tiles"])
    assert out["benchmark"]["d"] == 0.2
