"""Momentum heat map and money flow heat map (Khalid, 2026-12-14: "add Momentum heatmap that shows sectors and stocks
with most and least momentum also add another heatmap for stocks and etfs ... money flowing in and flowing out")."""
from __future__ import annotations

import gzip
import importlib.util
import json
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "aws/lambdas/justhodl-market-map/source"
NY = ZoneInfo("America/New_York")


def _mod():
    if str(SRC) not in sys.path:
        sys.path.insert(0, str(SRC))
    spec = importlib.util.spec_from_file_location("heat_extras", SRC / "heat_extras.py")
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
        self.objs, self.put, self.meta = objs, {}, {}

    def get_object(self, Bucket, Key):
        if Key not in self.objs:
            raise KeyError(Key)
        return {"Body": _Body(self.objs[Key])}

    def head_object(self, Bucket, Key):
        if Key in self.meta:
            return {"Metadata": self.meta[Key], "LastModified": datetime(2026, 12, 14)}
        if Key in self.objs:
            return {"Metadata": {}, "LastModified": datetime(2026, 12, 12)}
        raise KeyError(Key)

    def put_object(self, Bucket, Key, Body, Metadata=None, **k):
        self.put[Key] = json.loads(Body)
        self.meta[Key] = Metadata or {}


COLS = ["t", "name", "kind", "cls", "sector", "industry", "mcap", "adv", "sp", "c", "x1", "x5", "x21", "x63", "x126", "rs", "rsp", "p52", "ma", "why"]


def _strength():
    r = lambda t, kind, sec, ind, mc, adv, sp, rs, rsp, why=None: [t, t, kind, "stock" if kind == "stock" else "equity_etf", sec, ind, mc, adv, sp,
                                                                  100.0, 0.5, 1.0, 2.0, 3.0, 4.0, rs, rsp, 80.0, 3, why]
    rows = [r("AAA", "stock", "Technology", "Software", 2e12, 1e9, 1, 90.0, 85.0),
            r("BBB", "stock", "Technology", "Software", 5e8, 1e7, 1, 10.0, 20.0),      # small but in the S&P 500: kept
            r("CCC", "stock", "Energy", "Oil", 5e8, 1e7, 0, 50.0, 50.0),               # small, not in the index: left out
            r("DDD", "stock", "Energy", "Oil", 3e9, 1e7, 0, 40.0, 45.0, "pinned"),     # set aside by the desk: left out
            r("EEE", "etf", "Financial Services", "", None, 6e6, 0, 70.0, 60.0),
            r("FFF", "etf", "Financial Services", "", None, 1e6, 0, 70.0, 60.0)]       # thin ETF: left out
    return {"as_of": "2026-12-11", "generated_at": "x", "cols": COLS, "rows": rows,
            "benchmark": {"ticker": "SPY", "c": 100.0, "h_ret": {"d": 0.25, "w": 1.0, "m": 2.0, "q": 3.0, "h": 4.0, "y": 5.0}}}


def _etfs():
    cols = ["t", "n", "cls", "cat", "focus", "lev", "bear", "aum", "score", "verdict", "tape", "w1", "w5", "w20", "w60", "p5", "p20", "inst_net", "fund_net"]
    rows = [["SPY", "SPDR", "Equity", "Size and Style", "Large Cap", None, None, 7e11, -50.0, "STRONG SELLING", -70.0, -3e9, -1e10, -4e9, 1e10, -1.4, -0.6, -2e10, -2e8],
            ["VOO", "Vanguard", "Equity", "Size and Style", "Large Cap", None, None, 1e12, 30.0, "BUYING", 10.0, 9e9, 1.7e10, 5e10, None, 1.6, 4.8, 1e10, 2e9],
            ["EEE", "E fund", "Fixed Income", "Broad Debt", None, None, None, 2e9, 5.0, "MIXED", 0.0, 1e7, 2e7, 4e7, None, 1.0, 2.0, None, None],
            ["TQQQ", "Geared", "Equity", "Size and Style", None, 3.0, None, 2e10, 0.0, "MIXED", 0.0, 0, 0, 9e10, None, 0, 450.0, None, None]]
    return {"as_of": "2026-12-11", "columns": cols, "rows": rows}


def _stocks():
    cols = ["t", "n", "sec", "ind", "mcap", "score", "prev_score", "verdict", "n_legs", "n_buy", "n_sell", "tape", "d21", "inst_net", "inst_dh", "fund_net",
            "ins_net", "etf20", "stakes_new", "si_chg", "sh_yoy", "marks"]
    rows = [["AAA", "A", "Technology", "Software", 2e12, 45.0, 30.0, "STRONG BUYING", 5, 4, 1, 60.0, 10.0, 5e9, 2.0, 1e9, -1e6, 2e9, 0, None, -1.0, None],
            ["BBB", "B", "Technology", "Software", 5e8, -45.0, -40.0, "STRONG SELLING", 5, 0, 4, -60.0, -9.0, -1e8, -3.0, None, None, None, 0, 1.0, 0.5, None],
            ["CCC", "C", "Energy", "Oil", 5e8, 10.0, 10.0, "MIXED", 3, 1, 1, 0.0, 0.0, None, None, None, None, None, 0, None, None, None]]
    return {"as_of": "2026-12-11", "generated_at": "x", "columns": cols, "rows": rows}


def _today(session, stamp_ny):
    ms = int(stamp_ny.timestamp() * 1000)
    rows = {"SPY": [0, 0, 0, 101.0, 0, None, ms], "AAA": [0, 0, 0, 110.0, 0, None, ms]}
    rows.update({"Z%04d" % i: [0, 0, 0, 1.0, 0, None, ms] for i in range(1100)})
    return gzip.compress(json.dumps({"session": session, "as_of": "t", "fields": ["o", "h", "l", "c", "v", "vw", "updated_ms"], "rows": rows}).encode())


def _s3(m, session="2026-12-14"):
    return _S3({m.STRENGTH_KEY: json.dumps(_strength()).encode(), m.SM_ETFS_KEY: json.dumps(_etfs()).encode(),
                m.SM_STOCKS_KEY: json.dumps(_stocks()).encode(),
                "data/warm/polygon-full/today.json.gz": _today(session, datetime(2026, 12, 14, 11, 0, tzinfo=NY))})


def test_momentum_keeps_the_index_and_big_names_drops_set_aside_and_thin_rows():
    m = _mod()
    s3 = _s3(m)
    m.build_momentum(s3)
    out = s3.put[m.MOM_KEY]
    t = {x["t"]: x for x in out["tiles"]}
    assert set(t) == {"AAA", "BBB", "EEE"}
    assert t["AAA"]["drs"] == 5.0 and t["BBB"]["drs"] == -10.0
    assert t["AAA"]["d"] == 10.0 and t["AAA"]["vd"] == 9.0          # today's move from today's bar, and against SPY
    assert t["BBB"]["d"] is None and t["BBB"]["stale"]               # no trade today: blank, never yesterday's move
    assert t["EEE"]["g1"] == "Fixed Income" and t["EEE"]["sz"] == 2000   # ETF grouped by its class, sized by fund ($M)
    assert out["lists"]["most"][0] == "AAA" and out["lists"]["least"][0] == "BBB"
    assert out["benchmark"]["sp500_median_rs"] == 50.0


def test_money_flow_totals_leave_geared_funds_out_and_rebuild_only_on_new_inputs():
    m = _mod()
    s3 = _s3(m)
    assert m.build_flows(s3) == (2, 4)
    out = s3.put[m.FLOW_KEY]
    c = out["concentration"]
    assert c["etf_inflow_20"] == 50040.0 and c["etf_outflow_20"] == -4000.0     # $M; TQQQ's $90B left out
    assert out["lists"]["etf_in"][0] == "VOO" and out["lists"]["etf_out"] == ["SPY"]
    assert out["lists"]["stock_buy"][0] == "AAA" and out["lists"]["stock_sell"][0] == "BBB"
    assert out["benchmark"]["buying"] == 1 and out["benchmark"]["selling"] == 1
    assert {s["t"] for s in out["stocks"]} == {"AAA", "BBB"}
    assert m.build_flows(s3) is None                                              # nothing changed: no rewrite


def test_pages_exist_and_read_their_documents():
    for page, doc in (("momentum-map.html", "data/momentum-map.json"), ("money-flow-map.html", "data/money-flow-map.json")):
        s = (ROOT / page).read_text()
        assert doc in s and "S&amp;P 500" in s and "/sidebar.js" in s
