import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "source"))
import tk_build as B  # noqa: E402


def t_build():
    docs = {
        "pick": {"rows": [{"t": "NVDA", "rank": 3, "traps": [], "sector": "Tech"}] + [{"t": "X%d" % i, "rank": 10 + i} for i in range(40)] + [{"t": "AAA", "rank": 50}]},
        "score": {"rows": [{"t": "NVDA", "score": 81.2, "read": "buy", "sue": 2.1, "sue_date": "2026-11-20"}]},
        "sell": {"rules": [{"id": "trend", "name": "Trend broke"}], "rows": [{"t": "NVDA", "v": "Hold", "why": "no rule fired", "fire": []}, {"t": "AAA", "v": "Sell", "why": "trend broke", "fire": ["trend"]}], "worked": {"stock": []}},
        "boom": {"industries": [["Semis", 90, 80]] + [["I%d" % i, 50, 50] for i in range(20)], "t": {"NVDA": 0, "AAA": 20, "AMD": 0, "AVGO": 0, "QCOM": 0, "INTC": 0}, "funds": {"SMH": [0]}},
        "hide": {"cols": ["t", "score", "worst", "ranked"], "rows": [["NVDA", 180.4, -60, True], ["XLU", 55, -30, True]]},
        "boom_x": {"fields": ["t", "score", "now"], "rows": [["NVDA", 71.2, "pump"]]},
        "style": {"factors": [{"t": "IVW", "n": "US large growth"}, {"t": "IVE", "n": "US large value"}], "rows": {"NVDA": [0.9, 0.1]},
                  "perf_cols": ["beta", "up", "down", "alpha", "ir", "sortino", "maxdd", "under"], "perf": {"NVDA": [2.0, 250, 150, 30, 0.9, 2.2, -66, 30]}},
        "rr": {"symbols": [{"s": "NVDA", "p_up3": 0.6, "omega3": 1.4, "picks": [{"src": "opportunity-finder", "test": {"big": 1}}]}]},
        "best": {"lists": {"asset": [{"t": "SPY", "name": "S&P"}]}, "picks": [{"t": "NVDA"}]},
        "finder": {"rows": [{"s": "NVDA", "p_target": 0.4}]},
        "etf": {"columns": ["ticker", "pct_of_shares_out", "n_funds"], "rows": [["NVDA", 21.34, 300]]},
        "ratios": {"tickers": {k: {"marketCap": c * 1e9, "priceToEarningsRatioTTM": pe, "returnOnEquityTTM": 0.2, "evToEBITDATTM": pe * 0.7} for k, c, pe in
                               (("NVDA", 4000, 50.0), ("AMD", 300, 90.0), ("AVGO", 1500, 40.0), ("QCOM", 200, 15.0), ("INTC", 100, -5.0))}},
        "verdicts": {"tools": [{"id": "vmq", "name": "VMQ", "verdict": "edge", "text": "beat"}, {"id": "sell", "verdict": "risk"}, {"id": "boomsigns", "verdict": "none"}]},
    }
    index, shards = B.build(docs, "2027-01-01")
    n = shards["N"]["NVDA"]
    assert n["pick"]["lean"] == 1 and n["sell"]["lean"] == 1 and n["boom"]["place"] == 1 and n["explosive"]["lean"] == -1
    assert n["style"]["mix"].startswith("US large growth 90%") and n["etf"]["pct"] == 21.3 and n["best"]["listed"]
    assert n["_sum"]["proven"] == 2 and n["_sum"]["up"] == 2 and n["score"]["lean"] == 1 and n["rr"]["from"] == ["opportunity-finder"], n["_sum"]
    c = n["comps"]
    pe = [m for m in c["m"] if m[0] == "P/E"][0]
    assert c["n"] == 5 and pe[1] == 50.0 and pe[2] == 45.0 and pe[3] == 62 and len(c["peers"]) == 4 and c["peers"][0][0] == "AVGO", c
    assert shards["I"]["INTC"]["comps"]["m"][0][1] is None
    assert shards["A"]["AAA"]["sell"]["fire"] == ["Trend broke"] and n["_sum"]["leaning"] >= 6
    assert shards["A"]["AAA"]["sell"]["lean"] == -1 and shards["A"]["AAA"]["pick"]["lean"] == -1 and shards["A"]["AAA"]["boom"]["lean"] == -1
    assert index["tools"]["pick"]["verdict"] == "edge" and "S" in index["shards"] and shards["S"]["SMH"]["boom"]["industry"] == "Semis"


for f in (t_build,):
    f()
print("ok 1 tests")
