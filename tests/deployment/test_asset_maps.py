"""ETF, bond, commodity and crypto treemaps (Khalid, 2026-12-16: "In market cap - s&p500 treemap you should also add
etf, commodities, crypto, bonds to each their own heatmap")."""
from __future__ import annotations

import gzip
import importlib.util
import io
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "aws/lambdas/justhodl-market-map/source"


def _mod():
    if str(SRC) not in sys.path:
        sys.path.insert(0, str(SRC))
    spec = importlib.util.spec_from_file_location("asset_maps", SRC / "asset_maps.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class _S3:
    def __init__(self, objs):
        self.objs, self.put = objs, {}

    def get_object(self, Bucket, Key):
        if Key not in self.objs:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objs[Key])}

    def head_object(self, Bucket, Key):
        if Key not in self.objs:
            raise KeyError(Key)
        return {"LastModified": datetime(2026, 12, 16, 21, 53, tzinfo=timezone.utc)}

    def put_object(self, Bucket, Key, Body, **kw):
        self.put[Key] = json.loads(Body)


COLS = ["t", "n", "cls", "cat", "focus", "lev", "bear", "aum", "w5"]
ETFS = {"columns": COLS, "rows": [
    ["SPY", "SPDR S&P 500 ETF Trust", "Equity", "Size and Style", "Large Cap", None, None, 7e11, 1e9],
    ["TQQQ", "ProShares UltraPro QQQ", "Equity", "Size and Style", "Large Cap", True, None, 3e10, 0],
    ["TLT", "iShares 20+ Year Treasury Bond ETF", "Fixed Income", "U.S. Government", "Treasury", None, None, 5e10, -2e8],
    ["HYG", "iShares iBoxx High Yield", "Fixed Income", "Corporate", "High Yield", None, None, 1.5e10, 0],
    ["TINY", "Tiny bond fund", "Fixed Income", "Corporate", "Investment Grade", None, None, 1e8, 0],
    ["GLD", "SPDR Gold Shares", "Commodities", "Precious Metals", "Gold", None, None, 1e11, 0],
]}
RINGS = {t: [100.0 + i * 0.1 for i in range(260)] for t in ("SPY", "TQQQ", "TLT", "HYG", "TINY", "GLD")}
COMMOD = {"as_of": "2026-12-15", "rows": [
    {"sym": "ESUSD", "name": "S&P 500 futures", "group": "Reference", "last": 1, "date": "2026-12-15", "ret": {"1d": 1}},
    {"sym": "CLUSD", "name": "WTI crude oil", "group": "Energy", "unit": "$ a barrel", "last": 76.0, "date": "2026-12-15",
     "ret": {"1d": -1.0, "1w": 2.0, "1m": 3.0, "3m": 4.0, "6m": 5.0, "1y": 6.0},
     "cot": {"who": "managed money", "net_pct": -1, "p3y": 5, "date": "2026-12-08", "oi_usd": 1.5e11}},
    {"sym": "ALIUSD", "name": "Aluminum", "group": "Metals", "unit": "$ a ton", "last": 2500, "date": "2026-12-15",
     "ret": {"1d": 0.5, "1w": 1.0}, "cot": {}},
]}


def _cmc_key():
    return "data/warm/provider-bank/cmc/listings-latest/daily/%s.json.gz" % datetime.now(timezone.utc).date().isoformat()


def _coin(rank, sym, mc, tags, ch):
    return {"cmc_rank": rank, "symbol": sym, "name": sym, "tags": tags,
            "quote": {"USD": {"price": 10.0, "market_cap": mc, "percent_change_1h": 0.1, "percent_change_24h": ch,
                              "percent_change_7d": 1, "percent_change_30d": 2, "percent_change_90d": 3}}}


CMC = {"data": [_coin(1, "BTC", 2e12, ["store-of-value"], 1.5), _coin(2, "USDT", 1.5e11, ["stablecoin"], 0.0),
                _coin(3, "ETH", 4e11, ["layer-1", "smart-contracts"], -2.0), _coin(4, "DOGE", 3e10, ["memes"], 5.0),
                _coin(5, "WBTC", 1e10, ["wrapped-tokens"], 1.5)]}


def _s3():
    return _S3({"data/smart-money-footprints/etfs.json": json.dumps(ETFS).encode(),
                "data/commodity-monitor.json": json.dumps(COMMOD).encode(),
                _cmc_key(): gzip.compress(json.dumps(CMC).encode())})


def test_four_maps_written_from_existing_documents():
    m, s3 = _mod(), _s3()
    log = m.build_all(s3, RINGS, {}, None, "2026-12-15", lambda url, timeout=0: [], None)
    assert set(s3.put) == set(m.KEYS.values()), log
    etf = s3.put["data/etf-map.json"]
    assert [t["t"] for t in etf["tiles"]] == ["SPY", "GLD", "TLT", "HYG"]          # largest first, geared left out
    assert etf["tiles"][0]["f5"] == 1000.0
    bond = s3.put["data/bond-map.json"]
    assert {t["t"]: t["g"] for t in bond["tiles"]} == {"TLT": "Treasuries", "HYG": "High yield"}  # TINY under $250M
    com = s3.put["data/commodity-map.json"]
    assert [t["t"] for t in com["tiles"]] == ["CLUSD", "ALIUSD"]                    # reference rows left out
    assert com["tiles"][1]["no_oi"] and com["tiles"][0]["sz"] == 1.5e11
    cr = s3.put["data/crypto-map.json"]
    assert [t["t"] for t in cr["tiles"]] == ["BTC", "ETH", "DOGE"]                  # stable + wrapped left out
    assert cr["tiles"][0]["g"] == "Bitcoin" and cr["tiles"][1]["g"] == "Layer 1 chains"
    assert cr["tiles"][2]["g"] == "Memes" and cr["tiles"][0]["c"] == 1.5


def test_live_quotes_used_only_when_they_agree():
    m, s3 = _mod(), _s3()
    now = int(datetime.now(timezone.utc).timestamp())

    def jget(url, timeout=0):
        if "crypto" in url:
            return [{"symbol": "BTCUSD", "price": 10.5, "changePercentage": 2.5},      # agrees with CMC: used
                    {"symbol": "DOGEUSD", "price": 99.0, "changePercentage": 50.0}]   # 10x off: a ticker clash, ignored
        return [{"symbol": "CLUSD", "price": 77.52, "changePercentage": 2.0, "timestamp": now}]
    m.build_all(s3, RINGS, {"SPY": 130.0}, "2026-12-16", "2026-12-15", jget, "k")
    cr = {t["t"]: t for t in s3.put["data/crypto-map.json"]["tiles"]}
    assert cr["BTC"]["c"] == 2.5 and cr["BTC"]["lv"] and cr["BTC"]["px"] == 10.5
    assert cr["DOGE"]["c"] == 5.0 and "lv" not in cr["DOGE"]
    cl = s3.put["data/commodity-map.json"]["tiles"][0]
    assert cl["c"] == 2.0 and cl["lv"] and abs(cl["w"] - 4.04) < 0.01               # 1W re-based on the live price
    etf = {t["t"]: t for t in s3.put["data/etf-map.json"]["tiles"]}
    assert etf["SPY"]["px"] == 130.0 and etf["GLD"]["stale"]


def test_one_failure_does_not_stop_the_others():
    m = _mod()
    s3 = _S3({"data/commodity-monitor.json": json.dumps(COMMOD).encode()})
    log = m.build_all(s3, RINGS, {}, None, "2026-12-15", lambda url, timeout=0: [], None)
    assert list(s3.put) == ["data/commodity-map.json"]
    assert "etf/bond skipped" in log and "crypto skipped" in log


def test_bond_buckets():
    b = _mod()._bond_bucket
    assert b("U.S. Government", "TIPS", "Schwab U.S. TIPS ETF") == "Inflation-protected"
    assert b("U.S. Government", "Agency MBS", "iShares MBS ETF") == "Mortgage & securitized"
    assert b("Corporate", "Broad Market", "Janus Henderson AAA CLO ETF") == "Loans & CLOs"
    assert b("Municipals", "Broad Municipals", "Vanguard Tax-Exempt Bond") == "Municipals"
    assert b("Sovereign", "Broad Sovereign", "iShares J.P. Morgan USD Emerging Markets Bond") == "International & EM"
    assert b("Broad Debt", "Investment Grade", "Vanguard Total Bond Market ETF") == "Aggregate"
    assert b("Corporate", "Investment Grade", "Vanguard Intermediate-Term Corporate Bond") == "Investment-grade corporate"


def test_hooked_into_market_map_after_the_sp500_map():
    src = (SRC / "lambda_function.py").read_text()
    i_map, i_hook = src.index('"data/market-map.json"'), src.index("import asset_maps")
    assert i_hook > i_map
    block = src[src.rindex("try:", 0, i_hook):src.index("except Exception", i_hook)]
    assert "asset_maps.build_all(" in block


def test_pages():
    for kind in ("etf", "bond", "commodity", "crypto"):
        html = (ROOT / f"{kind}-map.html").read_text()
        assert f'data-kind="{kind}"' in html and '/jh-asset-map.js' in html
        assert 'href="/market-map.html"' in html                                       # S&P 500 map listed first
        assert html.index('href="/market-map.html"', html.index('id="maps"')) < html.index('href="/etf-map.html"')
    mm = (ROOT / "market-map.html").read_text()
    for kind in ("etf", "bond", "commodity", "crypto"):
        assert f'href="/{kind}-map.html"' in mm
    js = (ROOT / "jh-asset-map.js").read_text()
    assert "data/' + KIND + '-map.json" in js


def test_crypto_picks_by_cmc_rank_not_raw_value():
    m, s3 = _mod(), _s3()
    m.N_COINS = 2
    CMC2 = {"data": CMC["data"] + [_coin(201, "ODD", 3e12, ["defi"], -18.0)]}
    s3.objs[_cmc_key()] = gzip.compress(json.dumps(CMC2).encode())
    m.build_all(s3, RINGS, {}, None, "2026-12-15", lambda url, timeout=0: [], None)
    assert [t["t"] for t in s3.put["data/crypto-map.json"]["tiles"]] == ["BTC", "ETH"]
