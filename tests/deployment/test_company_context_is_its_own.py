"""FMP's company screener ignores a symbol: it answers with the largest company. A row's size and industry come from its own profile."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_no_engine_asks_the_screener_for_one_symbol():
    bad = [str(p) for p in (ROOT / "aws").glob("lambdas/*/source/*.py")
           if re.search(r"company-screener[^\n]*[?&]symbol=", p.read_text(encoding="utf-8", errors="ignore"))]
    assert not bad, bad


def test_the_answer_must_be_for_the_symbol_asked():
    for e in ("talent-migration", "structural-pre-signals"):
        s = (ROOT / ("aws/lambdas/justhodl-%s/source/lambda_function.py" % e)).read_text(encoding="utf-8")
        ns = {"urllib": __import__("urllib.parse")}
        body = s[s.index("def enrich(ticker):"):s.index("def lambda_handler")]
        exec(body, ns)
        ns["_fmp"] = lambda path: [{"symbol": "AAPL", "sector": "Technology", "industry": "Consumer Electronics", "marketCap": 1}]
        assert ns["enrich"]("MU") == {} and ns["enrich"]("AAPL")["market_cap"] == 1
