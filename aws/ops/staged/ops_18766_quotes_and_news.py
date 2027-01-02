"""Read only: do live quotes, headlines and the movers' prices answer through the data proxy, and does FMP itself still answer? Counts and codes only."""
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import boto3  # noqa: E402
import jh_pass  # noqa: E402
from ops_report import report  # noqa: E402

P = "https://justhodl-data-proxy.raafouis.workers.dev"


def get(url, own=True):
    t, h = time.time(), {"User-Agent": "Mozilla/5.0 JustHodl-check", **(dict(jh_pass.headers(url) or {}) if own else {})}
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=40) as r:
            return r.status, r.read().decode("utf-8", "replace"), round(time.time() - t, 1)
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace"), round(time.time() - t, 1)
    except Exception as e:  # noqa: BLE001
        return 0, type(e).__name__, round(time.time() - t, 1)


def main():
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
    print("::add-mask::" + key)
    with report("ops_18766_quotes_and_news") as rep:
        for name, path in (("quotes", "/quotes?tickers=MSFT,AAPL"), ("news", "/news?ticker=SPY"), ("news of a name not asked before", "/news?ticker=KO"), ("5-minute bars", "/yf-ohlc?symbol=SPY&range=5d&interval=5m"), ("daily bars", "/yf-ohlc?symbol=SPY&range=1mo&interval=1d")):
            code, body, s = get(P + path)
            try:
                d = json.loads(body)
                n = {k: (len(v) if isinstance(v, (list, dict)) else str(v)[:120].replace(key, "***")) for k, v in d.items()} if isinstance(d, dict) else len(d)
            except ValueError:
                n = body[:120].replace(key, "***")
            rep.log("%s: %s in %s s, %s" % (name, code, s, str(n)[:400]))
        for name, u in (("spark v8", "https://query1.finance.yahoo.com/v8/finance/spark?symbols=MSFT,AAPL,BRK-B&range=1d&interval=1d"), ("spark v8 5 days", "https://query1.finance.yahoo.com/v8/finance/spark?symbols=MSFT,AAPL&range=5d&interval=1d"), ("spark v7", "https://query1.finance.yahoo.com/v7/finance/spark?symbols=MSFT,AAPL&range=1d&interval=5m"), ("headlines", "https://feeds.finance.yahoo.com/rss/2.0/headline?s=SPY&region=US&lang=en-US")):
            code, body, s = get(u, False)
            rep.log("%s: %s in %s s, %d letters, %s" % (name, code, s, len(body), body[:700].replace("\n", " ") if name != "headlines" else "items %d, tags %s" % (body.count("<item>"), sorted(set(__import__("re").findall(r"<([a-zA-Z:]+)[ >]", body))))))
        code, body, s = get("https://financialmodelingprep.com/stable/quote?symbol=MSFT&apikey=" + key, False)
        rep.log("FMP itself: %s in %s s, %s" % (code, s, body[:160].replace(key, "***") if code != 200 else "answers"))


main()
