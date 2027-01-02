"""
justhodl-news-sentiment v3 — FMP headlines scored with a finance word list

v3 (Dec 11, 2026): scoring no longer calls a paid AI model. The standing
no-paid-AI policy (the shared AI shim) blocks the paid AI host and
returns empty text, so every v2 batch failed to parse ("Expecting value") and
0 of 500+ stocks were scored. Scoring now runs in headline_tone.py: a fixed
finance word and phrase list over the same real FMP headlines, free and
repeatable, with the matched words written into each reason.

History of v2 follows.

═══════════════════════════════════════════════════════════════════════
WHY THIS WAS REWRITTEN
─────────────────────
v1 (NewsAPI) failed on every invocation. NewsAPI.org's free tier has tight
rate limits; with 26 parallel calls in <1 minute, every call returned
"Max retries exceeded". Result: 0/503 stocks got news, 503/503 scored
neutral, $0.04/day wasted on Claude calls with empty input.

v2 uses FMP's /stable/news/stock?symbols=X endpoint — same API the
screener already uses successfully, paid tier with no rate-limit issues.

═══════════════════════════════════════════════════════════════════════
PIPELINE
────────
1. Read screener/data.json from S3 to get the S&P 500 universe AND
   pre-computed newsCount7d (so we only score stocks with real news flow).
2. Filter to stocks with newsCount7d >= 1 → typically 200-300 stocks.
3. For each, fetch FMP news/stock with limit=8 (parallel, 12 workers).
4. (v3) Score each stock's headlines with headline_tone.score_headlines.
5. Each stock gets {score, signal, reason}.
6. Write sidecar at sentiment/data.json — same schema v1 used so the
   screener page (which already reads this key) continues to work.

EXPECTED METRICS
  - News fetch:       ~25s parallelized (200-300 calls × 12 workers)
  - Scoring:          under 1s (word list, no network)
  - Total runtime:    75-90 seconds
  - Cost per run:     no AI cost (v3)
  - Output size:      80-120 KB JSON
"""

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json
import os
import time
import urllib.request
import urllib.error
import urllib.parse
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

import boto3
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials
from headline_tone import METHOD, SIGNAL_THRESHOLD, score_headlines

FMP_KEY = managed_secret(('FMP_KEY', 'FMP_API_KEY'), ("/justhodl/fmp/api-key",))
FMP_BASE = "https://financialmodelingprep.com/stable"
S3_BUCKET = "justhodl-dashboard-live"
SCREENER_KEY = "screener/data.json"
SENTIMENT_KEY = "sentiment/data.json"

HEADLINES_PER_STOCK = 8     # max headlines to include per stock
NEWS_FETCH_WORKERS = 12     # parallel FMP news calls
MIN_NEWS_COUNT_7D = 1        # only score stocks with >=1 article last 7 days
CACHE_TTL_HOURS = 5          # avoid double-runs

s3 = boto3.client("s3", region_name="us-east-1")


def fmp_news(symbol):
    """Fetch up to HEADLINES_PER_STOCK headlines for one symbol via FMP."""
    url = f"{FMP_BASE}/news/stock?symbols={symbol}&limit={HEADLINES_PER_STOCK}&apikey={FMP_KEY}"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-NS/2.0"})
        with urllib.request.urlopen(req, timeout=12) as r:
            data = json.loads(r.read().decode("utf-8"))
        if not isinstance(data, list):
            return symbol, []
        headlines = []
        for a in data[:HEADLINES_PER_STOCK]:
            t = (a.get("title") or "").strip()
            d = (a.get("publishedDate") or "")[:10]
            if t and len(t) > 8:
                headlines.append(f"[{d}] {t}")
        return symbol, headlines
    except Exception as e:
        print(f"  fmp_news {symbol} err: {str(e)[:80]}")
        return symbol, []


def lambda_handler(event, context):
    headers = {"Content-Type": "application/json",
               "Access-Control-Allow-Origin": "*"}
    started = time.time()

    force = isinstance(event, dict) and event.get("force") is True
    if not force:
        try:
            head = s3.head_object(Bucket=S3_BUCKET, Key=SENTIMENT_KEY)
            age_h = (time.time() - head["LastModified"].timestamp()) / 3600
            if age_h < CACHE_TTL_HOURS:
                return {"statusCode": 200, "headers": headers,
                        "body": json.dumps({"from_cache": True,
                                              "age_hours": round(age_h, 2)})}
        except Exception:
            pass

    print(f"=== NEWS SENTIMENT v3 START · {datetime.now(timezone.utc).isoformat()} ===")

    try:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=SCREENER_KEY)
        screener = json.loads(obj["Body"].read())
        stocks = screener.get("stocks") or []
    except Exception as e:
        return {"statusCode": 500, "headers": headers,
                "body": json.dumps({"error": f"screener read: {e}"})}

    candidates = [s for s in stocks
                  if (s.get("newsCount7d") or 0) >= MIN_NEWS_COUNT_7D]
    print(f"  total: {len(stocks)} | with news 7d: {len(candidates)}")

    fetch_started = time.time()
    headlines_by_sym = {}
    with ThreadPoolExecutor(max_workers=NEWS_FETCH_WORKERS) as ex:
        futures = [ex.submit(fmp_news, s["symbol"]) for s in candidates]
        for f in as_completed(futures):
            sym, hl = f.result()
            if hl: headlines_by_sym[sym] = hl
    print(f"  fetched headlines for {len(headlines_by_sym)} in {time.time()-fetch_started:.1f}s")

    score_started = time.time()
    all_scores = {}
    names = {s["symbol"]: s.get("name") or "" for s in stocks}
    for sym, hl in headlines_by_sym.items():
        scored = score_headlines(hl, names.get(sym, ""), sym)
        if scored:
            all_scores[sym] = {
                "sentimentScore": scored["score"],
                "sentimentSignal": scored["signal"],
                "sentimentReason": scored["reason"],
                "lawFirmNotices": scored["law_firm_notices"],
            }
    headlines_total = sum(len(hl) for hl in headlines_by_sym.values())
    print(f"  scored {len(all_scores)} stocks, {headlines_total} headlines "
          f"in {time.time()-score_started:.2f}s ({METHOD})")

    sentiment_list = []
    sym_to_name = {s["symbol"]: s.get("name", s["symbol"]) for s in stocks}
    for s in stocks:
        sym = s["symbol"]
        scored = all_scores.get(sym)
        sentiment_list.append({
            "symbol": sym, "name": sym_to_name.get(sym, sym),
            "sentimentScore": scored["sentimentScore"] if scored else 0.0,
            "sentimentSignal": scored["sentimentSignal"] if scored else "neutral",
            "sentimentReason": scored["sentimentReason"] if scored else "",
            "lawFirmNotices": scored["lawFirmNotices"] if scored else 0,
            "headlines": headlines_by_sym.get(sym, []),
            "hasNews": bool(headlines_by_sym.get(sym)),
        })

    bullish = sum(1 for s in sentiment_list if s["sentimentSignal"] == "bullish")
    bearish = sum(1 for s in sentiment_list if s["sentimentSignal"] == "bearish")
    neutral = sum(1 for s in sentiment_list if s["sentimentSignal"] == "neutral")

    elapsed = time.time() - started
    print(f"=== DONE · B:{bullish} Bear:{bearish} N:{neutral} · {elapsed:.1f}s ===")

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "generated_at_unix": int(time.time()),
        "elapsed_seconds": round(elapsed, 1),
        "count": len(sentiment_list),
        "stocks_with_news": len(headlines_by_sym),
        "stocks_scored": len(all_scores),
        "bullish_count": bullish,
        "bearish_count": bearish,
        "neutral_count": neutral,
        "model": METHOD,
        "method": {
            "name": METHOD,
            "uses_ai": False,
            "summary": ("Each real FMP headline is scored with a fixed finance word "
                        "and phrase list (negation flips a match, questions count "
                        "half); a stock's score is the mean headline tone in [-1, 1]."),
            "signal_threshold": SIGNAL_THRESHOLD,
        },
        "headlines_scored": headlines_total,
        "source": "fmp",
        "sentiment": sentiment_list,
    }

    try:
        s3.put_object(
            Bucket=S3_BUCKET, Key=SENTIMENT_KEY,
            Body=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            ContentType="application/json",
            CacheControl="public, max-age=3600")
        print(f"  wrote {round(len(json.dumps(payload))/1024,1)} KB")
    except Exception as e:
        print(f"  s3 put err: {e}")

    return {"statusCode": 200, "headers": headers,
            "body": json.dumps({"success": True,
                                  "stocks_with_news": len(headlines_by_sym),
                                  "stocks_scored": len(all_scores),
                                  "headlines_scored": headlines_total,
                                  "method": METHOD,
                                  "bullish": bullish, "bearish": bearish, "neutral": neutral,
                                  "elapsed_seconds": round(elapsed, 1)})}
