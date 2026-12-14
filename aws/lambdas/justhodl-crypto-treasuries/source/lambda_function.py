"""justhodl-crypto-treasuries 1.0.0

Crypto held by listed companies, from CoinGecko's public treasury list (free; optional COINGECKO_KEY demo key).
Writes data/crypto-treasuries.json: per ticker the coins held, what they cost and what they are worth today, plus
each coin's price implied by the list. The chart Overview divides the company's market cap by the value of its coins
(mNAV): below 1 the shares trade under the crypto the company owns, above 1 over it.
Also keeps data/crypto-treasuries/history.json (one row per day, coins held per ticker) so changes in holdings show.
Real data only: a coin whose list fails is left out and named in "failed".
"""
import gzip
import json
import os
import time
import urllib.request
from datetime import datetime, timezone

VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = "data/crypto-treasuries.json"
HIST_KEY = "data/crypto-treasuries/history.json"
COINS = [("bitcoin", "BTC"), ("ethereum", "ETH"), ("solana", "SOL")]
UA = {"User-Agent": "JustHodl Research admin@justhodl.ai", "Accept": "application/json"}
CG_KEY = os.environ.get("COINGECKO_KEY", "")
SOURCE = "CoinGecko public treasury list"
LINK = "https://www.coingecko.com/en/treasuries/bitcoin"


def fetch(coin, tries=3):
    url = "https://api.coingecko.com/api/v3/companies/public_treasury/" + coin
    h = dict(UA, **({"x-cg-demo-api-key": CG_KEY} if CG_KEY else {}))
    last = None
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=30) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(4 * (i + 1))
    raise last


def ticker_of(sym):
    """'MSTR.US' -> 'MSTR'; foreign listings keep their suffix ('3350.T'); bare symbols stay."""
    s = (sym or "").strip().upper()
    if s.endswith(".US"):
        s = s[:-3]
    return s


def build(raw, now):
    """raw: {coin_id: api answer}. Returns the published document."""
    companies, coins, failed = {}, {}, []
    for coin, code in COINS:
        d = raw.get(coin)
        if not isinstance(d, dict) or not isinstance(d.get("companies"), list):
            failed.append(coin)
            continue
        tot_h, tot_v, px = float(d.get("total_holdings") or 0), float(d.get("total_value_usd") or 0), None
        rows = 0
        for c in d["companies"]:
            h = float(c.get("total_holdings") or 0)
            v = float(c.get("total_current_value_usd") or 0)
            if h > 0 and v > 0 and px is None:
                px = v / h
            t = ticker_of(c.get("symbol"))
            if not t or h <= 0:
                continue
            rows += 1
            e = companies.setdefault(t, {"name": (c.get("name") or "").strip(), "country": c.get("country"),
                                         "listing": c.get("symbol"), "holdings": {}, "value_usd": 0.0,
                                         "cost_usd": 0.0, "cost_known": True, "supply_pct": {}})
            e["holdings"][code] = h
            e["value_usd"] += v
            ent = float(c.get("total_entry_value_usd") or 0)
            if ent > 0:
                e["cost_usd"] += ent
            else:
                e["cost_known"] = False
            if c.get("percentage_of_total_supply") is not None:
                e["supply_pct"][code] = c.get("percentage_of_total_supply")
        coins[code] = {"id": coin, "price_usd": round(px, 4) if px else None, "companies": rows,
                       "total_holdings": tot_h, "total_value_usd": round(tot_v), "market_cap_dominance_pct": d.get("market_cap_dominance")}
    for t, e in companies.items():
        e["value_usd"] = round(e["value_usd"])
        if not e["cost_known"] or e["cost_usd"] <= 0:
            e["cost_usd"] = None
        else:
            e["cost_usd"] = round(e["cost_usd"])
            e["gain_pct"] = round((e["value_usd"] / e["cost_usd"] - 1) * 100, 2) if e["cost_usd"] else None
        del e["cost_known"]
    order = sorted(companies, key=lambda k: -companies[k]["value_usd"])
    return {"version": VERSION, "as_of": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "source": SOURCE, "link": LINK,
            "note": "Coins held as reported by companies and gathered by CoinGecko; values at CoinGecko's price when read.",
            "coins": coins, "order": order, "companies": {k: companies[k] for k in order}, "failed": failed}


def add_history(hist, doc, keep=730):
    day = doc["as_of"][:10]
    rows = [r for r in (hist or {}).get("rows", []) if r.get("d") != day]
    rows.append({"d": day, "px": {k: v.get("price_usd") for k, v in doc["coins"].items()},
                 "h": {t: e["holdings"] for t, e in doc["companies"].items()}})
    rows.sort(key=lambda r: r["d"])
    return {"version": VERSION, "source": SOURCE, "link": LINK, "rows": rows[-keep:]}


def put_json(s3, key, doc, cache="max-age=900"):
    body = json.dumps(doc, separators=(",", ":"), default=str).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache)
    return len(body)


def lambda_handler(event=None, context=None):
    import boto3
    s3 = boto3.client("s3")
    now = datetime.now(timezone.utc)
    raw = {}
    errs = {}
    for coin, _ in COINS:
        try:
            raw[coin] = fetch(coin)
        except Exception as e:  # noqa: BLE001
            errs[coin] = str(e)[:200]
        time.sleep(2)
    doc = build(raw, now)
    doc["errors"] = errs
    if not doc["companies"]:
        print("nothing read", errs)
        return {"ok": False, "errors": errs}
    n = put_json(s3, OUT_KEY, doc)
    try:
        o = s3.get_object(Bucket=BUCKET, Key=HIST_KEY)["Body"].read()
        hist = json.loads(gzip.decompress(o) if o[:2] == b"\x1f\x8b" else o)
    except Exception:  # noqa: BLE001
        hist = None
    put_json(s3, HIST_KEY, add_history(hist, doc))
    out = {"ok": True, "companies": len(doc["companies"]), "coins": {k: v["companies"] for k, v in doc["coins"].items()},
           "failed": doc["failed"], "bytes": n}
    print(json.dumps(out))
    return out
