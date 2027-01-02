"""justhodl-crypto-etf-flows 2.0.0 - US spot bitcoin and ether fund flows, every fund, every day since launch.

1.0 read Polygon's /etf-global/v1/fund-flows, which stopped answering ("no flow data" on both legs), so the document
went blank for every engine that reads it. 2.0 reads Farside Investors' public all-data tables (daily net flow per
fund since the January 2024 bitcoin and July 2024 ether launches, US$ millions) and FMP's fund
info (already paid for) give fund names and assets; coin closes come from FMP. An estimate from FMP's shares x price was
tried and dropped (Dec 17 check: correlation 0.23 with IBIT's real flows, shares counts lag days), so when Farside cannot be
read the last good coin block is kept and marked stale instead of filling it with a weaker number.

Writes (same fields as 1.0 so readers keep working, plus new ones):
  data/crypto-etf-flows.json          headline per coin + per-fund board, YTD, since launch, year-ago 30 days, run of days
  data/crypto-etf-flows-history.json  every trading day since launch (btc_today, btc_30d, eth_today, eth_30d, cum, price)
  data/crypto-etf-flows/funds.json    per fund per day, both coins
Source credit: Farside Investors (farside.co.uk). Personal, non-commercial use.
"""
import json
import os
import time
import urllib.request
from datetime import datetime, timezone

import boto3

import ef_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

VERSION = "2.0.0"
s3 = boto3.client("s3", region_name="us-east-1")
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = "data/crypto-etf-flows.json"
HIST_KEY = "data/crypto-etf-flows-history.json"
FUNDS_KEY = "data/crypto-etf-flows/funds.json"
FARSIDE = {"BTC": "https://farside.co.uk/bitcoin-etf-flow-all-data/", "ETH": "https://farside.co.uk/ethereum-etf-flow-all-data/"}
MAJORS = {"BTC": ["IBIT", "FBTC", "GBTC"], "ETH": ["ETHA", "ETHE"]}
FMP = "https://financialmodelingprep.com/stable/"
CREDIT = "Fund flows: Farside Investors (farside.co.uk). Coin closes and fund values: FMP."
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"


def _get(url, timeout=40, raw=False):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "text/html,application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        b = r.read()
    return b.decode("utf-8", "replace") if raw else json.loads(b)


def _fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def fmp(path, key):
    sep = "&" if "?" in path else "?"
    try:
        return _get(FMP + path + sep + "apikey=" + key)
    except Exception:  # noqa: BLE001 - one missing answer never stops the run
        return None


def closes(sym, key, start="2023-11-01"):
    d = fmp("historical-price-eod/light?symbol=%s&from=%s" % (sym, start), key) or []
    out = {}
    for r in d if isinstance(d, list) else []:
        if r.get("date") and r.get("price") is not None:
            out[r["date"][:10]] = float(r["price"])
        elif r.get("date") and r.get("close") is not None:
            out[r["date"][:10]] = float(r["close"])
    return out


def fund_info(etfs, key):
    names, aum = {}, {}
    for e in etfs:
        d = fmp("etf/info?symbol=%s" % e, key)
        r = d[0] if isinstance(d, list) and d else None
        if r:
            names[e] = r.get("name")
            if r.get("assetsUnderManagement"):
                aum[e] = float(r["assetsUnderManagement"])
        time.sleep(0.15)
    return names, aum


def lambda_handler(event, context):
    t0 = time.time()
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    out = {"generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "version": VERSION, "credit": CREDIT}
    diag = []
    key = None
    try:
        key = _fmp_key()
    except Exception as e:  # noqa: BLE001
        diag.append("fmp key: " + str(e)[:60])
    px = {"BTC": closes("BTCUSD", key) if key else {}, "ETH": closes("ETHUSD", key) if key else {}}
    funds_doc = {"generated_at": out["generated_at"], "credit": CREDIT, "units": "US$ millions a day", "coins": {}}
    legs = {}
    hold = {}
    try:
        prev = json.loads(s3.get_object(Bucket=BUCKET, Key=OUT_KEY)["Body"].read())
    except Exception:  # noqa: BLE001
        prev = {}
    for coin in ("BTC", "ETH"):
        table, source = None, "farside"
        try:
            table = B.parse_farside(_get(FARSIDE[coin], timeout=60, raw=True))
            if len(table["rows"]) < 100:
                diag.append("%s farside rows %d" % (coin, len(table["rows"])))
                table = None
        except Exception as e:  # noqa: BLE001
            diag.append("%s farside: %s" % (coin, str(e)[:80]))
        if not table:
            old = (prev.get(coin.lower() + "_etf") or {}) if prev else {}
            if old.get("regime"):
                old = dict(old, stale=True, stale_note="Farside not read this run; block from %s" % prev.get("generated_at"))
                legs[coin] = old
                hold[coin] = True
            else:
                legs[coin] = {"_err": "no flow data"}
            continue
        names, aum = fund_info(table["funds"], key) if key else ({}, {})
        leg = B.build_leg(table, px[coin], coin, MAJORS[coin], today, names, source)
        if "_err" not in leg:
            leg["aum_total_usd"] = round(sum(aum.values())) if aum else None
            for f in leg["funds"]:
                f["aum_usd"] = round(aum[f["etf"]]) if f["etf"] in aum else None
            leg["table_check"] = {"days_checked": table.get("checked"), "days_off": table.get("mismatch")}
        legs[coin] = leg
        funds_doc["coins"][coin] = {"funds": table["funds"], "source": source,
                                    "rows": [[r["date"]] + [r["f"].get(k) for k in table["funds"]] for r in table["rows"]]}
    b, e = legs.get("BTC") or {}, legs.get("ETH") or {}
    bh, eh = b.pop("_history", []), e.pop("_history", [])
    out["btc_etf"], out["eth_etf"] = b, e
    out["btc_flow_30d_usd"] = b.get("cum_30d_usd")
    out["eth_flow_30d_usd"] = e.get("cum_30d_usd")
    out["interpretation"] = None
    if b.get("regime"):
        out["interpretation"] = ("Spot BTC funds %s ($%.1fB over 30 trading days, $%.1fB since launch); ETH funds %s ($%.1fB/30d)."
                                 % (b.get("regime"), (b.get("cum_30d_usd") or 0) / 1e9, (b.get("cum_since_launch_usd") or 0) / 1e9,
                                    e.get("regime"), (e.get("cum_30d_usd") or 0) / 1e9))
    # every trading day since launch, both coins on one date line
    ser = {}
    for h, p in ((bh, "btc"), (eh, "eth")):
        for r in h:
            x = ser.setdefault(r["date"], {"date": r["date"]})
            x[p + "_today"], x[p + "_30d"], x[p + "_cum"], x[p + "_px"] = r["flow_usd"], r["cum_30d_usd"], r["cum_usd"], r["px"]
    series = [ser[d] for d in sorted(ser)]
    if series and not hold:
        s3.put_object(Bucket=BUCKET, Key=HIST_KEY, Body=json.dumps({"generated_at": out["generated_at"], "credit": CREDIT,
                                                                   "series": series}, separators=(",", ":")).encode(),
                      ContentType="application/json", CacheControl="public, max-age=3600")
        s3.put_object(Bucket=BUCKET, Key=FUNDS_KEY, Body=json.dumps(funds_doc, separators=(",", ":")).encode(),
                      ContentType="application/json", CacheControl="public, max-age=3600")
    out["history_n"] = len(series)
    out["duration_s"] = round(time.time() - t0, 1)
    out["sources"] = ["Farside Investors all-data fund flow tables (daily, per fund, since launch)",
                      "FMP fund info (names, assets) and coin closes"]
    if diag:
        out["_diag"] = diag
    s3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json", CacheControl="public, max-age=3600")
    return {"statusCode": 200, "body": json.dumps({"btc_etf_regime": b.get("regime"), "btc_30d_usd": b.get("cum_30d_usd"),
                                                    "btc_source": b.get("source"), "eth_etf_regime": e.get("regime"),
                                                    "history_n": len(series), "diag": diag})}
