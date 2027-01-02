"""
justhodl-crypto-etf-arb -- BTC/ETH ETF Premium/Discount vs Spot NAV
======================================================================

RETAIL EDGE
-----------
Spot Bitcoin and Ethereum ETFs (IBIT, FBTC, ARKB, BITB, ETHA, ETHE, ETH, FETH)
have known BTC-per-share or ETH-per-share holdings. We can compute "implied
BTC" at the ETF's market price and compare to the live spot price -- the gap
is the premium/discount.

When ETF trades at premium > +0.4% over spot NAV -> short ETF / long spot
(or long spot futures, swap)
When ETF trades at discount > -0.4% under spot NAV -> long ETF / short spot

Authorized Participants close these via creation/redemption -- premiums/discounts
typically mean-revert within 1-3 trading days.

INTRADAY DATA
-------------
- CMC API for spot BTC/ETH USD price
- FMP /stable/quote for ETF prices
- Coins behind each share: the fund's own coin count over its share count of
  the same day, both from data/etf-universe/f/{T}.json (read, not fetched
  again). No figure is kept in this file: the old fixed ones went out of date
  and showed gaps of 180%.

OUTPUT data/crypto-etf-arb.json -- snapshots every 30 min during US market hours

This is a retail edge because retail can:
  1. Buy the discounted ETF in IRA/401k where they can't hold crypto
  2. Sell the premium ETF + buy spot crypto on exchange (intraday arb)
  3. Pair-trade two ETFs (e.g., IBIT vs FBTC -- often diverge briefly)
"""

try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import datetime as dt
import gzip
import json
import os
import time
import traceback
import urllib.request

import boto3
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

FMP_KEY = managed_secret(('FMP_KEY', 'FMP_API_KEY'), ("/justhodl/fmp/api-key",))
CMC_KEY = managed_secret(('CMC_KEY', 'COINMARKETCAP_API_KEY'), ("/justhodl/cmc/api-key",))
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
S3_KEY = "data/crypto-etf-arb.json"
SSM_KEY = "/justhodl/crypto-etf-arb/state"
TELEGRAM_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN",
                                managed_secret(('TELEGRAM_BOT_TOKEN', 'TELEGRAM_TOKEN'), ("/justhodl/telegram/bot_token",)))
TELEGRAM_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "8678089260")

UA = "JustHodlAI-CryptoETFArb/1.0"

# The spot funds. Coins per share are read each run (see coins_per_share).
BTC_ETFS = {
    "IBIT":  {"name": "iShares Bitcoin Trust",        "issuer": "BlackRock"},
    "FBTC":  {"name": "Fidelity Wise Origin Bitcoin", "issuer": "Fidelity"},
    "ARKB":  {"name": "ARK 21Shares Bitcoin",         "issuer": "ARK"},
    "BITB":  {"name": "Bitwise Bitcoin",              "issuer": "Bitwise"},
    "HODL":  {"name": "VanEck Bitcoin",               "issuer": "VanEck"},
    "BRRR":  {"name": "Valkyrie Bitcoin",             "issuer": "Valkyrie"},
    "EZBC":  {"name": "Franklin Bitcoin",             "issuer": "Franklin Templeton"},
    "GBTC":  {"name": "Grayscale Bitcoin Trust",      "issuer": "Grayscale"},
}
ETH_ETFS = {
    "ETHA":  {"name": "iShares Ethereum Trust",       "issuer": "BlackRock"},
    "FETH":  {"name": "Fidelity Ethereum",            "issuer": "Fidelity"},
    "ETHE":  {"name": "Grayscale Ethereum Trust",     "issuer": "Grayscale"},
    "ETH":   {"name": "Grayscale Ethereum Mini",      "issuer": "Grayscale"},
    "ETHV":  {"name": "VanEck Ethereum",              "issuer": "VanEck"},
    "ETHW":  {"name": "Bitwise Ethereum",             "issuer": "Bitwise"},
    "QETH":  {"name": "Invesco Galaxy Ethereum",      "issuer": "Invesco/Galaxy"},
}

# Signal thresholds
PREMIUM_THRESHOLD = 0.4   # > +0.4% = sell ETF / buy spot
DISCOUNT_THRESHOLD = -0.4  # < -0.4% = buy ETF / sell spot
ALERT_THRESHOLD = 0.8      # >|0.8%| triggers Telegram alert

FUND_KEY = "data/etf-universe/f/%s.json"
MAX_COUNT_AGE_DAYS = 10     # fees shave coins per share slowly; past this it is stale
IMPLAUSIBLE_GAP_PCT = 5.0   # a listed spot fund this far off means a wrong input
COIN_NAMES = {"BTC": ("bitcoin",), "ETH": ("ether", "ethereum")}


def http_json(url, headers=None, timeout=10):
    req = urllib.request.Request(url, headers=headers or {"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8", errors="ignore"))
    except Exception as e:
        return {"_error": str(e), "_url": url[:120]}


def cmc_spot_prices():
    """Returns {'BTC': price_usd, 'ETH': price_usd}."""
    url = ("https://pro-api.coinmarketcap.com/v1/cryptocurrency/quotes/latest"
           "?symbol=BTC,ETH&convert=USD")
    j = http_json(url, headers={
        "X-CMC_PRO_API_KEY": CMC_KEY,
        "Accept": "application/json",
        "User-Agent": UA,
    }, timeout=10)
    if "_error" in j:
        print(f"CMC error: {j['_error']}")
        return None
    try:
        data = j.get("data", {})
        return {
            "BTC": data.get("BTC", {}).get("quote", {}).get("USD", {}).get("price"),
            "ETH": data.get("ETH", {}).get("quote", {}).get("USD", {}).get("price"),
        }
    except Exception:
        return None


def fmp_quotes(symbols):
    """Bulk quote multiple ETFs via FMP /stable/quote."""
    out = {}
    # FMP supports comma-separated symbols in /stable/quote
    syms = ",".join(symbols)
    url = f"https://financialmodelingprep.com/stable/quote?symbol={syms}&apikey={FMP_KEY}"
    j = http_json(url, timeout=15)
    if isinstance(j, list):
        for row in j:
            if isinstance(row, dict):
                sym = row.get("symbol", "").upper()
                price = row.get("price") or 0
                vol = row.get("volume") or 0
                change = row.get("change") or 0
                change_pct = row.get("changePercentage") or row.get("changesPercentage") or 0
                if sym and price:
                    out[sym] = {"price": price, "volume": vol,
                                "change": change, "change_pct": change_pct}
    # Fall back to per-symbol if bulk failed
    if not out:
        for sym in symbols:
            url = f"https://financialmodelingprep.com/stable/quote?symbol={sym}&apikey={FMP_KEY}"
            j = http_json(url, timeout=10)
            if isinstance(j, list) and j:
                row = j[0]
                price = row.get("price") or 0
                vol = row.get("volume") or 0
                if price:
                    out[sym] = {"price": price, "volume": vol,
                                "change": row.get("change", 0),
                                "change_pct": row.get("changesPercentage", 0)}
            time.sleep(0.1)
    return out


def coins_per_share(doc, asset, today):
    """(coins per share, low, high, as_of) or (None, None, None, why not).

    The coin count and the share count must be of the same day. A creation can
    still reach one a day before the other, so low and high are what the share
    counts of the sessions on either side would give."""
    if not isinstance(doc, dict):
        return None, None, None, "no fund document"
    held = doc.get("holdings") or {}
    day = str(held.get("as_of") or "")[:10]
    coins = 0.0
    for row in held.get("rows") or []:
        name = str(row[1] or "").lower()
        if any(w in name for w in COIN_NAMES[asset]) and isinstance(row[3], (int, float)):
            coins += row[3]
    if not day or coins <= 0:
        return None, None, None, "its holdings file gives no coin count"
    try:
        age = (today - dt.date.fromisoformat(day)).days
    except ValueError:
        return None, None, None, "its holdings file has no date"
    if age > MAX_COUNT_AGE_DAYS:
        return None, None, None, f"its coin count is from {day}"
    shares = [(str(x[0])[:10], x[2]) for x in doc.get("series") or [] if x[2]]
    at = [i for i, x in enumerate(shares) if x[0] == day]
    if not at:
        last = shares[-1][0] if shares else "never"
        return None, None, None, f"coins are of {day} but the last share count is of {last}"
    near = [coins / x[1] for x in shares[max(0, at[0] - 1):at[0] + 2]]
    return coins / shares[at[0]][1], min(near), max(near), day


def signal_of(gap_pct):
    if gap_pct >= PREMIUM_THRESHOLD:
        return "PREMIUM"
    if gap_pct <= DISCOUNT_THRESHOLD:
        return "DISCOUNT"
    return "FAIR"


def read_gap(price, spot, doc, asset, today):
    """{"per_share", "nav", "gap", "signal", "as_of"} or {"why": reason}. A gap
    that is implausible, or that only one of the nearby share counts shows, is
    not published."""
    per, lo, hi, info = coins_per_share(doc, asset, today)
    if per is None:
        return {"why": info}
    gap = (price / (per * spot) - 1) * 100
    if abs(gap) > IMPLAUSIBLE_GAP_PCT:
        return {"why": f"the gap works out at {gap:+.1f}%, too large to be real"}
    sig = signal_of(gap)
    if sig != "FAIR" and not all(
            signal_of((price / (x * spot) - 1) * 100) == sig for x in (lo, hi)):
        return {"why": ("its share count moved around the day of its coin count, "
                        "by enough to make or undo the gap")}
    return {"per_share": per, "nav": per * spot, "gap": gap, "signal": sig, "as_of": info}


def build_trade_ticket(symbol, asset, side, premium_pct, etf_price, spot_price,
                       implied, ipv):
    """Build retail-friendly arb ticket."""
    if side == "SELL_ETF_BUY_SPOT":
        return {
            "side": "ARB_SHORT_ETF_LONG_SPOT",
            "strategy": (
                f"{symbol} trading at +{premium_pct:.2f}% PREMIUM to {asset} spot NAV. "
                f"Authorized Participants will close this via creation -> typically reverts "
                f"in 1-3 days. Retail arb: short {symbol}, long {asset} spot or futures."
            ),
            "entry": (f"Short {symbol} at ${etf_price:.2f}, simultaneously buy "
                      f"{asset} at ${spot_price:,.0f} on Coinbase/Kraken/Binance"),
            "stop_loss": (
                f"Close if premium exceeds +1.5% (rare blowout; possible NAV "
                f"recalculation error)"
            ),
            "target_1": f"Premium reverts to <+0.1% within 1-3 days -> +{premium_pct-0.1:.2f}% gross",
            "target_2": "Wait for full mean-reversion to 0% premium",
            "size": "1-3% of portfolio (limited tail risk if hedged precisely)",
            "timeframe": "1-3 trading days. Most premiums close intra-day.",
            "risks": [
                "Coins per share come from the fund's last published counts, a session or more old",
                "Short borrow rates on ETF can offset the arb",
                "Funding costs on long-spot leg (perp funding or margin interest)",
                "Spreads on the spot leg eat into thin arb edges -- size matters",
            ],
        }
    if side == "BUY_ETF_SELL_SPOT":
        return {
            "side": "ARB_LONG_ETF_SHORT_SPOT",
            "strategy": (
                f"{symbol} trading at {premium_pct:.2f}% DISCOUNT to {asset} spot NAV. "
                f"APs redeem at NAV -> closes the gap. Retail arb: long {symbol}, "
                f"short {asset} spot via futures/perp."
            ),
            "entry": (f"Buy {symbol} at ${etf_price:.2f}, simultaneously short "
                      f"{asset} via futures or perp at ${spot_price:,.0f}"),
            "stop_loss": f"Close if discount widens past -1.5%",
            "target_1": f"Discount closes to >-0.1% in 1-3 days -> +{abs(premium_pct)-0.1:.2f}% gross",
            "target_2": "Full mean-reversion to 0%",
            "size": "1-3% of portfolio",
            "timeframe": "1-3 trading days",
            "risks": [
                "Short-spot funding can be expensive if positive funding regime",
                "ETF can hit-the-bid if NAV calculation is wrong",
                "ETF spread + slippage on both legs",
            ],
        }
    return {
        "side": "NEUTRAL",
        "strategy": f"{symbol} trading near NAV ({premium_pct:+.2f}%). No arb edge.",
    }


def lambda_handler(event, context):
    started = time.time()
    s3 = boto3.client("s3", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")

    try:
        # 1. Get spot BTC/ETH
        spot = cmc_spot_prices()
        if not spot or not spot.get("BTC") or not spot.get("ETH"):
            return {"statusCode": 500,
                    "body": json.dumps({"error": "spot prices missing", "spot": spot})}
        btc_spot = spot["BTC"]
        eth_spot = spot["ETH"]

        # 2. Get all ETF quotes
        all_etfs = list(BTC_ETFS.keys()) + list(ETH_ETFS.keys())
        quotes = fmp_quotes(all_etfs)
        print(f"got {len(quotes)} ETF quotes from FMP")

        # 3. Compute premium/discount per ETF
        results = []
        withheld = []
        today = dt.datetime.now(dt.timezone.utc).date()
        sides = {"PREMIUM": "SELL_ETF_BUY_SPOT", "DISCOUNT": "BUY_ETF_SELL_SPOT", "FAIR": "NEUTRAL"}
        for asset, funds, coin in (("BTC", BTC_ETFS, btc_spot), ("ETH", ETH_ETFS, eth_spot)):
            for sym, cfg in funds.items():
                q = quotes.get(sym)
                if not q:
                    continue
                try:
                    raw = s3.get_object(Bucket=S3_BUCKET, Key=FUND_KEY % sym)["Body"].read()
                    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                except Exception as e:  # noqa: BLE001 - that fund then has no gap
                    print(f"{sym}: fund document not read: {str(e)[:80]}")
                    doc = None
                etf_price = q["price"]
                g = read_gap(etf_price, coin, doc, asset, today)
                if "why" in g:
                    withheld.append({"symbol": sym, "name": cfg["name"], "asset": asset,
                                     "etf_price_usd": round(etf_price, 4),
                                     "premium_discount_pct": None, "reason": g["why"]})
                    continue
                side = sides[g["signal"]]
                results.append({
                    "symbol": sym,
                    "name": cfg["name"],
                    "asset": asset,
                    "issuer": cfg["issuer"],
                    "etf_price_usd": round(etf_price, 4),
                    "etf_volume": q.get("volume", 0),
                    "etf_change_pct_today": round(q.get("change_pct", 0), 2),
                    "spot_price_usd": round(coin, 2),
                    "asset_per_share": round(g["per_share"], 9),
                    "asset_per_share_as_of": g["as_of"],
                    "implied_nav_per_share": round(g["nav"], 4),
                    "premium_discount_pct": round(g["gap"], 3),
                    "signal": g["signal"],
                    "side": side,
                    "trade_ticket": build_trade_ticket(sym, asset, side, g["gap"], etf_price, coin,
                                                       g["per_share"], g["nav"]),
                })

        # 4. Sort by absolute premium/discount
        results.sort(key=lambda x: -abs(x["premium_discount_pct"]))
        premiums = [r for r in results if r["signal"] == "PREMIUM"]
        discounts = [r for r in results if r["signal"] == "DISCOUNT"]
        fair = [r for r in results if r["signal"] == "FAIR"]

        # Top ARB opportunity = largest absolute deviation
        top_arb = results[0] if results else None
        max_abs = abs(top_arb["premium_discount_pct"]) if top_arb else 0

        # 5. State machine
        n_actionable = len(premiums) + len(discounts)
        if max_abs >= 1.0 or n_actionable >= 4:
            state = "ARB_RICH"
            state_desc = f"Multiple arb opportunities -- max |gap| {max_abs:.2f}%"
        elif n_actionable >= 1:
            state = "ACTIVE"
            state_desc = f"{n_actionable} actionable -- max |gap| {max_abs:.2f}%"
        else:
            state = "QUIET"
            state_desc = (f"{len(fair)} funds within ±0.4% of the coins they hold" if results
                          else "No fund could be checked today")
        if withheld:
            state_desc += f"; {len(withheld)} not checked"

        # 6. Telegram on alert-grade gap
        try:
            prev_p = ssm.get_parameter(Name=SSM_KEY)["Parameter"]["Value"]
            prev_state = json.loads(prev_p).get("state", "UNKNOWN")
        except Exception:
            prev_state = "UNKNOWN"
        if max_abs >= ALERT_THRESHOLD and state in ("ARB_RICH", "ACTIVE"):
            try:
                ssm.put_parameter(Name=SSM_KEY,
                                   Value=json.dumps({"state": state,
                                                       "max_abs": max_abs,
                                                       "as_of": dt.datetime.utcnow().isoformat() + "Z"}),
                                   Type="String", Overwrite=True)
                if top_arb:
                    msg = (f"*Crypto ETF Arb* {state} (was {prev_state})\n"
                           f"{top_arb['symbol']} {top_arb['signal']} "
                           f"{top_arb['premium_discount_pct']:+.2f}% vs {top_arb['asset']} NAV\n"
                           f"ETF ${top_arb['etf_price_usd']} | Spot {top_arb['asset']} "
                           f"${top_arb['spot_price_usd']:,.0f}\n\n"
                           f"https://justhodl.ai/retail-edges.html")
                    tg = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
                    body = json.dumps({"chat_id": TELEGRAM_CHAT, "text": msg,
                                        "parse_mode": "Markdown",
                                        "disable_web_page_preview": True}).encode()
                    req = urllib.request.Request(tg, data=body,
                                                  headers={"Content-Type": "application/json"})
                    urllib.request.urlopen(req, timeout=8)
            except Exception as e:
                print(f"telegram error: {e}")

        priors = {
            "ARB_RICH": {"win_rate": 75, "avg_pnl_pct": 0.6, "avg_hold_days": 2,
                          "basis": "ETF NAV deviations >1% mean-revert with 75%+ within 3 days (Madhavan 2022)"},
            "ACTIVE":    {"win_rate": 65, "avg_pnl_pct": 0.3, "avg_hold_days": 2,
                           "basis": "Deviations 0.4-1% mean-revert 60-70% within 3 days"},
            "QUIET":     {"win_rate": 50, "avg_pnl_pct": 0.0, "avg_hold_days": 0,
                           "basis": "No edge -- ETFs within fair-value band"},
        }

        recommended = top_arb if top_arb and max_abs >= PREMIUM_THRESHOLD else {
            "ticket": {"strategy": "No arb opportunities >0.4% gap. Watch."}
        }

        output = {
            "engine": "crypto-etf-arb",
            "version": "1.1.0",
            "as_of": dt.datetime.utcnow().isoformat() + "Z",
            "state": state,
            "previous_state": prev_state,
            "state_description": state_desc,
            "signal_strength": min(100, int(max_abs * 70 + n_actionable * 10)) if n_actionable else 0,
            "summary": {
                "n_etfs_scanned": len(BTC_ETFS) + len(ETH_ETFS),
                "n_quotes_received": len(quotes),
                "n_premium": len(premiums),
                "n_discount": len(discounts),
                "n_fair": len(fair),
                "n_withheld": len(withheld),
                "max_abs_gap_pct": round(max_abs, 3),
                "btc_spot_usd": round(btc_spot, 2),
                "eth_spot_usd": round(eth_spot, 2),
            },
            "current_readings": {
                "top_arb_symbols": [r["symbol"] for r in results[:5]],
                "all_btc_etfs": {r["symbol"]: r["premium_discount_pct"]
                                  for r in results if r["asset"] == "BTC"},
                "all_eth_etfs": {r["symbol"]: r["premium_discount_pct"]
                                  for r in results if r["asset"] == "ETH"},
            },
            "etfs": results,
            "withheld": withheld,
            "premium_setups": premiums[:6],
            "discount_setups": discounts[:6],
            "fair_priced": [{"symbol": r["symbol"], "asset": r["asset"],
                             "gap_pct": r["premium_discount_pct"]} for r in fair],
            "trigger_conditions": [
                {"name": "ETF quotes received", "current": len(quotes),
                 "threshold": ">=8", "satisfied": len(quotes) >= 8, "weight": 0.30},
                {"name": "Spot prices available", "current": 2 if btc_spot and eth_spot else 0,
                 "threshold": "=2", "satisfied": bool(btc_spot and eth_spot), "weight": 0.30},
                {"name": "Actionable arb gaps", "current": n_actionable,
                 "threshold": ">=1", "satisfied": n_actionable >= 1, "weight": 0.40},
            ],
            "forward_expectations": priors[state],
            "recommended_trade": recommended,
            "historical_episodes": [
                {"period": "ETHE pre-conversion Q2 2024",
                 "outcome": "Discount narrowed from -22% to -2% over 8 weeks pre-conversion"},
                {"period": "IBIT day-1 launch Jan 2024",
                 "outcome": "Premium spiked to +0.8% intraday; closed by APs within 2 days"},
                {"period": "GBTC pre-ETF (2023)",
                 "outcome": "Discount -47% in Dec 2022 -> closed to -2% pre-conversion"},
            ],
            "why_now_explainer": (
                f"### Crypto ETF Arb -- regime: {state}\n\n"
                f"{state_desc}.\n\n"
                f"Computes implied NAV per share for each spot crypto ETF "
                f"(BTC ETFs: {len(BTC_ETFS)}, ETH ETFs: {len(ETH_ETFS)}). Compares ETF market "
                f"price to NAV. Premium = ETF > NAV (sell ETF / buy spot). Discount = ETF < NAV "
                f"(buy ETF / sell spot). APs close gaps via creation/redemption typically within "
                f"1-3 days, giving retail a clean mean-reversion edge.\n\n"
                f"**Today**: max |gap| = {max_abs:.2f}%, {len(premiums)} premiums, {len(discounts)} discounts.\n"
                f"BTC spot ${btc_spot:,.0f} | ETH spot ${eth_spot:,.0f}"
                + ("\n\n**No gap is published for** " + "; ".join(
                    f"{w['symbol']} ({w['reason']})" for w in withheld) + "." if withheld else "")
            ),
            "methodology": (
                "Every 30 min during US market hours: (1) pull spot BTC/ETH from CMC API, "
                "(2) bulk-quote 15 spot crypto ETFs via FMP /stable/quote, (3) compute implied "
                "NAV per share = coins per share (the fund's coin count over its share count of the same day) * spot_price, (4) gap = (etf_price - nav) / "
                "nav * 100%, (5) classify PREMIUM/DISCOUNT/FAIR vs ±0.4% thresholds, "
                "(6) generate retail arb ticket per gap. Telegram alert when |gap| > 0.8%."
            ),
            "asset_per_share_baselines": {
                "btc_etfs": {r["symbol"]: r["asset_per_share"] for r in results if r["asset"] == "BTC"},
                "eth_etfs": {r["symbol"]: r["asset_per_share"] for r in results if r["asset"] == "ETH"},
                "note": ("Each fund's coin count over its share count of the same day, read every run. "
                         "A fund without both is listed under withheld."),
            },
            "sources": [
                "CoinMarketCap /v1/cryptocurrency/quotes/latest (BTC, ETH)",
                "FMP /stable/quote (bulk ETF quotes)",
                "data/etf-universe/f/{T}.json (coin count and share count per fund, by day)",
            ],
            "schedule": "Every 30 min during US market hours (13:30-21:00 UTC weekdays)",
            "run_duration_seconds": round(time.time() - started, 2),
        }

        s3.put_object(Bucket=S3_BUCKET, Key=S3_KEY,
                       Body=json.dumps(output, default=str).encode("utf-8"),
                       ContentType="application/json", CacheControl="public, max-age=300")

        return {"statusCode": 200,
                "body": json.dumps({
                    "ok": True, "state": state,
                    "max_abs_pct": round(max_abs, 3),
                    "n_premium": len(premiums),
                    "n_discount": len(discounts),
                    "duration_s": round(time.time() - started, 2),
                })}
    except Exception as e:
        return {"statusCode": 500,
                "body": json.dumps({"error": str(e),
                                     "trace": traceback.format_exc()[:1500]})}
