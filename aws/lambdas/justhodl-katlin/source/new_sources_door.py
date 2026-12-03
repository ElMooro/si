"""The entry point of the buy desk: Massive's stand-in is put in place, and two lanes get a second source.

Khalid, 2026-12-02: "Now rewire the engines to the new sources instead of massive and keep working so that we can
cancel massive subscription as soon as you are done".

The engine's own file is held function by function by other lanes' tests (a legacy copy is compared with it) and is
not edited.  This module replaces the two names the engine looks up (load_splits, bank_intraday) and hands the event to
the engine's handler.  Which source is asked first follows the fleet's switch (aws/shared/massive_standin.mode()):

    auto            Massive first, exactly as the engine asks it; the second source only when Massive fails
    first / off     the second source first; Massive only for what it does not give

1. The coin lane (the engine's own poly_aggs("X:<coin>USD", 1, "day", ...)).  Nothing is replaced here: with the
   stand-in in place and the switch on "first", a coin's daily bars come from the warehouse, its volume at the level of
   Massive's venues (the coin bank's factor), so the engine's own coin series keeps its level when a day is added.
   Measured 2026-12-03: with Massive on, 88 of the engine's 93 coins answered "HTTP Error 429" - Massive's coin access
   is its free tier.

2. The splits list (load_splits).  The engine rebases its own bars for every split since SPLIT_REPAIR_SINCE and asks
   Massive for the whole market's splits by date.  The second source is the warehouse's own list of the same rows,
   data/warm/massive-standin/splits-recent/latest.json.gz (justhodl-actions-index 1.1.0: Massive's own rows while it
   feeds the bank, FMP's calendar after).  A list that does not reach back to SPLIT_REPAIR_SINCE is not used.

3. The 4-hour lane (bank_intraday).  The second source is FMP's 4-hour bars, asked with the key the engine already
   holds.  A stock's FMP bars are the regular session's (09:30 and 13:30 New York: two a day, a standard 4h chart);
   Massive's also carry the thin bars before and after the session (four a day).  A coin's run round the clock and its
   volume, kept by FMP in dollars, is turned into coins.  Measured (ops 7184): 97 bars for 70 days of AAPL.

Rehearsed on the runner over the real network (ops 7194, 2026-12-03): the warehouse's list gave the engine Massive's own
splits on 357 of 357 listed tickers; FMP gave 97 bars a name for 70 days, the session's last close within 1% of
Massive's on 6 of 7 names (a two-dollar stock was 2.3% apart).

Nothing here is guessed: when neither source answers, the engine gets what it got before (an error it reports itself).
To take it out: config.json's handler back to lambda_function.lambda_handler.
"""
import gzip
import json
import urllib.parse
from datetime import datetime, timedelta, timezone

try:
    import massive_standin
    massive_standin.install()
except Exception as _exc:  # noqa: BLE001 - the engine starts whatever happens here
    massive_standin = None
    print("[new-sources-door] the stand-in is not in place: %s" % str(_exc)[:120])

import lambda_function as engine  # noqa: E402

SPLITS_SHELF = "data/warm/massive-standin/splits-recent/latest.json.gz"
_engine_load_splits = engine.load_splits
_engine_bank_intraday = engine.bank_intraday
_said = set()


def _say(text):
    if text not in _said:
        _said.add(text)
        print("[new-sources-door] " + text)


def massive_first():
    """True when the fleet's switch puts the new sources before Massive for this engine."""
    try:
        return massive_standin is not None and massive_standin.mode() in ("first", "off")
    except Exception:  # noqa: BLE001
        return False


# ------------------------------------------------------------------------------------------------ the splits list
def shelf_splits():
    """The whole market's splits since the engine's boundary, in the engine's own row shape, or None."""
    try:
        doc = json.loads(gzip.decompress(engine.s3.get_object(Bucket=engine.BUCKET, Key=SPLITS_SHELF)["Body"].read()))
    except Exception:  # noqa: BLE001
        return None
    rows = doc.get("results") if isinstance(doc, dict) else None
    if not isinstance(rows, list) or not doc.get("since") or str(doc["since"]) > engine.SPLIT_REPAIR_SINCE:
        return None
    out = []
    for r in rows:
        try:
            day = str(r.get("execution_date"))[:10]
            a, b = float(r.get("split_from")), float(r.get("split_to"))
            if len(day) == 10 and day >= engine.SPLIT_REPAIR_SINCE and a > 0 and b > 0:
                out.append({"ticker": str(r.get("ticker") or "").upper(), "execution_date": day, "split_from": a, "split_to": b})
        except Exception:  # noqa: BLE001
            continue
    return out


def _from_the_shelf(today):
    rows = shelf_splits()
    if rows is None:
        return None
    engine.s3_put_json(engine.SPLITS_KEY, {"banked_at": today, "since": engine.SPLIT_REPAIR_SINCE, "n": len(rows), "splits": rows,
                                           "source": "warehouse: " + SPLITS_SHELF})
    _say("the splits list is the warehouse's own (%d rows since %s)" % (len(rows), engine.SPLIT_REPAIR_SINCE))
    return rows


def load_splits(today):
    kept = engine.s3_json_quiet(engine.SPLITS_KEY) or {}
    if kept.get("banked_at") == today and kept.get("splits") is not None:
        return kept["splits"]                         # the engine's own rule: one list a day
    if massive_first():
        rows = _from_the_shelf(today)
        if rows is not None:
            return rows
        return _engine_load_splits(today)
    try:
        return _engine_load_splits(today)
    except Exception:
        rows = _from_the_shelf(today)
        if rows is None:
            raise
        return rows


# ------------------------------------------------------------------------------------------------ the 4-hour lane
def fmp_4h(sym, asset_class, frm, today):
    """FMP's 4-hour bars in the bank's own row shape [UTC stamp, o, h, l, c, v], oldest first; [] when FMP has none."""
    if not engine.FMP_KEY:
        raise RuntimeError("no FMP key in env")
    from zoneinfo import ZoneInfo
    coin = asset_class == "crypto"
    url = "https://financialmodelingprep.com/stable/historical-chart/4hour?%s" % urllib.parse.urlencode(
        {"symbol": (sym + "USD") if coin else sym.replace(".", "-"), "from": frm, "to": today, "apikey": engine.FMP_KEY})
    got = engine.poly_get(url)                       # the engine's plain JSON GET; the address is never printed
    if not isinstance(got, list):
        raise RuntimeError("fmp 4h: not a list")
    zone, out = (timezone.utc if coin else ZoneInfo("America/New_York")), {}
    for x in got:
        try:
            at = datetime.strptime(str(x["date"])[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=zone).astimezone(timezone.utc)
            c = float(x["close"])
            if c <= 0:
                continue
            v = float(x.get("volume") or 0.0)
            out[at] = [at.strftime("%Y-%m-%dT%H:%MZ"), float(x.get("open") or c), float(x.get("high") or c), float(x.get("low") or c), c, (v / c) if coin else v]
        except Exception:  # noqa: BLE001
            continue
    return [out[k] for k in sorted(out)]


def _bank_from_fmp(sym, asset_class, today):
    """(document, status) like the engine's own bank_intraday, from FMP; (None, why) when FMP gives nothing."""
    frm = (datetime.strptime(today, "%Y-%m-%d") - timedelta(days=70)).strftime("%Y-%m-%d")
    try:
        rows = fmp_4h(sym, asset_class, frm, today)
    except Exception as exc:  # noqa: BLE001 - the text of a network error can carry the address: only its kind is kept
        return None, "err:fmp %s" % type(exc).__name__
    if not rows:
        return None, "err:fmp no bars"
    doc = {"symbol": sym, "source": "fmp %s 4h (%s)" % (sym, "round the clock" if asset_class == "crypto" else "regular session"),
           "rows": rows, "banked_at": engine.now_iso(), "n": len(rows)}
    engine.s3_put_json(engine.INTRADAY_ROOT + sym + ".json.gz", doc, gz=True)
    return doc, "ok:%d" % len(rows)


def bank_intraday(sym, asset_class, today):
    if massive_first():
        doc, status = _bank_from_fmp(sym, asset_class, today)
        if doc is not None:
            _say("4-hour bars are FMP's (regular session for a stock)")
            return doc, status
        return _engine_bank_intraday(sym, asset_class, today)
    doc, status = _engine_bank_intraday(sym, asset_class, today)
    if doc is None or not doc.get("rows"):
        other, other_status = _bank_from_fmp(sym, asset_class, today)
        if other is not None:
            _say("4-hour bars are FMP's where Massive gave none")
            return other, other_status
    return doc, status


engine.load_splits = load_splits
engine.bank_intraday = bank_intraday


def lambda_handler(event, context):
    return engine.lambda_handler(event, context)
