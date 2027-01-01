"""
justhodl-global-markets 2.0 - every stock market the warehouse can price, with its bonds, its sovereign credit and
what was behind its move.

WHAT IT PUBLISHES
=================
  data/global-markets-desk.json      the desk: one row per country - its stock market in dollars and in its own
                                     currency over seven windows, whether it is booming or dumping (and why it is
                                     rated so), its currency, its 10-year yield, its sovereign CDS, its SovCISS / CISS,
                                     the companies that led it, and what the data says was behind its move
  data/global-markets/<ISO3>.json    one document per country: the daily series, every company of its basket, its
                                     sectors, the dated releases and the headlines (written only when it changed)
  data/moves/world.json              the phone app's small copy of the desk (aws/shared/phone_world.py)
  data/global-markets.json           the first engine's document, key for key, for the engines and pages that read it
                                     (justhodl-regime-composite, justhodl-morning-intelligence, justhodl-ai-chat,
                                     global-macro.html, global/, composite/)

WHERE IT READS
==============
Only the site's own bucket (gm_warehouse.py lists every key).  No provider is asked, no key is used: the first engine
asked a price provider for fifteen funds on every run.

EVENTS
======
  {}                  the daily run
  {"dry_run": true}   build everything, write nothing, send nothing
  {"quiet": true}     write, but send no Telegram message (a first run by hand)
"""
from datetime import datetime, timezone
import hashlib
import json
import os
import time
import urllib.request

import boto3

import gm_desk as D
import gm_legacy as G
import gm_universe as U
import gm_warehouse as W
import phone_world

VERSION = D.VERSION
S3_BUCKET = "justhodl-dashboard-live"
OUTPUT_KEY = "data/global-markets.json"
DESK_KEY = "data/global-markets-desk.json"
PHONE_KEY = "data/moves/world.json"                          # the phone app's small copy of the desk
COUNTRY_ROOT = "data/global-markets/"
STATE_KEY = COUNTRY_ROOT + "state.json"
MIN_MARKETS = 30            # a desk with fewer priced stock markets than this is not published: the last one stands
MIN_LEGACY = 10             # the first engine's document is not replaced by one with fewer than this of its fifteen funds

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

_clients = {}


def _client(name):
    if name not in _clients:
        _clients[name] = boto3.client(name, region_name="us-east-1")
    return _clients[name]


def get_chat_id():
    if TELEGRAM_CHAT_ID: return TELEGRAM_CHAT_ID
    try:
        return _client("ssm").get_parameter(Name="/justhodl/telegram/chat_id",
                                             WithDecryption=True)["Parameter"]["Value"]
    except Exception: return None


def send_telegram(text):
    if not TELEGRAM_TOKEN: return False
    chat = get_chat_id()
    if not chat: return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
        body = json.dumps({"chat_id": chat, "text": text[:4096],
                            "parse_mode": "Markdown",
                            "disable_web_page_preview": True}).encode()
        req = urllib.request.Request(url, data=body,
            headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=10)
        return True
    except Exception as e:
        print(f"  tg err: {str(e)[:80]}")
        return False


def body_of(doc):
    return json.dumps(doc, separators=(",", ":"), default=str, sort_keys=True).encode("utf-8")


def put(s3, key, body):
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl="public, max-age=900")


def alert_text(composite, prior_regime, now):
    """The first engine's message, word for word."""
    lines = [f"🌍 *Global Markets · {now.strftime('%b %d %H:%M')} UTC*\n",
              f"⚡ {composite['composite_regime']}",
              f"_{composite['composite_signal']}_\n",
              f"📊 SPY: {composite['spy_20d']:+.1f}% 20d · Intl avg: {composite['intl_avg_20d']:+.1f}%",
              f"🥇 Top 3 (20d): {' · '.join(composite['top_3_by_20d'])}",
              f"🥉 Bottom 3: {' · '.join(composite['bottom_3_by_20d'])}",
              f"⚖️  QQQ-SPY: {composite['pairs']['qqq_minus_spy_20d']:+.1f}pp · "
              f"IWM-SPY: {composite['pairs']['iwm_minus_spy_20d']:+.1f}pp"]
    if prior_regime and prior_regime != composite["composite_regime"]:
        lines.insert(2, f"_(was {prior_regime})_")
    return "\n".join(lines)


def lambda_handler(event=None, context=None):
    event = event or {}
    dry = bool(event.get("dry_run"))
    quiet = dry or bool(event.get("quiet"))
    started, now = time.time(), datetime.now(timezone.utc)
    print(f"=== global-markets v{VERSION} · {now.isoformat()} · dry_run={dry} quiet={quiet} ===")
    s3 = _client("s3")
    store = W.Store(s3, S3_BUCKET)
    prior = store.optional(OUTPUT_KEY) or {}
    prior_regime = prior.get("composite_regime")
    store.missing.clear()

    built, desk_error = None, None
    try:
        built = D.build(store, now, log=print)
    except Exception as exc:                               # noqa: BLE001 - the first engine's document is still owed to its readers
        desk_error = exc
        print(f"  ✗ desk not built: {type(exc).__name__}: {str(exc)[:300]}")
    funds = built["funds"] if built else W.load_funds(store, [m["sym"] for m in U.LEGACY])[0]
    legacy = G.document(U.LEGACY, funds, prior_regime, started, now)
    composite = legacy["composite"]
    out = {"success": desk_error is None, "version": VERSION, "dry_run": dry, "n_etfs": legacy["n_etfs"], "n_with_data": legacy["n_with_data"],
           "composite_regime": legacy["composite_regime"], "spy_20d": composite["spy_20d"], "intl_avg_20d": composite["intl_avg_20d"],
           "us_minus_intl_20d_pp": composite["us_minus_intl_20d_pp"], "top_3": composite["top_3_by_20d"], "alert_sent": False}

    desk_ok = False
    if built:
        desk = built["desk"]
        cov = desk["coverage"]
        desk_ok = cov["with_stocks"] >= MIN_MARKETS
        out.update({"countries": cov["countries"], "with_stocks": cov["with_stocks"], "booming": desk["lists"]["booming"], "dumping": desk["lists"]["dumping"],
                    "as_of": desk["as_of"]["stocks"], "left_out": len(desk["left_out"]), "reads": desk["reads"]})
        legacy["desk"] = {"key": DESK_KEY, "schema": desk["schema"], "published": desk_ok, "countries": cov["countries"], "with_stocks": cov["with_stocks"],
                          "as_of": desk["as_of"]["stocks"], "booming": desk["lists"]["booming"], "dumping": desk["lists"]["dumping"]}
        if not desk_ok:
            print(f"  ✗ desk holds {cov['with_stocks']} priced markets, under {MIN_MARKETS}: not published, the last one stands")

    if legacy["n_with_data"] < MIN_LEGACY:
        raise RuntimeError("only %d of the fifteen funds could be read from the warehouse: nothing written, the last documents stand" % legacy["n_with_data"])

    if not dry:
        written = 0
        if built and desk_ok:
            state = store.optional(STATE_KEY) or {}
            hashes = dict(state.get("hashes") or {})
            for iso3, doc in built["countries"].items():
                body = body_of(doc)
                sha = hashlib.sha256(body).hexdigest()
                if hashes.get(iso3) != sha:
                    put(s3, COUNTRY_ROOT + iso3 + ".json", body)
                    hashes[iso3] = sha
                    written += 1
            built["desk"]["elapsed_seconds"] = round(time.time() - started, 1)
            built["desk"]["country_documents"] = {"root": COUNTRY_ROOT, "n": len(built["countries"]), "written_this_run": written}
            put(s3, DESK_KEY, body_of(built["desk"]))
            try:                                           # the small copy owes the desk nothing: without it the phone keeps the last one
                small = phone_world.build(json.loads(body_of(built["desk"])))
                if small:
                    put(s3, PHONE_KEY, body_of({"engine": "justhodl-global-markets", "version": VERSION, "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), **small}))
            except Exception as exc:                       # noqa: BLE001
                print(f"  ✗ phone copy not written: {type(exc).__name__}")
            put(s3, STATE_KEY, body_of({"schema": "global-markets-state.v1", "updated_at": now.isoformat(timespec="seconds"), "version": VERSION, "hashes": hashes}))
            print(f"  ✓ desk written: {out['countries']} countries, {out['with_stocks']} with a stock market; {written} of {len(built['countries'])} country documents changed")
        legacy["elapsed_seconds"] = round(time.time() - started, 1)
        s3.put_object(Bucket=S3_BUCKET, Key=OUTPUT_KEY, Body=json.dumps(legacy, separators=(",", ":"), default=str).encode("utf-8"),
                      ContentType="application/json", CacheControl="public, max-age=900")
        print("  ✓ global-markets.json written")
        out["country_documents_written"] = written

    rc = (prior_regime != composite["composite_regime"]) if prior_regime else False
    extreme_diff = abs(composite["us_minus_intl_20d_pp"]) >= 5
    if (rc or extreme_diff) and not quiet:
        out["alert_sent"] = send_telegram(alert_text(composite, prior_regime, now))
        if out["alert_sent"]: print("  ✓ telegram sent")
    out["elapsed_seconds"] = round(time.time() - started, 1)
    if desk_error is not None:
        raise RuntimeError("the first engine's document was written; the desk was not built: %s: %s" % (type(desk_error).__name__, str(desk_error)[:300]))
    return {"statusCode": 200, "body": json.dumps(out, default=str)}
