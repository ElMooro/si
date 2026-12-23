"""
justhodl-google-trends - Real Google Trends engine (v2.0.0, 2026-12-11)

WHY THIS REPLACES google-trends-agent
=====================================
The legacy google-trends-agent Lambda used random.randint() to fabricate per-term search interest. Khalid's rule is
NO FAKE DATA - every number on a page must come from a real source. This engine asks Google Trends itself.

v2.0.0 (ops 7401, made-up numbers fix)
--------------------------------------
v1 had published nothing real since at least 2026-11-27: Google retired /trends/api/dailytrends (404) and every
explore call from Lambda answered 429. Worse, with nothing loaded v1 still wrote regime COMPLACENCY and a market
fear index of 0.0 - a calm reading made from missing data. v2:
  1. trending searches come from the public RSS feed trends.google.com/trending/rss?geo=US (title, approximate
     traffic, start time, the linked news stories);
  2. interest per term comes from explore -> widgetdata/multiline inside one browser-like session (Google's NID
     cookie from the Trends home page first; a 429 gets one fresh session and one retry), 90 days of daily points,
     Google's still-filling last day left out;
  3. an index, a regime or the fear index is only computed from terms that actually loaded; with none it is null
     and the composite is NO_DATA - never a calm default. A run that loads nothing at all does not overwrite the last
     good document (it fails, so the freshness monitor sees it) and sends no alert.

INDEX VALUES
============
Each term's series is Google's own 0-100 scale over the last 90 days (100 = that term's busiest day). An index is the
mean across its terms of: current = last complete day, prior_7d = the day a week earlier, delta_pp = the difference.
Regime per index: SPIKE (>=75 or +30), ELEVATED (>=55 or +15), WATCHING (>=30), TRANQUIL.

OUTPUT: data/google-trends.json      SCHEDULE: google-trends-sched cron(0 8 ? * * *)
"""
import http.cookiejar
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

import boto3

VERSION = "2.0.1"

S3_BUCKET = "justhodl-dashboard-live"
OUTPUT_KEY = "data/google-trends.json"

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

# Curated index terms (real query strings sent to Google)
INDEX_TERMS = {
    "crypto_fear": ["bitcoin crash", "crypto crash", "cryptocurrency scam"],
    "employment_stress": ["layoffs", "unemployment", "looking for a job"],
    "recession_fear": ["recession", "financial crisis", "stock market crash"],
    "melt_up_attention": ["buy stocks", "all time high", "trending stocks"],
    "fed_attention": ["fed rate hike", "fomc meeting", "powell speech"],
    "ai_hype": ["ai stocks", "nvidia stock", "openai"],
}
TIMEFRAME = "today 3-m"
RSS_URL = "https://trends.google.com/trending/rss?geo=US"
HOME_URL = "https://trends.google.com/trends/?geo=US"

HTTP_TIMEOUT = 20
TERM_PAUSE_S = 1.5
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
}

s3 = boto3.client("s3", region_name="us-east-1")
ssm = boto3.client("ssm", region_name="us-east-1")


# ═══════════════════════════════════════════════════════════════════════════
# GOOGLE TRENDS SOURCES
# ═══════════════════════════════════════════════════════════════════════════

def _strip_jsonp(text):
    """Google prefixes JSON answers with )]}' - start at the first { or [."""
    for i, ch in enumerate(text):
        if ch in "[{":
            return text[i:]
    return text


def _local(tag):
    return tag.rsplit("}", 1)[-1]


def _child_text(el, name):
    """Text of the first child whose local name is `name` (ht:approx_traffic and friends carry a namespace)."""
    for c in el:
        if _local(c.tag) == name:
            return (c.text or "").strip()
    return ""


def fetch_trending_rss(opener=None):
    """Today's trending searches in the US from Google's public RSS feed."""
    opener = opener or urllib.request.build_opener()
    req = urllib.request.Request(RSS_URL, headers=dict(HEADERS, Accept="application/rss+xml, application/xml, */*"))
    try:
        with opener.open(req, timeout=HTTP_TIMEOUT) as r:
            root = ET.fromstring(r.read())
    except Exception as e:  # noqa: BLE001
        print(f"  trending rss err: {str(e)[:120]}")
        return []
    return parse_trending_items(root)


def parse_trending_items(root):
    out = []
    for it in root.iter("item"):
        title = _child_text(it, "title")
        if not title:
            continue
        news = []
        for n in [c for c in it if _local(c.tag) == "news_item"][:3]:
            news.append({"title": _child_text(n, "news_item_title"), "source": _child_text(n, "news_item_source"),
                         "url": _child_text(n, "news_item_url")})
        out.append({"title": title, "traffic_estimate": _child_text(it, "approx_traffic"),
                    "started": _child_text(it, "pubDate"), "news": [x for x in news if x["title"]]})
    return out


class TrendsSession:
    """One browser-like session: Google's NID cookie from the Trends home page, then explore + widgetdata."""

    def __init__(self):
        self.new()

    def new(self):
        self.jar = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar))
        try:
            with self.opener.open(urllib.request.Request(HOME_URL, headers=dict(HEADERS, Accept="text/html,*/*")),
                                  timeout=HTTP_TIMEOUT) as r:
                r.read()
        except Exception as e:  # noqa: BLE001
            print(f"  trends home err: {str(e)[:100]}")
        self.cookies = sorted(c.name for c in self.jar)

    def get_json(self, url):
        with self.opener.open(urllib.request.Request(url, headers=HEADERS), timeout=HTTP_TIMEOUT) as r:
            return json.loads(_strip_jsonp(r.read().decode("utf-8", "replace")))

    def timeline(self, term, geo="US"):
        """[(date, value)] of complete days for one term, or (None, reason)."""
        req = {"comparisonItem": [{"keyword": term, "geo": geo, "time": TIMEFRAME}], "category": 0, "property": ""}
        explore = ("https://trends.google.com/trends/api/explore?hl=en-US&tz=0&req="
                   + urllib.parse.quote(json.dumps(req)))
        for attempt in (1, 2):
            try:
                w = [x for x in self.get_json(explore).get("widgets", []) if x.get("id") == "TIMESERIES"]
                if not w:
                    return None, "no timeseries widget"
                multi = ("https://trends.google.com/trends/api/widgetdata/multiline?hl=en-US&tz=0&req="
                         + urllib.parse.quote(json.dumps(w[0]["request"])) + "&token=" + urllib.parse.quote(w[0]["token"]))
                rows = (self.get_json(multi).get("default") or {}).get("timelineData") or []
                out = []
                for t in rows:
                    if t.get("isPartial"):
                        continue
                    v = (t.get("value") or [None])[0]
                    if v is None:
                        continue
                    day = datetime.fromtimestamp(int(t["time"]), timezone.utc).strftime("%Y-%m-%d")
                    out.append((day, int(v)))
                return (out, None) if out else (None, "empty timeline")
            except urllib.error.HTTPError as e:
                if e.code == 429 and attempt == 1:
                    print(f"  {term}: 429, new session and one retry")
                    time.sleep(5)
                    self.new()
                    continue
                return None, "HTTP %s" % e.code
            except Exception as e:  # noqa: BLE001
                return None, "%s: %s" % (type(e).__name__, str(e)[:80])
        return None, "HTTP 429"


# ═══════════════════════════════════════════════════════════════════════════
# INDEX COMPUTATION
# ═══════════════════════════════════════════════════════════════════════════

def regime_of(cur, delta):
    if cur >= 75 or delta >= 30:
        return "SPIKE"
    if cur >= 55 or delta >= 15:
        return "ELEVATED"
    if cur >= 30:
        return "WATCHING"
    return "TRANQUIL"


def week_mean(tl, back=0):
    """Mean of seven complete days ending `back` days before the last one. Search interest swings with the day of the
    week (recession read 56 on a weekday and 17 on a Sunday), so one day never stands for the level."""
    days = [v for _, v in (tl[-7 - back:len(tl) - back])]
    return sum(days) / len(days)


def fetch_index_data(session, index_name, terms):
    """Mean across the terms that loaded: the last seven complete days, and the seven days before them."""
    per_term, errors = {}, {}
    for term in terms:
        tl, err = session.timeline(term)
        if tl and len(tl) >= 14:
            per_term[term] = tl
        else:
            errors[term] = err or "fewer than 14 days"
        time.sleep(TERM_PAUSE_S)
    if not per_term:
        return {"current": None, "prior_7d": None, "delta_pp": None, "regime": None, "err": "no term loaded",
                "n_terms_loaded": 0, "terms": terms, "term_errors": errors}
    cur = sum(week_mean(tl) for tl in per_term.values()) / len(per_term)
    prior = sum(week_mean(tl, 7) for tl in per_term.values()) / len(per_term)
    delta = cur - prior
    return {
        "current": round(cur, 1),
        "prior_7d": round(prior, 1),
        "delta_pp": round(delta, 1),
        "regime": regime_of(cur, delta),
        "as_of": max(tl[-1][0] for tl in per_term.values()),
        "n_terms_loaded": len(per_term),
        "terms": terms,
        "per_term_current": {t: round(week_mean(tl), 1) for t, tl in per_term.items()},
        "basis": "mean of the last 7 complete days against the 7 days before",
        "last_day": round(sum(tl[-1][1] for tl in per_term.values()) / len(per_term), 1),
        "per_term_last_30d": {t: [v for _, v in tl[-30:]] for t, tl in per_term.items()},
        "term_errors": errors,
    }


def composite_regime(indices):
    """Market-attention composite from the indices that loaded; NO_DATA when the four core ones are all missing."""
    core = {k: (indices.get(k) or {}).get("regime") for k in ("crypto_fear", "recession_fear", "melt_up_attention", "employment_stress")}
    have = {k: v for k, v in core.items() if v}
    if not have:
        return "NO_DATA", "Google Trends returned no usable series on this run"
    crypto, rec, melt = core["crypto_fear"], core["recession_fear"], core["melt_up_attention"]
    n_spike = sum(1 for r in have.values() if r == "SPIKE")
    n_elev = sum(1 for r in have.values() if r == "ELEVATED")
    if crypto in ("SPIKE", "ELEVATED") and rec in ("SPIKE", "ELEVATED"):
        return "CRISIS_ATTENTION", "Multiple fear indices spiking - retail fear engaged"
    if melt == "SPIKE" and crypto in ("TRANQUIL", "WATCHING"):
        return "MELT_UP_ATTENTION", "Melt-up curiosity dominant; fear indices muted - euphoria risk"
    if n_spike >= 1 or n_elev >= 2:
        return "STRESS_BUILDING", "One+ fear indices elevated; widening retail concern"
    if len(have) == 4 and all(r == "TRANQUIL" for r in have.values()):
        return "COMPLACENCY", "All retail attention indices tranquil - complacency or pre-event quiet"
    return "NORMAL", "Mixed retail attention; no clear signal" + ("" if len(have) == 4 else " (%d of 4 core indices loaded)" % len(have))


def weighted(parts):
    """Weighted mean over the parts whose value loaded (weights re-normalised); None when none did."""
    got = [(v, w) for v, w in parts if v is not None]
    if not got:
        return None
    return round(sum(v * w for v, w in got) / sum(w for _, w in got), 1)


# ═══════════════════════════════════════════════════════════════════════════
# TELEGRAM
# ═══════════════════════════════════════════════════════════════════════════

def get_chat_id():
    if TELEGRAM_CHAT_ID: return TELEGRAM_CHAT_ID
    try:
        return ssm.get_parameter(Name="/justhodl/telegram/chat_id",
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


# ═══════════════════════════════════════════════════════════════════════════
# HANDLER
# ═══════════════════════════════════════════════════════════════════════════

def lambda_handler(event, context):
    started = time.time()
    print(f"=== google-trends v{VERSION} · {datetime.now(timezone.utc).isoformat()} ===")

    try:
        prior_payload = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=OUTPUT_KEY)["Body"].read())
        prior_regime = prior_payload.get("composite_regime")
    except Exception:  # noqa: BLE001
        prior_regime = None

    print("  fetching trending searches (RSS)...")
    daily = fetch_trending_rss()
    print(f"  trending: {len(daily)} items")

    session = TrendsSession()
    print(f"  session cookies: {session.cookies}")
    indices = {}
    for name, terms in INDEX_TERMS.items():
        idx = fetch_index_data(session, name, terms)
        indices[name] = idx
        if idx.get("current") is None:
            print(f"    {name}: no data {idx.get('term_errors')}")
        else:
            print(f"    {name}: cur={idx['current']} prior={idx['prior_7d']} d={idx['delta_pp']:+}pp {idx['regime']} "
                  f"({idx['n_terms_loaded']}/{len(terms)} terms)")

    n_loaded = sum(1 for idx in indices.values() if idx.get("current") is not None)
    if n_loaded == 0 and not daily:
        print("  nothing loaded from Google - last good document kept, no alert")
        raise RuntimeError("google-trends: no trending items and no index loaded")

    comp_regime, comp_signal = composite_regime(indices)
    cur = {k: (indices.get(k) or {}).get("current") for k in INDEX_TERMS}
    market_fear_index = weighted([(cur["crypto_fear"], 0.3), (cur["recession_fear"], 0.4), (cur["employment_stress"], 0.3)])
    fear_mean = weighted([(cur["crypto_fear"], 0.5), (cur["recession_fear"], 0.5)])
    bull_bear_pulse = round(cur["melt_up_attention"] - fear_mean, 1) if (cur["melt_up_attention"] is not None and fear_mean is not None) else None

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "generated_at_unix": int(time.time()),
        "version": VERSION,
        "source": "Google Trends (trends.google.com): trending-searches RSS + explore/widgetdata daily interest, 90 days, "
                  "Google's 0-100 scale. Real values only; anything that did not load is null.",
        "timeframe": TIMEFRAME,
        "elapsed_seconds": round(time.time() - started, 1),
        "daily_trending_us": daily,
        "n_daily_trending": len(daily),
        "indices": indices,
        "market_fear_index": market_fear_index,
        "bull_bear_pulse": bull_bear_pulse,
        "composite_regime": comp_regime,
        "composite_signal": comp_signal,
        "regime_changed_from_prior": bool(prior_regime and prior_regime != comp_regime),
        "thresholds": {"spike_value": 75, "spike_delta": 30, "elevated_value": 55, "elevated_delta": 15, "watching_value": 30},
        "n_indices_loaded": n_loaded,
        "n_indices": len(INDEX_TERMS),
    }

    s3.put_object(Bucket=S3_BUCKET, Key=OUTPUT_KEY,
                  Body=json.dumps(payload, separators=(",", ":"), default=str).encode("utf-8"),
                  ContentType="application/json", CacheControl="public, max-age=1800")
    print("  data/google-trends.json written")

    alert_sent = False
    real_change = (prior_regime and prior_regime != comp_regime and "NO_DATA" not in (prior_regime, comp_regime))
    if real_change:
        lines = [f"🔎 *Google Trends · {datetime.now(timezone.utc).strftime('%b %d')}*\n",
                 f"⚡ {comp_regime}", f"_(was {prior_regime})_", f"_{comp_signal}_\n",
                 f"📊 Crypto Fear: {cur['crypto_fear']}  · Recession: {cur['recession_fear']}",
                 f"📊 Employment Stress: {cur['employment_stress']}  · Melt-Up: {cur['melt_up_attention']}",
                 f"📊 Market Fear Index: {market_fear_index}  · B/B Pulse: {bull_bear_pulse}"]
        if daily:
            lines.append(f"\n🔥 Top trending: {', '.join(d['title'][:25] for d in daily[:5])}")
        alert_sent = send_telegram("\n".join(lines))
        if alert_sent:
            print("  telegram sent")

    return {"statusCode": 200, "body": json.dumps({
        "success": True, "version": VERSION, "n_daily_trending": len(daily), "n_indices_loaded": n_loaded,
        "composite_regime": comp_regime, "market_fear_index": market_fear_index, "bull_bear_pulse": bull_bear_pulse,
        "regime_changed": bool(real_change), "alert_sent": alert_sent, "elapsed_seconds": payload["elapsed_seconds"],
        "session_cookies": session.cookies,
    })}
