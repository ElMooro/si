"""justhodl-smart-money-holdings - which followed managers hold each stock (screener/smart-money-holdings.json).

v2.0.0 (2026-12-24, "Fold the weak pages in"): the figures come from data/institutions/followed.json and
/followed/stocks.json, where justhodl-institutions lays the followed managers out from the SEC's own 13F filings with
amendments, share splits, option lines and mistyped rows set right. Until then this engine read a provider's extract:
20 of the 64 managers a run (a live-call cap), so most of the roster was missing from the file. Same document, same
fields: the screener, justhodl-alpha-score and justhodl-alpha-daily-brief read it unchanged.

No provider is asked and nothing is started. When the institutions document cannot be read, the last file stands.
"""
import json
import os
import time
from datetime import datetime, timezone

import boto3

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
S3_KEY = "screener/smart-money-holdings.json"
FOLLOWED_KEY = "data/institutions/followed.json"
FOLLOWED_STOCKS_KEY = "data/institutions/followed/stocks.json"
VERSION = "2.0.0"

s3 = boto3.client("s3", region_name="us-east-1")

# Concentrated + active funds — high-signal positioning.
# Expanded from 24 → 35 via probe step 452 (2026-05-11). All CIKs validated
# against /institutional-ownership/holder-performance-summary?cik=X.
# Excludes pure index trackers (Vanguard / BlackRock / State Street / FMR) —
# they hold 4-5k stocks each and saying "Vanguard holds AAPL" is signal-free.
# Filer numbers checked against data/institutions/managers.json on 2026-12-23 (nine entries corrected).
# Sorted roughly by name fame + concentration density (most-concentrated first).
CONCENTRATED_FUNDS = [
    # ── Ultra-concentrated activists & value (≤50 holdings) ──
    ("0001067983", "Berkshire Hathaway"),          # Buffett · 42 · flagship value
    ("0002026053", "Pershing Square Capital"),     # Ackman · 11 · most-concentrated big fund
    ("0000921669", "Icahn Capital Management"),    # Icahn · 13 · NEW · activist legend
    ("0001517137", "Starboard Value"),             # Smith · 22 · NEW · activist
    ("0001300714", "Anchorage Capital"),           # 3 · NEW · ultra-concentrated
    # ("0001047644", "Davidson Kempner"),          # DROPPED Stage 16.6 — FMP stale (last 2015)
    # ("0001321655", "Discovery Capital Mgmt"),    # DROPPED Stage 16.6 — FMP stale (2023) + mislabeled in source
    ("0001112520", "Akre Capital Management"),    # 18 pos · $9.1B · concentrated value · CORRECTED (was mislabeled "Maverick Capital")
    ("0001273087", "Millennium Management"),       # Englander · 3905
    ("0001418814", "ValueAct Capital"),            # Ubben activist · 16
    ("0001061165", "Lone Pine Capital"),           # Mandel · 31
    ("0001167483", "Tiger Global Management"),     # Coleman · 54 · tech growth
    ("0001061768", "Baupost Group"),               # Klarman · 21 · value legend
    ("0001040273", "Third Point"),                 # Loeb · 44 · activist
    # ("0001079114", "Greenlight Capital"),        # DROPPED Stage 16.6 — FMP last has 2023 Q4 (Einhorn still files but FMP gap)
    # ── Concentrated active (50-150 holdings) ──
    ("0001135730", "Coatue Management"),           # Laffont · 52 · tech
    ("0001103804", "Viking Global Investors"),     # Halvorsen Tiger cub · 76
    # ("0001048445", "Elliott Investment Mgmt"),   # DROPPED Stage 16.6 — FMP last has 2019 Q4 (Singer still files but FMP gap)
    ("0001697748", "ARK Investment Management"),   # Cathie Wood · 180 · NEW · disruptive innovation
    ("0001020066", "Sands Capital Management"),    # 67 · NEW · correct CIK · growth
    ("0001536411", "Duquesne Family Office"),      # Druckenmiller · 62 · CORRECTED (was mislabeled "Canyon Capital")
    ("0000732905", "Tweedy, Browne"),              # 93 · NEW · legendary value
    ("0001313893", "Maple Capital"),               # 119 · NEW
    ("0001036325", "Davis Selected Advisers"),     # 112 · NEW · value
    ("0001029160", "Soros Fund Management"),       # macro · 244
    # ── Mid-diversified quants/macros (kept — high $ positions still signal) ──
    ("0001350694", "Bridgewater Associates"),      # Dalio · 1040 · macro
    ("0001037389", "Renaissance Technologies"),    # Simons · 3184 · quant
    ("0001179392", "Two Sigma Investments"),       # quant · 4041
    ("0001009207", "D.E. Shaw"),                   # quant · 4558
    ("0000923093", "Tudor Investment"),            # PTJ macro · 1719
    ("0001423053", "Citadel Advisors"),            # Griffin · 12508
    ("0001167557", "AQR Capital Management"),      # Asness quant · 3562 · NEW
    ("0001665241", "Schonfeld Strategic"),         # 2392 · NEW · multi-mgr quant
    ("0000902219", "Wellington Management"),       # 1912 · NEW · classic active mgr
    ("0001374170", "Norges Bank Investment Mgmt"), # Norway sovereign · 1577 · NEW
    # ── Stage 16.3: 17 funds resolved via SEC EDGAR full-text search ──
    # All CIKs are the authoritative SEC values + validated via FMP extract
    ("0001345471", "Trian Fund Management"),       # Peltz · 7 positions · $4.0B · activist legend
    ("0001647251", "TCI Fund Management"),         # Hohn · 9 · $53.6B · ULTRA-concentrated activist
    ("0001656456", "Appaloosa LP"),                # Tepper · 39 · $6.9B · macro/credit legend
    ("0000898382", "Omega Advisors / Cooperman"),  # Cooperman · 40 · $3.0B
    ("0001135778", "Miller Value Partners"),       # Bill Miller · 34 · $0.3B
    ("0001138995", "Glenview Capital Mgmt"),       # Robbins · 57 · $4.9B · healthcare · FIXED CIK
    ("0001387322", "Whale Rock Capital"),          # 32 · $7.8B · tech growth · FIXED CIK
    ("0001747057", "D1 Capital Partners"),         # 42 · $10.7B · growth
    ("0000949509", "Oaktree Capital Mgmt"),        # Howard Marks · 172 · $7.0B · distressed
    ("0000909661", "Farallon Capital Mgmt"),       # 151 · $21.2B
    ("0001325447", "First Eagle Investment Mgmt"), # 422 · $56.8B · global value
    ("0000807249", "GAMCO Investors / Gabelli"),   # Mario Gabelli · 1036 · $10.4B
    ("0001512857", "Brevan Howard Capital Mgmt"),  # Alan Howard · 1714 · $9.2B · macro
    ("0001448574", "Moore Capital Management"),    # Louis Bacon · 665 · $6.9B · macro
    ("0002051323", "Caxton Associates"),           # Bruce Kovner · 752 · $5.1B · macro
    ("0001562230", "Capital International Investors"), # Capital Group · 454 · $638B (large but kept)
    ("0002054122", "Balyasny / Longaeva Partners"), # Balyasny pod · 119 · $1.2B · multi-mgr
    # ── Stage 16.4: 6 funds added via second-pass SEC EDGAR (probe 461) ──
    # Name-match filter (display_name must contain core token) eliminated
    # the cross-matches that plagued 454b. All extract-validated.
    ("0000905567", "Yacktman Asset Management"),   # Don Yacktman · 76 pos · $7.5B · value legend
    ("0000936753", "Ariel Investments"),           # John Rogers · 108 pos · $9.3B · value
    ("0001353316", "Hound Partners"),              # Tiger cub · 37 pos · $0.7B
    ("0001835549", "Engine No. 1"),                # ExxonMobil activist · 6 pos · $0.1B
    ("0001897612", "T. Rowe Price Inv Mgmt"),      # 898 pos · $158.4B · mutual fund
    ("0001535630", "Element Capital Management"),  # Talpins macro · 55 pos · $0.2B
    # ── Stage 16.5: 10 funds added via probe 462 (Maverick + legendary value) ──
    # The famous-investor backbone is now complete: every major US value/growth
    # legend filing 13F is tracked.
    ("0000934639", "Maverick Capital"),            # Lee Ainslie · 179 pos · $9.3B · Tiger cub · CORRECT CIK
    ("0001720792", "Ruane Cunniff & Goldfarb"),    # Sequoia Fund · 48 pos · $6.4B · LEGENDARY value
    ("0001549575", "Mohnish Pabrai (Dalal Street)"), # 4 pos · $0.4B · ULTRA-concentrated value disciple
    ("0000883965", "Wally Weitz Investment Mgmt"), # 44 pos · $1.7B · concentrated value
    ("0000807985", "Mason Hawkins / Longleaf"),    # Southeastern Asset · 53 pos · $2.2B · value legend
    ("0001056831", "Bruce Berkowitz / Fairholme"), # 15 pos · $1.4B · concentrated value
    ("0001569049", "Light Street Capital"),        # 24 pos · $0.7B · tech-focused
    ("0001510387", "Joel Greenblatt / Gotham"),    # 1719 pos · $27.4B · Magic Formula Investing
    ("0001478735", "Two Sigma Advisers"),          # 2329 pos · $51.4B · sibling to Two Sigma Investments
    ("0001993888", "Pictet Asset Management"),     # 2102 pos · $94.8B · Swiss giant
]

# Min position size to include in the index by stock. A $5M position is kept whatever the manager's size; a smaller one
# is kept when it is a real part of the manager's book.
MIN_POSITION_VALUE = 5_000_000
MIN_PCT_OF_FUND = 0.02
MAX_HOLDERS_PER_SYMBOL = 24


def read(key):
    return json.loads(s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read())


def build(followed, table):
    """(the document, managers of the roster with no report for the quarter)."""
    roster = {int(cik): (cik, name) for cik, name in CONCENTRATED_FUNDS}
    assert table["columns"][:4] == ["manager", "shares", "value_usd", "pct_of_book"], table["columns"]
    reported = {m["cik"]: m for m in followed["managers"] if m["cik"] in roster}
    holdings, skipped = {}, 0
    for sym, row in table["stocks"].items():
        holders = []
        for h in row["h"]:
            if h[0] not in reported or not h[2]:
                continue
            if h[2] < MIN_POSITION_VALUE and (h[3] or 0) < MIN_PCT_OF_FUND:
                skipped += 1
                continue
            cik, name = roster[h[0]]
            holders.append({"cik": cik, "name": name, "shares": h[1], "value": h[2], "pct_of_fund": h[3]})
        if not holders:
            continue
        holders.sort(key=lambda x: -x["value"])
        kept = holders[:MAX_HOLDERS_PER_SYMBOL]
        pcts = [x["pct_of_fund"] for x in kept if x["pct_of_fund"] is not None]
        holdings[sym] = {"holders": kept, "max_pct_of_fund": max(pcts) if pcts else None, "n_high_conviction": sum(1 for x in pcts if x >= 5.0),
                         "n_flagship": sum(1 for x in pcts if x >= 10.0), "issuer_name": row.get("n") or None}
    year, quarter = int(followed["period"][:4]), int(followed["period"][5:7]) // 3
    label = "Q%d %d" % (quarter, year)
    funds = [{"cik": roster[c][0], "name": roster[c][1], "n_holdings": m["n"], "total_value": m["value"], "as_of_quarter": label, "source": "justhodl-institutions",
              "top_holdings": [{"symbol": h[0], "shares": h[2], "value": h[3], "name": h[1], "title_class": None, "pct_of_fund": h[4]} for h in m["holdings"] if h[0]][:10]}
             for c, m in reported.items()]
    funds.sort(key=lambda f: -(f["total_value"] or 0))
    missing = [name for cik, (_c, name) in roster.items() if cik not in reported]
    doc = {"version": VERSION, "source_used": "SEC 13F filings through justhodl-institutions", "institutions_generated_at": followed["generated_at"],
           "feed_basis": {"source": FOLLOWED_STOCKS_KEY, "institutions_version": followed.get("version"), "lines_under_the_floor": skipped},
           "as_of_quarter": label, "year": year, "quarter": quarter, "n_funds_scanned": len(funds), "n_funds_attempted": len(roster), "no_report_this_quarter": missing,
           "n_symbols": len(holdings), "holdings": holdings, "funds": funds}
    return doc, missing


def lambda_handler(event=None, context=None):
    started = time.time()
    followed, table = read(FOLLOWED_KEY), read(FOLLOWED_STOCKS_KEY)
    if followed.get("period") != table.get("period"):
        raise RuntimeError("the two institutions documents are of different quarters; the last file stands")
    doc, missing = build(followed, table)
    if len(doc["funds"]) < 30 or doc["n_symbols"] < 500:
        raise RuntimeError("only %d managers and %d stocks were read; the last file stands" % (len(doc["funds"]), doc["n_symbols"]))
    doc["generated_at"] = datetime.now(timezone.utc).isoformat()
    doc["elapsed_seconds"] = round(time.time() - started, 1)
    s3.put_object(Bucket=S3_BUCKET, Key=S3_KEY, Body=json.dumps(doc, allow_nan=False), ContentType="application/json", CacheControl="public, max-age=3600")
    out = {"n_funds": len(doc["funds"]), "n_symbols": doc["n_symbols"], "as_of": doc["as_of_quarter"], "no_report": missing, "elapsed_seconds": doc["elapsed_seconds"]}
    print("[smh] " + json.dumps(out))
    return {"statusCode": 200, "body": json.dumps(out)}
