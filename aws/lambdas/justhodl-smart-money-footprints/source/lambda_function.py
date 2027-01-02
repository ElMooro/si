"""justhodl-smart-money-footprints - who is buying, selling and accumulating each stock, from every free footprint.

Khalid 2026-12-11: "Audit my system and add anything thats necessary to track smart money. Buying and selling and
accumulation ... add whatever necessary to smart money foot prints."

The audit (ops 7444) found the footprints already banked, each on its own desk: every 13F filer quarter on quarter
(justhodl-institutions), every N-PORT fund (justhodl-fund-owners), ETF creations looked through to the stock
(justhodl-etf-universe), Form 4 and 13D / 13G (justhodl-ownership-feed), the chart's campaign marks and now each
stock's tape accumulation read (justhodl-campaign-scan 1.1.0), FINRA's dark-pool weeks, short interest, the borrow
fee, fails to deliver, Congress and the companies' own buybacks. Nothing put them side by side for one stock, so
nothing said whether the footprints agree. This engine does: one row per stock with one leg per footprint
(fp_build.py), a footprint -100..+100, boards of the stocks the footprints buy and sell, and a market-wide panel.

Khalid 2026-12-11 (1.1.0): "You should expand it to include etfs, gold, silver, metal, crypto, etfs inflows and
outflows , leverage and every asset". fp_assets.py scores every ETF (tape, creations and redemptions, 13F and N-PORT
holders, short interest), every asset market (CFTC positioning, its ETFs' flows and tape, 13F in its ETFs, crypto
exchange flows), ETF inflow and outflow boards, and a leverage panel (margin debt, hedge funds in futures, leveraged
ETF bets, crypto leverage). Writes .../assets.json and .../etfs.json; ETFs get .../t/<TICKER>.json too.

Reads S3 only. Writes data/smart-money-footprints.json (panel and boards), .../stocks.json (every stock, columnar),
.../t/<TICKER>.json (one stock's legs and reasons) and .../history.json (the panel, a row a day). Logs the strongest
footprints as graded signals (smart_money_footprint, 5 / 21 / 63 days) so their record builds in the signal ledger.
Daily 22:50 UTC, after the ownership feed (21:37) and the COT desk (22:10); the tape is the morning's campaign scan.
"""
from __future__ import annotations

import hashlib
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import boto3
from botocore.config import Config

import bank_enrich          # aws/shared: the whole-market factor book (identity, market cap, short interest) - S3 only
import borrow_read          # aws/shared: the one reader of the borrow bank
import chain_guard          # the fleet-wide trigger cap: every engine start is admitted, counted and stamped
from signals_emit import log_signal

import fp_assets as A
import fp_build as B

VERSION = "1.1.4"   # 1.1.4 (2027-01-01): a fund whose share count stopped coming has no flows, instead of its last ones. 1.1.3 (2026-12-30): 13F is read for 45 days, like N-PORT; justhodl-institutions writes only when new filings come, so a quiet holiday week left it "older than 4 days" and the ETF table lost 1,389 funds, TQQQ and SQQQ among them.
# 1.1.2 (2026-12-25): a ticker file that says the same as yesterday is not written again (weekends, holidays)
ENGINE = "justhodl-smart-money-footprints"
CONTRACT = "smart-money-footprints.v1"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT = "data/smart-money-footprints"
OUT_KEY = OUT + ".json"
STOCKS_KEY = OUT + "/stocks.json"
HISTORY_KEY = OUT + "/history.json"
SAID_KEY = OUT + "/_said.json"          # what each ticker file said last, so the same words are not written twice
ASSETS_KEY = OUT + "/assets.json"
ETFS_KEY = OUT + "/etfs.json"
SIGNAL_TYPE_ASSET = "smart_money_asset"
HISTORY_MARKETS = ("gold", "silver", "copper", "crude", "natgas", "bitcoin", "ether", "sp500", "nasdaq", "ust_10y", "ust_30y", "hy_credit", "dollar")
THREADS = 32
MIN_STOCKS = 1500                  # fewer scored stocks than this is a broken read, not a market
BOARD_ROWS = 60
BOARD_MCAP = 1e9                   # the main boards: companies worth at least $1B
SIGNAL_TYPE = "smart_money_footprint"
SIGNAL_MAX = 15                    # the most footprints logged a day on each side
SIGNAL_SCORE = 40.0
SIGNAL_LEGS = 4
HISTORY_KEEP = 400
CFG = Config(retries={"max_attempts": 4, "mode": "standard"}, connect_timeout=5, read_timeout=30, max_pool_connections=THREADS * 2)

# key, what it is, the engine that writes it, the oldest it may be (days) before its leg is left out
SOURCES = {
    "tape": ("data/campaign-scan/tape.json", "Tape accumulation read of every scanned stock", "justhodl-campaign-scan", 4),
    "campaign": ("data/campaign-scan.json", "The chart's ACCUM, BOTTOM, CLIMAX and DIST marks", "justhodl-campaign-scan", 4),
    "inst13f": ("data/institutions/stocks.json", "Every 13F filer, quarter on quarter", "justhodl-institutions", 45),
    "inst13f_doc": ("data/institutions.json", "13F totals and sectors", "justhodl-institutions", 45),
    "funds": ("data/fund-owners/stocks.json", "Every N-PORT fund's holdings, report on report", "justhodl-fund-owners", 45),
    "funds_doc": ("data/fund-owners.json", "N-PORT totals", "justhodl-fund-owners", 45),
    "etf": ("data/etf-universe/stocks.json", "ETF creations and redemptions looked through to the stock", "justhodl-etf-universe", 4),
    "etf_doc": ("data/etf-universe.json", "ETF flow totals", "justhodl-etf-universe", 4),
    "own": ("data/ownership-feed/stocks.json", "Form 4 insiders and 13D/13G holders, 45 days", "justhodl-ownership-feed", 4),
    "own_doc": ("data/ownership-feed.json", "Insider and stake totals", "justhodl-ownership-feed", 4),
    "dp": ("data/dark-pool-weekly/stocks.json", "FINRA dark-pool and off-exchange weeks", "justhodl-dark-pool-weekly", 14),
    "dp_doc": ("data/dark-pool-weekly.json", "Dark-pool market totals", "justhodl-dark-pool-weekly", 14),
    "flows": ("data/share-flows-desk/table.json", "Share count, buybacks and dilution from 10-K / 10-Q", "justhodl-share-flows-desk", 10),
    "cot": ("data/cot-desk.json", "CFTC positioning of asset managers and hedge funds", "justhodl-cot-extremes-scanner", 14),
    "ftd": ("data/fails-to-deliver.json", "SEC fails to deliver", "justhodl-fails-to-deliver", 40),
    "congress": ("data/congress-direct.json", "Senate trades (official eFD)", "justhodl-congress-direct", 7),
    "etf_funds": ("data/etf-universe/funds.json", "Every US ETF: assets, daily creations and redemptions, class and focus", "justhodl-etf-universe", 4),
    "cx": ("data/crypto-exchange-flows.json", "Bitcoin and ether moved onto and off exchanges (Coin Metrics)", "justhodl-crypto-exchange-flows", 4),
    "ccot": ("data/crypto-cot.json", "CME bitcoin and ether futures: asset managers and hedge funds", "justhodl-crypto-cot", 14),
    "cbasis": ("data/crypto-basis.json", "Bitcoin and ether futures basis and funding (Deribit)", "justhodl-crypto-basis", 4),
    "copts": ("data/crypto-options.json", "Bitcoin and ether options positioning (Deribit)", "justhodl-crypto-options", 4),
    "stable": ("data/stablecoin-flow.json", "Stablecoins issued and redeemed", "stablecoin-flow", 4),
    "lev": ("data/leverage-monitor.json", "Margin debt (FINRA), leverage conditions (Chicago Fed) and the leverage cycle", "justhodl-margin-lending", 40),
    "funding": ("data/crypto-funding.json", "Crypto perpetual funding (Hyperliquid), shown only with its age", "justhodl-hyperliquid-perps", 7),
}
COT_MARKETS = ("ES", "NQ", "RTY", "YM")
COT_GROUPS = (("am", "Asset managers"), ("lf", "Hedge funds"), ("dl", "Dealers"))
FACTOR_FIELDS = ["mcap", "dollar_vol_20d", "short_interest", "prev_short_interest", "si_settlement_date", "short_pct_float", "days_to_cover",
                 "si_shares", "si_prev_shares", "si_settle_ymd", "finra_days_to_cover"]
STOCK_COLS = ["t", "n", "sec", "ind", "mcap", "score", "verdict", "n_legs", "n_buy", "n_sell"] + ["s_" + k for k in B.LEGS] + \
             ["tape", "d21", "inst_net", "inst_h", "inst_dh", "fund_net", "ins_b", "ins_s", "ins_net", "stakes_new", "etf20", "si_chg", "sh_yoy",
              "marks", "dp_pct", "dp_chg", "ftd_usd", "fee", "spf", "dtc", "cong", "px", "prev_score"]

DEFINITIONS = {
    "score": "The footprint: 100 x the weighted mean of the legs a stock has, -100..+100. At least %d legs." % B.MIN_LEGS,
    "verdict": "STRONG BUYING at +40 and over, BUYING +15 to +40, MIXED between -15 and +15, SELLING -15 to -40, STRONG SELLING under -40.",
    "weights": "Leg weights: " + ", ".join("%s %d%%" % (B.LEG_LABELS[k], round(100 * w)) for k, w in B.WEIGHTS.items()) + ". A missing leg's weight is shared by the others.",
    "legs": "Each leg is -1..+1. Tape: the tape read / 100. 13F and funds: 60% net dollars bought as a share of the stake (full at 5%), 40% the change in holders (full at 8%). "
            "Insiders: (buyers - sellers / 4) / 2 over 45 days. 5% holders: (new + raised - cut + 2 x activist) / 2. Marks: ACCUM +0.8 above its bar, BOTTOM +0.5 held, "
            "DIST -0.8 below its bar, less when price has moved against the mark. ETF: 20-session creations / market value (full at 1%). Short: minus the change in shares "
            "short (full at 30%), damped under 2% of the float. Buyback: minus the year's change in the share count (full at 4%).",
    "shown_not_scored": "Dark-pool share of volume, fails to deliver, the borrow fee, days to cover and Congress trades are shown beside a stock and never scored: none of them says who bought or sold.",
    "etf_score": "Every ETF: " + ", ".join("%s %d%%" % (A.ETF_LABELS[k], round(100 * w)) for k, w in A.ETF_WEIGHTS.items()) + ". At least %d legs. Creations and redemptions: 60%% the last 20 sessions as a share of the fund (full at 5%%), 40%% the last 5 (full at 2%%)." % A.ETF_MIN_LEGS,
    "market_score": "Every asset market (gold, silver, oil, Treasuries, the dollar, bitcoin...): " + ", ".join("%s %d%%" % (A.MKT_LABELS[k], round(100 * w)) for k, w in A.MKT_WEIGHTS.items()) +
                    ". At least %d legs. Futures positioning: the change in managed money's net position (commodities), or asset managers' 60%% and hedge funds' 40%% (financial futures), as a share of open interest, 65%% over 4 weeks (full at 5%%) and 35%% over 13 (full at 10%%). ETF flows: its unleveraged ETFs' money in or out, 60%% over 20 sessions (full at 3%% of their assets), 40%% over 5 (full at 1%%). Exchange: coins onto exchanges over 30 days as a percentile (heavy inflow is selling)." % A.MKT_MIN_LEGS,
    "leveraged": "Leveraged and inverse ETFs are shown as leveraged bets, bull against bear, and kept out of every market's flows and tape.",
    "dates": "Each leg has its own clock: the tape and the ETF flows are daily, insiders and 13D/G are 45 days, 13F and N-PORT are the last reported quarter, short interest is twice a month.",
}
LIMITATIONS = [
    "13F and N-PORT positions are reported 45 to 60 days after the quarter they describe; the 13F leg is the most complete footprint and the oldest.",
    "Weights are set by judgement, not fitted. The strongest footprints are logged as graded signals so their record can show whether they work.",
    "Form 4 sales include planned and tax sales; they are weighed at a quarter of a purchase.",
    "No free source reports block trades with a side; the dark-pool weeks show where volume printed, not who bought.",
    "Futures positioning is the CFTC's Tuesday snapshot, published the Friday after.",
    "Crypto exchange flows read heavy inflow as selling; the engine that makes them found that, over its history, the read was inverted on forward prices. It carries one leg of bitcoin and ether only.",
    "An ETF's creations follow investors' orders through dealers, not only big money; they are the closest free daily record of who is putting money into an asset.",
]


def _s3():
    return boto3.client("s3", config=CFG)


def get_json(s3, key):
    body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    if body[:2] == b"\x1f\x8b":
        import gzip
        body = gzip.decompress(body)
    return json.loads(body)


def optional(s3, key):
    try:
        return get_json(s3, key), None
    except Exception as exc:  # noqa: BLE001
        code = getattr(exc, "response", {}).get("Error", {}).get("Code") if hasattr(exc, "response") else None
        return None, code or type(exc).__name__


def put_json(s3, key, doc, cache="max-age=300"):
    body = json.dumps(doc, separators=(",", ":"), default=str).encode()
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache)
    return len(body)


def stamp(doc):
    """When a source document was made: generated_at, else as_of."""
    for k in ("generated_at", "as_of"):
        v = (doc or {}).get(k)
        if isinstance(v, str) and len(v) >= 10:
            return v
    return None


def age_days(iso, now):
    try:
        t = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
    except ValueError:
        return None
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return round((now - t).total_seconds() / 86400.0, 2)


def read_sources(s3, now):
    """{name: doc or None} and the source list the feed shows: key, engine, made, age, used."""
    names = list(SOURCES)
    with ThreadPoolExecutor(max_workers=8) as pool:
        got = dict(zip(names, pool.map(lambda n: optional(s3, SOURCES[n][0]), names)))
    docs, shown = {}, []
    for n in names:
        key, what, engine, max_age = SOURCES[n]
        doc, err = got[n]
        made = stamp(doc) if doc else None
        age = age_days(made, now) if made else None
        used = doc is not None and age is not None and age <= max_age
        docs[n] = doc if used else None
        shown.append({"name": n, "key": key, "what": what, "engine": engine, "made": made, "age_days": age, "max_age_days": max_age, "used": used,
                      "why_not": None if used else (err or ("older than %d days" % max_age if age is not None else "no date"))})
    return docs, shown


def campaign_marks(doc):
    """{ticker: [{mark, status, date}]} from the campaign scan's three boards."""
    out = {}
    for b in ("accumulation", "bottom", "distribution"):
        for row in ((doc or {}).get("boards") or {}).get(b) or []:
            t = str(row.get("ticker") or "").upper()
            if t:
                out.setdefault(t, []).append({"mark": row.get("mark"), "status": row.get("status"), "date": row.get("date")})
    return out


def congress_trades(doc):
    out = {}
    for tx in (((doc or {}).get("senate") or {}).get("transactions") or []):
        t = str(tx.get("ticker") or "").upper()
        if t:
            out.setdefault(t, []).append({"who": tx.get("filer"), "date": tx.get("tx_date"), "type": tx.get("type"), "amount": tx.get("amount")})
    return out


def ftd_index(doc):
    out = {}
    for b in ("largest_usd", "largest_stocks_usd", "largest_funds_usd", "standing", "new", "threshold_like", "rising"):
        for row in ((doc or {}).get("boards") or {}).get(b) or []:
            if isinstance(row, dict) and row.get("s"):
                out.setdefault(str(row["s"]).upper(), row)
    return out


def factor_book():
    out = {}
    for row in bank_enrich.rows(fields=FACTOR_FIELDS) or []:
        t = str(row.get("symbol") or "").upper()
        if t:
            out[t] = row
    return out


def universe_of(book, tape):
    """Common stocks: the factor book's common, non-fund listings that the campaign scan read or that trade $250K a day."""
    out = {}
    for t, row in book.items():
        if not row.get("is_common") or row.get("is_etf") or row.get("is_fund") or row.get("is_otc"):
            continue
        dv = B.num(row.get("dollar_vol_20d")) or 0.0
        tr = tape.get(t)
        if (tr and tr.get("kind") == "stock") or dv >= 250000:
            out[t] = row
    return out


def build_rows(docs, book, borrow):
    tape = B.table(docs["tape"])
    inst, funds, etf, own, dp = (B.table(docs[k]) for k in ("inst13f", "funds", "etf", "own", "dp"))
    flows = B.table(docs["flows"], cols_key="cols")
    marks, cong, ftd = campaign_marks(docs["campaign"]), congress_trades(docs["congress"]), ftd_index(docs["ftd"])
    universe = universe_of(book, tape)
    rows = []
    for t, f in universe.items():
        si_now = B.num(f.get("si_shares")) if f.get("si_shares") is not None else B.num(f.get("short_interest"))
        si_before = B.num(f.get("si_prev_shares")) if f.get("si_shares") is not None else B.num(f.get("prev_short_interest"))
        ymd = B.num(f.get("si_settle_ymd"))
        si_date = ("%08d" % int(ymd)) if ymd else f.get("si_settlement_date")
        si_date = ("%s-%s-%s" % (si_date[:4], si_date[4:6], si_date[6:8])) if si_date and len(str(si_date)) == 8 and str(si_date).isdigit() else si_date
        x = {"tape": tape.get(t), "inst13f": inst.get(t), "funds": funds.get(t), "etf": etf.get(t), "own": own.get(t), "marks": marks.get(t),
             "flows": flows.get(t), "mcap": f.get("mcap"),
             "short": {"si": si_now, "si_prev": si_before, "spf": f.get("short_pct_float"), "date": si_date}}
        fp = B.footprint(x)
        if fp["score"] is None:
            continue
        i, fu, e, o, d, fl, tp = (x["inst13f"] or {}), (x["funds"] or {}), (x["etf"] or {}), (x["own"] or {}), (dp.get(t) or {}), (x["flows"] or {}), (x["tape"] or {})
        br = borrow_read.look(borrow, t) if borrow and borrow.get("ok") else None
        si, sip = si_now, si_before
        h, hb = B.num(i.get("h")), B.num(i.get("hb"))
        row = {"t": t, "n": f.get("name"), "sec": f.get("sector"), "ind": f.get("industry"), "mcap": f.get("mcap"), "score": fp["score"], "verdict": fp["verdict"],
               "n_legs": fp["n_legs"], "n_buy": len(fp["buying"]), "n_sell": len(fp["selling"]),
               "tape": tp.get("score"), "d21": tp.get("delta_21"), "inst_net": i.get("net"), "inst_h": h, "inst_dh": None if h is None or hb is None else h - hb,
               "fund_net": fu.get("net"), "ins_b": o.get("buyers"), "ins_s": o.get("sellers"), "ins_net": o.get("net"), "stakes_new": o.get("new_stakes"),
               "etf20": e.get("lt20"), "si_chg": None if not si or not sip else round(100 * (si / sip - 1), 1), "sh_yoy": fl.get("sh_yoy_pct"),
               "marks": ",".join("%s:%s" % (m.get("mark"), m.get("status")) for m in (x["marks"] or [])) or None,
               "dp_pct": d.get("ats_pct"), "dp_chg": d.get("ats_pct_chg"), "ftd_usd": (ftd.get(t) or {}).get("usd"), "fee": (br or {}).get("fee"),
               "spf": f.get("short_pct_float"), "dtc": f.get("finra_days_to_cover") if f.get("finra_days_to_cover") is not None else f.get("days_to_cover"), "cong": len(cong.get(t) or []) or None, "px": tp.get("px")}
        for k in B.LEGS:
            row["s_" + k] = (fp["legs"].get(k) or {}).get("s")
        detail = {"legs": {k: dict(v, label=B.LEG_LABELS[k], weight=B.WEIGHTS[k]) for k, v in fp["legs"].items()}, "buying": fp["buying"], "selling": fp["selling"],
                  "congress": cong.get(t) or [], "ftd": ftd.get(t), "borrow": br, "dark_pool": {k: d.get(k) for k in ("wk", "ats_pct", "ats_pct_4w", "ats_pct_chg", "off_pct", "ats", "ats_chg")} if d else None,
                  "short": {"shares": si, "before": sip, "settlement": si_date, "pct_float": f.get("short_pct_float"), "days_to_cover": f.get("finra_days_to_cover") if f.get("finra_days_to_cover") is not None else f.get("days_to_cover")},
                  "tape_detail": {k: tp.get(k) for k in ("score", "grade", "label", "cmf21", "cmf63", "ud50", "obv63", "acc_days", "dist_days", "delta_21", "date")} if tp else None}
        rows.append((row, detail))
    return rows


def board(rows, key, n=BOARD_ROWS, reverse=True, keep=None):
    pick = [r for r in rows if r.get(key) is not None and (keep is None or keep(r))]
    pick.sort(key=lambda r: (-(r[key]) if reverse else r[key], -(r.get("mcap") or 0)))
    return [{k: r.get(k) for k in ("t", "n", "sec", "mcap", "score", "verdict", "n_legs", "n_buy", "n_sell", "tape", "d21", "inst_net", "ins_b", "ins_s", "marks", "prev_score")} for r in pick[:n]]


def sector_view(rows):
    out = {}
    for r in rows:
        if not r.get("sec") or (r.get("mcap") or 0) < BOARD_MCAP:
            continue
        g = out.setdefault(r["sec"], {"sector": r["sec"], "n": 0, "buying": 0, "selling": 0, "score_sum": 0.0, "w_sum": 0.0, "ws": 0.0})
        g["n"] += 1
        g["buying"] += r["score"] >= 15
        g["selling"] += r["score"] <= -15
        g["score_sum"] += r["score"]
        w = (r.get("mcap") or 0) ** 0.5
        g["ws"] += w * r["score"]
        g["w_sum"] += w
    res = []
    for g in out.values():
        res.append({"sector": g["sector"], "n": g["n"], "buying": g["buying"], "selling": g["selling"], "mean": round(g["score_sum"] / g["n"], 1),
                    "weighted": round(g["ws"] / g["w_sum"], 1) if g["w_sum"] else None})
    return sorted(res, key=lambda g: -(g["weighted"] or 0))


def cot_panel(doc):
    out = []
    for m in (doc or {}).get("markets") or []:
        if m.get("t") in COT_MARKETS:
            g = m.get("g") or {}
            row = {"t": m.get("t"), "name": m.get("name"), "date": m.get("date")}
            for key, label in COT_GROUPS:
                x = g.get(key)
                if x:
                    row[key] = {"label": label, "net": x.get("net"), "d1": x.get("d1"), "d4": x.get("d4"), "pct": x.get("pct"), "p": x.get("p"), "usd": x.get("usd")}
            out.append(row)
    out.sort(key=lambda r: COT_MARKETS.index(r["t"]))
    return out


def market_panel(docs, rows):
    inst, funds, etf, own, dp, camp, ftd = (docs.get(k) or {} for k in ("inst13f_doc", "funds_doc", "etf_doc", "own_doc", "dp_doc", "campaign", "ftd"))
    big = [r for r in rows if (r.get("mcap") or 0) >= BOARD_MCAP]
    it, ft, et, oc = inst.get("totals") or {}, funds.get("totals") or {}, etf.get("totals") or {}, own.get("counts") or {}
    dtot = dp.get("totals") or []
    dcols = dp.get("totals_columns") or []
    dp_last = dict(zip(dcols, dtot[-1])) if dtot and dcols and len(dtot[-1]) == len(dcols) else None
    ib, isl = B.num(oc.get("insider_buys")), B.num(oc.get("insider_sells"))
    sectors = inst.get("sectors")
    if isinstance(sectors, dict):
        sectors = list(sectors.values())
    return {
        "footprints": {"stocks": len(rows), "over_1b": len(big),
                       "by_verdict": {v: sum(1 for r in big if r["verdict"] == v) for v in ("STRONG BUYING", "BUYING", "MIXED", "SELLING", "STRONG SELLING")},
                       "buying_share_pct": round(100.0 * sum(1 for r in big if r["score"] >= 15) / len(big), 1) if big else None,
                       "selling_share_pct": round(100.0 * sum(1 for r in big if r["score"] <= -15) / len(big), 1) if big else None,
                       "mean_score": round(sum(r["score"] for r in big) / len(big), 1) if big else None},
        "tape": camp.get("tape"),
        "campaign": {"as_of": camp.get("as_of"), "counts": camp.get("counts")},
        "institutions_13f": {"period": inst.get("period"), "prior": inst.get("prior"), "managers": it.get("managers"), "bought_usd": it.get("bought_usd"),
                             "sold_usd": it.get("sold_usd"), "net_usd": it.get("net_usd"), "value_usd": it.get("value_usd"),
                             "sectors": [{"name": s.get("name"), "net": s.get("net"), "buy": s.get("buy"), "sell": s.get("sell")} for s in (sectors or []) if isinstance(s, dict)][:20]},
        "funds_nport": {"period": funds.get("period"), "funds": ft.get("funds"), "flow": ft.get("flow"), "bought": ft.get("bought"), "sold": ft.get("sold"),
                        "net": (B.num(ft.get("bought")) or 0) - (B.num(ft.get("sold")) or 0) if ft else None},
        "etf_flows": {"as_of": etf.get("as_of"), "w1": et.get("w1"), "w5": et.get("w5"), "w20": et.get("w20"), "in5": et.get("in5"), "out5": et.get("out5"), "aum": et.get("aum")},
        "insiders": {"as_of": (own.get("as_of") or {}).get("insiders"), "window_days": (own.get("window") or {}).get("days"), "buys": ib, "sells": isl,
                     "bought": oc.get("insider_bought"), "sold": oc.get("insider_sold"), "buy_share_pct": round(100.0 * ib / (ib + isl), 1) if ib is not None and isl and ib + isl else None,
                     "stake_filings": oc.get("stake_filings"), "stakes_by_what": oc.get("by_what")},
        "dark_pool": dict(dp_last, as_of=dp.get("as_of")) if dp_last else None,
        "fails_to_deliver": {k: (ftd.get("headline") or {}).get(k) for k in ("usd", "usd_change_pct", "usd_vs_avg_20_pct", "securities")} if ftd else None,
        "cot": cot_panel(docs.get("cot")),
    }


def history_row(as_of, panel, assets=None):
    fp, tape, ins, etf, dp = panel["footprints"], panel.get("tape") or {}, panel["insiders"], panel["etf_flows"], panel.get("dark_pool") or {}
    extra = {}
    if assets:
        ms = {m["id"]: m.get("score") for m in assets.get("markets") or []}
        extra = {"m_" + k: ms.get(k) for k in HISTORY_MARKETS}
        extra["etf_buy_pct"] = (assets.get("etf_summary") or {}).get("buying_share_pct")
        extra["etf_sell_pct"] = (assets.get("etf_summary") or {}).get("selling_share_pct")
    return dict(extra, **{"date": as_of, "buying_pct": fp["buying_share_pct"], "selling_pct": fp["selling_share_pct"], "mean": fp["mean_score"],
            "tape_acc_pct": tape.get("accumulation_share_pct"), "tape_dist_pct": tape.get("distribution_share_pct"),
            "insider_buy_pct": ins.get("buy_share_pct"), "etf_w5": etf.get("w5"), "dark_pct": dp.get("ats_pct_of_volume")})


def pick_signals(rows, as_of):
    ok = [r for r in rows if (r.get("mcap") or 0) >= BOARD_MCAP and r["n_legs"] >= SIGNAL_LEGS and r.get("px") and r.get("tape") is not None]
    up = sorted((r for r in ok if r["score"] >= SIGNAL_SCORE and r["n_sell"] == 0), key=lambda r: -r["score"])[:SIGNAL_MAX]
    down = sorted((r for r in ok if r["score"] <= -SIGNAL_SCORE and r["n_buy"] == 0), key=lambda r: r["score"])[:SIGNAL_MAX]
    return [("UP", r) for r in up] + [("DOWN", r) for r in down]


def log_signals(picks, as_of, table=None):
    table = table or boto3.resource("dynamodb", region_name="us-east-1").Table("justhodl-signals")
    n = 0
    for direction, r in picks:
        if log_signal(table, SIGNAL_TYPE, r["t"], direction, [5, 21, 63], float(r["px"]), confidence=0.55,
                      rationale="Smart money footprint %+.0f (%s) from %d footprints, %d buying, %d selling; bank close %s" % (r["score"], r["verdict"], r["n_legs"], r["n_buy"], r["n_sell"], as_of),
                      benchmark="SPY", signal_value=str(r["score"]),
                      metadata={"engine": ENGINE, "score": r["score"], "legs": r["n_legs"], "as_of": as_of}):
            n += 1
    return n


def log_asset_signals(picks, as_of, table=None):
    table = table or boto3.resource("dynamodb", region_name="us-east-1").Table("justhodl-signals")
    n = 0
    for direction, m, t, px in picks:
        if log_signal(table, SIGNAL_TYPE_ASSET, t, direction, [5, 21, 63], float(px), confidence=0.55,
                      rationale="%s smart money footprint %+.0f (%s) from %d footprints (%s buying, %s selling), logged on %s; close %s" % (
                          m["name"], m["score"], m["verdict"], m["n_legs"], ", ".join(m["buying"]) or "none", ", ".join(m["selling"]) or "none", t, as_of),
                      benchmark="SPY", signal_value=str(m["score"]),
                      metadata={"engine": ENGINE, "market": m["id"], "score": m["score"], "legs": m["n_legs"], "as_of": as_of}):
            n += 1
    return n


def build(s3, now, log=print):
    started = time.time()
    docs, sources = read_sources(s3, now)
    if not docs["tape"]:
        raise RuntimeError("the campaign scan's tape table is not readable or is stale: the footprints are not published; the previous ones stand")
    book = factor_book()
    if not book:
        raise RuntimeError("the factor book is not readable: the universe cannot be drawn")
    borrow = borrow_read.load(s3)
    rows_detail = build_rows(docs, book, borrow)
    if len(rows_detail) < MIN_STOCKS:
        raise RuntimeError("only %d stocks have a footprint: the previous publication stands" % len(rows_detail))
    rows = [r for r, _ in rows_detail]
    prev, _ = optional(s3, STOCKS_KEY)
    prev_scores = {k: v.get("score") for k, v in B.table(prev).items()} if prev else {}
    for r in rows:
        r["prev_score"] = prev_scores.get(r["t"])
    as_of = (docs["tape"] or {}).get("as_of")
    big = lambda r: (r.get("mcap") or 0) >= BOARD_MCAP  # noqa: E731
    panel = market_panel(docs, rows)
    boards = {
        "buying": board(rows, "score", keep=lambda r: big(r) and r["n_legs"] >= 4 and r["score"] >= 15),
        "selling": board(rows, "score", reverse=False, keep=lambda r: big(r) and r["n_legs"] >= 4 and r["score"] <= -15),
        "confluence_buying": board(rows, "n_buy", keep=lambda r: big(r) and r["n_sell"] == 0 and r["n_buy"] >= 3),
        "confluence_selling": board(rows, "n_sell", keep=lambda r: big(r) and r["n_buy"] == 0 and r["n_sell"] >= 3),
        "turned_buying": board(rows, "score", keep=lambda r: big(r) and r["score"] >= 15 and r.get("prev_score") is not None and r["prev_score"] < 15),
        "turned_selling": board(rows, "score", reverse=False, keep=lambda r: big(r) and r["score"] <= -15 and r.get("prev_score") is not None and r["prev_score"] > -15),
        "small_buying": board(rows, "score", keep=lambda r: not big(r) and r["n_legs"] >= 4 and r["score"] >= 15),
        "insider_buying": board(rows, "ins_b", keep=lambda r: (r.get("ins_b") or 0) >= 2),
        "tape_accumulation": board(rows, "tape", keep=big),
        "tape_distribution": board(rows, "tape", reverse=False, keep=big),
    }
    doc = {"engine": ENGINE, "version": VERSION, "contract": CONTRACT, "generated_at": now.isoformat(timespec="seconds"), "as_of": as_of,
           "weights": B.WEIGHTS, "leg_labels": B.LEG_LABELS, "definitions": DEFINITIONS, "limitations": LIMITATIONS, "sources": sources,
           "market": panel, "sectors": sector_view(rows), "boards": boards,
           "files": {"stocks": STOCKS_KEY, "stock": OUT + "/t/<TICKER>.json", "history": HISTORY_KEY}}
    stocks = dict(B.columnar(sorted(rows, key=lambda r: -(r.get("mcap") or 0)), STOCK_COLS), engine=ENGINE, generated_at=doc["generated_at"], as_of=as_of)
    assets, etf_table, etf_detail = A.build_assets({"tape": docs["tape"], "inst13f": docs["inst13f"], "nport": docs["funds"], "etf_funds": docs["etf_funds"],
                                                     "cot": docs["cot"], "cx": docs["cx"], "ccot": docs["ccot"], "cbasis": docs["cbasis"], "copts": docs["copts"],
                                                     "stable": docs["stable"], "lev": docs["lev"],
                                                     "funding": {"generated_at": next((x["made"] for x in sources if x["name"] == "funding"), None)}}, book, now)
    stock_set = {r["t"] for r in rows}
    etf_detail = [(r, d) for r, d in etf_detail if r["t"] not in stock_set]
    assets.update(engine=ENGINE, version=VERSION, contract=CONTRACT, generated_at=doc["generated_at"], as_of=as_of, files={"etfs": ETFS_KEY, "etf": OUT + "/t/<TICKER>.json"})
    etf_table.update(engine=ENGINE, generated_at=doc["generated_at"], as_of=as_of)
    doc["assets"] = {"classes": assets["classes"], "etf_summary": assets["etf_summary"], "leverage_cycle": assets["leverage"]["cycle"],
                     "markets": [{k: m.get(k) for k in ("id", "name", "cls", "score", "verdict", "n_legs", "buying", "selling")} for m in assets["markets"]]}
    doc["files"].update(assets=ASSETS_KEY, etfs=ETFS_KEY)
    doc["run_seconds"] = round(time.time() - started, 1)
    log("footprints %s: %d stocks, %d ETFs, %d asset markets scored, %.1fs" % (as_of, len(rows), len(etf_detail), sum(1 for m in assets["markets"] if m["score"] is not None), doc["run_seconds"]))
    return doc, stocks, rows_detail + etf_detail, {"assets": assets, "etfs": etf_table, "asset_picks": A.pick_asset_signals(assets["markets"], B.table(docs["tape"]))}


def publish(s3, doc, stocks, rows_detail, now, extra=None):
    n = put_json(s3, OUT_KEY, doc)
    put_json(s3, STOCKS_KEY, stocks)
    if extra:
        put_json(s3, ASSETS_KEY, extra["assets"])
        put_json(s3, ETFS_KEY, extra["etfs"])

    before = (optional(s3, SAID_KEY)[0] or {}).get("files") or {}
    said = {}

    def one(item):
        r, d = item
        body = dict(d, t=r["t"], n=r["n"], sec=r.get("sec"), ind=r.get("ind"), mcap=r.get("mcap") or r.get("aum"), score=r["score"], verdict=r["verdict"],
                                                      prev_score=r.get("prev_score"), as_of=doc["as_of"], generated_at=doc["generated_at"], engine=ENGINE)
        mark = hashlib.sha1(json.dumps({k: v for k, v in body.items() if k != "generated_at"}, sort_keys=True, default=str).encode()).hexdigest()[:14]
        if before.get(r["t"]) != mark:
            put_json(s3, "%s/t/%s.json" % (OUT, r["t"]), body, cache="max-age=600")
        said[r["t"]] = mark
        return before.get(r["t"]) != mark
    with ThreadPoolExecutor(max_workers=THREADS) as pool:
        written = sum(pool.map(one, rows_detail))
    if written:
        put_json(s3, SAID_KEY, {"engine": ENGINE, "as_of": doc["as_of"], "files": said})
    hist, _ = optional(s3, HISTORY_KEY)
    hrows = [h for h in ((hist or {}).get("rows") or []) if h.get("date") != doc["as_of"]]
    hrows.append(history_row(doc["as_of"], doc["market"], doc.get("assets")))
    hrows = sorted(hrows, key=lambda h: h["date"] or "")[-HISTORY_KEEP:]
    put_json(s3, HISTORY_KEY, {"engine": ENGINE, "generated_at": doc["generated_at"], "rows": hrows})
    return n, written


def lambda_handler(event, context):
    chain_guard.begin(event, context)   # trigger cap: a root run (the schedule) or whatever chain started it
    now = datetime.now(timezone.utc)
    event = event if isinstance(event, dict) else {}
    s3 = _s3()
    doc, stocks, rows_detail, extra = build(s3, now)
    doc["trigger"] = {"kind": event.get("trigger") or "scheduled"}
    stock_rows = [r for r, d in rows_detail if d.get("kind") != "etf"]
    picks = pick_signals(stock_rows, doc["as_of"])
    asset_picks = extra["asset_picks"]
    if event.get("dry_run"):
        return {"statusCode": 200, "dry_run": True, "as_of": doc["as_of"], "stocks": len(stock_rows), "etf_files": len(rows_detail) - len(stock_rows), "market": doc["market"]["footprints"],
                "sources": [(s["name"], s["used"], s["age_days"], s["why_not"]) for s in doc["sources"]], "signals_would_log": len(picks),
                "top_buying": [(b["t"], b["score"], b["n_legs"]) for b in doc["boards"]["buying"][:10]],
                "top_selling": [(b["t"], b["score"], b["n_legs"]) for b in doc["boards"]["selling"][:10]], "run_seconds": doc["run_seconds"],
                "etfs": doc["assets"]["etf_summary"], "classes": doc["assets"]["classes"], "asset_signals_would_log": [(d, m["id"], t) for d, m, t, _ in asset_picks],
                "markets": [(m["id"], m["score"], m["n_legs"], sorted(m["legs"]), m["etfs_n"], (m.get("cot") or {}).get("t")) for m in extra["assets"]["markets"]],
                "leverage": {k: extra["assets"]["leverage"].get(k) for k in ("cycle", "margin_debt", "treasury_shorts_usd", "stale")}}
    tape_age = next((s["age_days"] for s in doc["sources"] if s["name"] == "tape"), None)
    fresh = tape_age is not None and tape_age <= 1.5 and not event.get("no_signals")
    logged = log_signals(picks, doc["as_of"]) if fresh else 0
    logged_assets = log_asset_signals(asset_picks, doc["as_of"]) if fresh else 0
    doc["signals"] = {"type": SIGNAL_TYPE, "logged": logged, "picked": len(picks), "windows": [5, 21, 63],
                      "rule": "Companies worth $1B or more with at least %d footprints, scoring +-%d or beyond with no footprint against, the %d strongest each side a day, at the bank close." % (SIGNAL_LEGS, SIGNAL_SCORE, SIGNAL_MAX),
                      "assets": {"type": SIGNAL_TYPE_ASSET, "logged": logged_assets, "picked": len(asset_picks),
                                 "rule": "Asset markets with at least 3 footprints scoring +-40 or beyond with none against, logged on their largest unleveraged ETF."}}
    n, written = publish(s3, doc, stocks, rows_detail, now, extra)
    print("smart-money-footprints %s: %d stocks, %d buying / %d selling over $1B, %d signals, %d bytes, %d stock files" % (
        doc["as_of"], len(stock_rows), len(doc["boards"]["buying"]), len(doc["boards"]["selling"]), logged, n, written))
    return {"statusCode": 200, "key": OUT_KEY, "as_of": doc["as_of"], "stocks": len(stock_rows), "etfs": len(rows_detail) - len(stock_rows), "signals": logged, "asset_signals": logged_assets, "bytes": n, "stock_files": written}
