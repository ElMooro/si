"""
justhodl-cot-tracker v3 - Commitment of Traders (COT) futures positioning

v3 (2026-11-28): reads the warehouse's CFTC bank (data/warm/cftc/history/, the legacy futures-only report) instead of
a vendor's copy of it. The vendor's rows were the CFTC's own, figure for figure (61 of 61 contracts, ops 7024), and
arrived through one more party; the bank is checked against the CFTC's own row count every day. The universe - the
61 symbols, names and sectors the page lists - is frozen in cot_universe.py. The document is the same one, field
for field. No vendor key is read any more.

v2 (2026-05-11) had moved from the vendor's per-symbol endpoint, which returned stale 2024-02 data, to its date-range
query, with a 6-month window for the z-score history.
"""
import json
import time
from datetime import datetime, timezone, timedelta
from statistics import mean, stdev
from collections import defaultdict

import boto3
from cftc_bank_read import Bank, BankUnavailable
from cot_universe import UNIVERSE

S3_BUCKET = "justhodl-dashboard-live"
S3_KEY = "screener/cot-latest.json"
LOOKBACK_DAYS = 1100          # three years of weekly reports for z_score_3y
SHORT_DAYS = 200             # z_score, the extremes and n_weeks keep to the last half year
MIN_WEEKS, MIN_WEEKS_3Y = 13, 100
EXTREME_Z_THRESHOLD = 1.5

s3 = boto3.client("s3", region_name="us-east-1")


def whole(value):
    """A CFTC count as a whole number; a blank is nothing, as it was in the vendor's copy."""
    try:
        return int(float(str(value).replace(",", "")))
    except (TypeError, ValueError):
        return None


def bank_reports(from_date, bank=None):
    """The window's weekly reports for the universe, in the shape the vendor's rows had. Raises BankUnavailable."""
    bank = bank or Bank(s3, S3_BUCKET)
    by_code = {code: (symbol, sector, name) for symbol, code, sector, name in UNIVERSE}
    rows = bank.recent("legacy", list(by_code), since=from_date)
    out = []
    for code, (symbol, sector, name) in by_code.items():
        for row in rows.get(code, []):
            out.append({"symbol": symbol, "name": name, "sector": sector, "date": row.get("report_date_as_yyyy_mm_dd", "")[:10],
                        "marketAndExchangeNames": row.get("market_and_exchange_names"),
                        "openInterestAll": whole(row.get("open_interest_all")),
                        "noncommPositionsLongAll": whole(row.get("noncomm_positions_long_all")),
                        "noncommPositionsShortAll": whole(row.get("noncomm_positions_short_all")),
                        "commPositionsLongAll": whole(row.get("comm_positions_long_all")),
                        "commPositionsShortAll": whole(row.get("comm_positions_short_all"))})
    return out


def zscore(value, nets, least):
    """The value's distance from the mean of these weeks in standard deviations; None with too few weeks."""
    if len(nets) < least:
        return None
    sd = stdev(nets)
    return round((value - mean(nets)) / sd, 2) if sd > 0 else None


def process_contract(symbol, name, sector, records):
    if not records:
        return None
    records.sort(key=lambda r: r.get("date", ""), reverse=True)
    latest = records[0]

    oi = latest.get("openInterestAll") or 0
    nc_long = latest.get("noncommPositionsLongAll") or 0
    nc_short = latest.get("noncommPositionsShortAll") or 0
    c_long = latest.get("commPositionsLongAll") or 0
    c_short = latest.get("commPositionsShortAll") or 0

    if oi <= 0:
        return None

    nc_net = nc_long - nc_short
    nc_long_pct = round(nc_long / oi * 100, 2)
    nc_short_pct = round(nc_short / oi * 100, 2)
    nc_net_pct_oi = round(nc_net / oi * 100, 2)
    c_net = c_long - c_short

    history = []
    for rec in records:
        try:
            r_oi = rec.get("openInterestAll") or 0
            r_nl = rec.get("noncommPositionsLongAll") or 0
            r_ns = rec.get("noncommPositionsShortAll") or 0
            if r_oi > 0:
                net_pct = round((r_nl - r_ns) / r_oi * 100, 2)
                history.append({
                    "date": rec.get("date", "")[:10],
                    "net_pct_oi": net_pct,
                    "long_pct": round(r_nl / r_oi * 100, 2),
                    "short_pct": round(r_ns / r_oi * 100, 2),
                })
        except Exception:
            continue

    z_score = None
    extreme = None
    full = history
    try:
        floor = (datetime.strptime(history[0]["date"], "%Y-%m-%d") - timedelta(days=SHORT_DAYS)).strftime("%Y-%m-%d")
    except (ValueError, IndexError):
        floor = ""
    history = [h for h in full if h["date"] >= floor]
    z_score_3y = zscore(nc_net_pct_oi, [h["net_pct_oi"] for h in full[:156]], MIN_WEEKS_3Y)
    if len(history) >= MIN_WEEKS:
        nets = [h["net_pct_oi"] for h in history]
        m = mean(nets)
        try:
            sd = stdev(nets) if len(nets) > 1 else 0
        except Exception:
            sd = 0
        if sd > 0:
            z = round((nc_net_pct_oi - m) / sd, 2)
            z_score = z
            if z >= EXTREME_Z_THRESHOLD:
                extreme = "long"
            elif z <= -EXTREME_Z_THRESHOLD:
                extreme = "short"

    return {
        "symbol": symbol,
        "name": name,
        "sector": sector,
        "exchange": latest.get("marketAndExchangeNames"),
        "latest_date": latest.get("date", "")[:10],
        "open_interest_all": oi,
        "noncomm_long": nc_long,
        "noncomm_short": nc_short,
        "noncomm_net": nc_net,
        "noncomm_long_pct": nc_long_pct,
        "noncomm_short_pct": nc_short_pct,
        # Page expects these alias keys:
        "current_long_pct": nc_long_pct,
        "current_short_pct": nc_short_pct,
        "net_position_pct": nc_net_pct_oi,
        "net_pct_oi": nc_net_pct_oi,
        "comm_long": c_long,
        "comm_short": c_short,
        "comm_net": c_net,
        "z_score": z_score,
        "z_score_3y": z_score_3y,
        "n_weeks": len(history),
        "n_weeks_3y": len(full[:156]),
        "extreme_signal": extreme,
        "history": history[:26],
        "history_30d": history[:5],
        "date": latest.get("date", "")[:10],
    }


def build_summary(contracts):
    valid = [c for c in contracts if c and c.get("z_score") is not None]
    extreme_long = sorted(
        [c for c in valid if c["z_score"] >= EXTREME_Z_THRESHOLD],
        key=lambda c: -c["z_score"])
    extreme_short = sorted(
        [c for c in valid if c["z_score"] <= -EXTREME_Z_THRESHOLD],
        key=lambda c: c["z_score"])
    by_sector = defaultdict(list)
    for c in contracts:
        if c:
            by_sector[c.get("sector", "OTHER")].append(c["symbol"])
    return {
        "n_contracts": len([c for c in contracts if c]),
        "n_with_z_score": len(valid),
        "extreme_long_count": len(extreme_long),
        "extreme_short_count": len(extreme_short),
        "extreme_long_top": [
            {"symbol": c["symbol"], "name": c["name"], "sector": c["sector"],
              "z": c["z_score"], "net_pct": c["net_pct_oi"]}
            for c in extreme_long[:10]],
        "extreme_short_top": [
            {"symbol": c["symbol"], "name": c["name"], "sector": c["sector"],
              "z": c["z_score"], "net_pct": c["net_pct_oi"]}
            for c in extreme_short[:10]],
        "by_sector": {sec: syms for sec, syms in by_sector.items()},
    }


def lambda_handler(event, context):
    started = time.time()
    today = datetime.now(timezone.utc).date()
    from_date = (today - timedelta(days=LOOKBACK_DAYS)).strftime("%Y-%m-%d")
    to_date = today.strftime("%Y-%m-%d")
    print(f"[cot] reading reports {from_date} -> {to_date} from the warehouse's CFTC bank")
    try:
        reports = bank_reports(from_date)
    except BankUnavailable as e:
        print(f"[cot] bank unavailable: {e}")          # the last document stands
        return {"statusCode": 503, "body": json.dumps({"error": "bank_unavailable", "code": str(e)})}
    if not reports:
        return {"statusCode": 500, "body": json.dumps({"error": "no_reports"})}
    print(f"[cot] got {len(reports)} report records for {len(UNIVERSE)} symbols")

    by_symbol = defaultdict(list)
    for r in reports:
        sym = r.get("symbol")
        if sym:
            by_symbol[sym].append(r)

    contracts = []
    for sym, records in by_symbol.items():
        name = (records[0].get("name") if records else sym) or sym
        sector = (records[0].get("sector") if records else "OTHER") or "OTHER"
        c = process_contract(sym, name, sector, records)
        if c:
            contracts.append(c)
    contracts.sort(key=lambda c: -abs(c.get("z_score") or 0))

    summary = build_summary(contracts)
    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "elapsed_seconds": round(time.time() - started, 1),
        "date_window": {"from": from_date, "to": to_date},
        "latest_report_date": max((c.get("latest_date") or "" for c in contracts), default=""),
        "n_contracts": len(contracts),
        "summary": summary,
        "contracts": contracts,
        "source": "CFTC legacy futures-only report, read from the warehouse's CFTC bank (data/warm/cftc/history/)",
    }

    try:
        s3.put_object(Bucket=S3_BUCKET, Key=S3_KEY,
                       Body=json.dumps(payload, default=str),
                       ContentType="application/json",
                       CacheControl="public, max-age=3600")
        print(f"[s3] wrote {len(contracts)} contracts")
    except Exception as e:
        print(f"[s3] err: {e}")

    return {"statusCode": 200, "body": json.dumps({
        "n_contracts": len(contracts),
        "latest_report_date": payload["latest_report_date"],
        "extreme_long": summary["extreme_long_count"],
        "extreme_short": summary["extreme_short_count"],
        "elapsed_seconds": payload["elapsed_seconds"],
    })}
