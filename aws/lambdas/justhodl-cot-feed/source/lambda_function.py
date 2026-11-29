"""justhodl-cot-feed v2.0 — the newest CFTC row of every market the watchlists name, keyed exactly as TV keys
them: {code}_{F|FO}_{GROUP}{SIDE}. Writes data/cot-feed.json.

v2.0 (2026-11-28): reads the warehouse's CFTC bank (data/warm/cftc/history/) - the six reports, futures only (F) and
futures-and-options combined (FO) - instead of asking the CFTC's API once per market and data set (75 to 160 seconds
a run). The row a series is read from is the same row: the newest the report has ever carried for that market, even
one that stopped reporting years ago (the bank's index of markets says where it is). Nothing here reaches outside
the bucket; a bank that cannot be read leaves the last document standing."""
import json
import re
import time
from datetime import datetime, timezone

import boto3
from cftc_bank_read import Bank, BankUnavailable, DATASET_REPORT

MARKER = "cot-feed v2.0 bank"
S3 = boto3.client("s3")
BUCKET = "justhodl-dashboard-live"

DATASETS = {"F": ["gpe5-46if", "72hh-3qpy", "6dca-aqww"],
            "FO": ["yw9f-hn96", "kh3c-gbw2", "jun7-fc8e"]}
GROUP = {"DP": "dealer_positions", "AMP": "asset_mgr_positions",
         "LMP": "lev_money_positions", "ORP": "other_rept_positions",
         "NRP": "nonrept_positions", "TRP": "tot_rept_positions",
         "PMP": "prod_merc_positions", "SDP": "swap_positions",
         "MMP": "m_money_positions", "CP": "comm_positions",
         "NCP": "noncomm_positions",
         "TD": "traders_dealer", "TAM": "traders_asset_mgr",
         "TLM": "traders_lev_money", "TOR": "traders_other_rept",
         "TPM": "traders_prod_merc", "TSD": "traders_swap",
         "TMM": "traders_m_money", "TTR": "traders_tot_rept",
         "TCP": "traders_comm", "TNC": "traders_noncomm"}
SIDE = {"L": "long", "S": "short", "SPREAD": "spread"}


def newest_rows(bank, wanted):
    """{(data set, market code): the newest row} for every market the watchlists name, one read per report.

    A futures-only series looks in the three futures-only reports, a combined one in the three combined, in the
    order the feed always tried them; a market a report never carried simply has no row there."""
    rows = {}
    for kind, sets in DATASETS.items():
        codes = sorted({code for code, rep_t, _ in wanted.values() if rep_t == kind})
        if not codes:
            continue
        for ds in sets:
            found = bank.latest(DATASET_REPORT[ds], codes)
            for code in codes:
                rows[(ds, code)] = found.get(code)
    return rows


def col_value(row, base, side):
    if base.endswith("__OLD"):
        b3 = base[:-5]
        for cand in (f"{b3}_{side}_old_all", f"{b3}_{side}_old",
                     f"{b3}_old_{side}_all"):
            if cand in row:
                try:
                    return float(row[cand]), cand
                except Exception:
                    pass
        return None, None
    for cand in (f"{base}_{side}_all", f"{base}_{side}",
                 f"{base}_{side}_old_all", f"{base}_{side}_old",
                 f"{base}_{side}_all".replace("_tdr_", "_tdr_"),
                 base.replace("_positions", "__positions")
                 + f"_{side}_all",
                 f"{base}_{side}_all".replace("swap_", "swap__")):
        if cand in row:
            try:
                return float(row[cand]), cand
            except Exception:
                pass
    return None, None


def parse_field(field):
    if field.endswith("_OLD"):
        b2, s2 = parse_field(field[:-4])
        return (b2 + "__OLD", s2) if b2 else (None, None)
    if field == "OI":
        return ("open_interest", "all")
    m2 = re.match(r"CON_NET_LE_(4|8)_(L|S)$", field)
    if m2:
        side = "long" if m2.group(2) == "L" else "short"
        return ("conc_net_le_%s_tdr" % m2.group(1), side)
    if field == "TT":
        return ("traders_tot", "all")
    field = re.sub(r"_OLD$", "", field)
    m = re.match(r"([A-Z]+)_(L|S|SPREAD)$", field)
    if m and m.group(1) in GROUP:
        return (GROUP[m.group(1)], SIDE[m.group(2)])
    if field in GROUP:            # bare trader-count like TAM (rare)
        return (GROUP[field], "all")
    return (None, None)


def lambda_handler(event, context):
    t0 = time.time()
    wl = json.loads(S3.get_object(
        Bucket=BUCKET, Key="data/tv-watchlists.json")["Body"].read())
    wanted = {}
    for l in (wl.get("lists") or []):
        for sy in l.get("symbols") or []:
            sy = str(sy)
            if sy.split(":")[0] in ("COT", "COT3"):
                bare = sy.split(":", 1)[1]
                m = re.match(r"([0-9A-Z+]{4,7})_(FO|F)_(.+)$", bare)
                if m:
                    wanted[bare] = m.groups()
    try:
        bank = Bank(S3, BUCKET)
        rows = newest_rows(bank, wanted)
        newest = {DATASET_REPORT[ds]: bank.newest_report(DATASET_REPORT[ds]) for sets in DATASETS.values() for ds in sets}
    except BankUnavailable as e:
        print("[cot-feed] bank unavailable: %s - the last document stands" % e)
        return {"resolved": 0, "wanted": len(wanted), "error": "bank_unavailable", "code": str(e)}
    prices = {}
    misses = []
    for bare, (code, rep_t, field) in wanted.items():
        if time.time() - t0 > 240:
            break
        base, side = parse_field(field)
        if not base:
            misses.append([bare, "unmapped-field"])
            continue
        val = None
        for ds in DATASETS[rep_t]:
            row = rows.get((ds, code))
            if not row:
                continue
            val, col = col_value(row, base, side)
            if val is not None:
                prices[bare] = {
                    "value": val, "col": col, "ds": ds,
                    "asof": str(row.get(
                        "report_date_as_yyyy_mm_dd"))[:10]}
                break
        if val is None:
            misses.append([bare, "no-column-or-market"])
    doc = {"generated_at": datetime.now(timezone.utc).isoformat(),
           "marker": MARKER, "wanted": len(wanted),
           "resolved": len(prices), "misses": misses[:80],
           "prices": prices,
           "source": "warehouse CFTC bank (data/warm/cftc/history/)",
           "bank_newest_report": newest,
           "elapsed_s": round(time.time() - t0, 1)}
    S3.put_object(Bucket=BUCKET, Key="data/cot-feed.json",
                  Body=json.dumps(doc).encode(),
                  ContentType="application/json",
                  CacheControl="max-age=600")
    print("[cot-feed] resolved=%d/%d misses=%d %.0fs"
          % (len(prices), len(wanted), len(misses), doc["elapsed_s"]))
    return {"resolved": len(prices), "wanted": len(wanted)}
