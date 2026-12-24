"""justhodl-treasury-buyers - who is buying US Treasuries: the Federal Reserve each week, the buyers at auction, and the
overnight repo market that finances the holders.

Khalid, 2026-12-12: "check if there is anything you need to add to us treasury auctions and how much treasuries fed is
buying every week and overnight repo market"

Free official sources only:
  - Federal Reserve Bank of New York markets data: SOMA holdings by type every Wednesday (bills, notes and bonds, TIPS,
    floating rate notes, mortgage securities) and every Treasury purchase or sale operation with its accepted amount
    (the bank under data/warm/nyfed-markets/hist/ kept by justhodl-nyfed-markets-full, topped up with the latest
    operations asked directly);
  - Treasury auction results from FiscalData (the bank kept by justhodl-auction-desk): who took each auction (primary
    dealers, direct bidders, indirect bidders), plus the Fed's add-ons at auction (SOMA rolling maturing holdings
    into new issues);
  - Treasury's investor class allotments (investment funds, foreign buyers, pension funds, banks, dealers, the Fed,
    individuals) for every auction since October 2009, read from Treasury's two monthly workbooks;
  - DTCC's GCF Repo Index (the overnight general collateral rate and volume for Treasury and mortgage collateral),
    banked here day by day because DTCC's file covers only about a year, compared with the New York Fed's TGCR and
    SOFR.

The Fed's weekly change in Treasury holdings is split into what it bought in operations, what it added at auctions and
the rest (securities that matured and were not replaced, and TIPS inflation compensation), so "how much is the Fed
buying" is answered from its own numbers. Nothing is filled in; a source that does not answer is listed as missing.

Writes data/treasury-buyers.json and banks the GCF days at data/treasury-buyers/gcf-bank.json.
"""
from datetime import date, datetime, timedelta, timezone
import csv
import gzip
import io
import json
import os
import re
import time
import urllib.error
import urllib.request

ENGINE = "justhodl-treasury-buyers"
VERSION = "1.0.2"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/treasury-buyers.json"
GCF_BANK = "data/treasury-buyers/gcf-bank.json"
TSY_BANK = "data/warm/nyfed-markets/hist/tsy_ops.json.gz"
TGCR_BANK = "data/warm/nyfed-markets/hist/rates_tgcr.json.gz"
SOFR_BANK = "data/warm/nyfed-markets/hist/rates_sofr.json.gz"
AUCTION_BANK = "data/warm/treasury-auctions/history-full.json.gz"
IC_BANK = "data/treasury-buyers/investor-class-bank.json"
NYFED = "https://markets.newyorkfed.org/api"
GCF_CSV = "https://cms-prod.dtcc.com/data/gcfindex.csv"
IC_PAGE = "https://home.treasury.gov/data/investor-class-auction-allotments"
TD_AUCTIONS = "https://www.treasurydirect.gov/TA_WS/securities/auctioned"
FD_AUCTIONS = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
BROWSER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
HISTORY_FROM = "2008-01"
BN = 1e9


# ---------------------------------------------------------------- helpers
def num(v):
    if v is None:
        return None
    try:
        s = str(v).replace(",", "").strip()
        if s in ("", "NA", "null", "None", "."):
            return None
        return float(s)
    except (TypeError, ValueError):
        return None


def rnd(v, n=2):
    return None if v is None else round(v, n) + 0.0


def bn(v, n=2):
    return None if v is None else round(v / BN, n) + 0.0


def to_date(s):
    try:
        return date.fromisoformat(str(s)[:10])
    except (TypeError, ValueError):
        return None


def week_end(d):
    """The Wednesday that closes the week (Thursday through Wednesday), the day SOMA holdings are measured."""
    return d + timedelta(days=(2 - d.weekday()) % 7)


def http(url, timeout=60, tries=3, ua=None):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": ua or UA, "Accept": "*/*"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
            return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code in (400, 401, 403, 404):
                break
        except Exception as e:  # noqa: BLE001 - reported, never raised
            last = type(e).__name__
        time.sleep(2 * (i + 1))
    raise RuntimeError(last or "no answer")


def read_bank(s3, key, log=print):
    try:
        body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
    except Exception as e:  # noqa: BLE001
        log("[bank] %s unreadable: %s" % (key, type(e).__name__))
        return None


def find_list(obj, want):
    """The first list of dicts inside obj whose items carry the key `want`."""
    if isinstance(obj, list):
        if obj and isinstance(obj[0], dict) and want in obj[0]:
            return obj
        for x in obj[:5]:
            got = find_list(x, want)
            if got:
                return got
    elif isinstance(obj, dict):
        for v in obj.values():
            got = find_list(v, want)
            if got:
                return got
    return []


# ---------------------------------------------------------------- the Fed: SOMA holdings and operations
SOMA_PARTS = (("bills", "Bills"), ("notesbonds", "Notes and bonds"), ("tips", "TIPS"), ("frn", "Floating rate notes"),
              ("tipsInflationCompensation", "TIPS inflation compensation"), ("mbs", "Mortgage securities"))


def soma_weeks(summary):
    """NY Fed SOMA summary -> [{week, bills, notesbonds, tips, frn, tipsInflationCompensation, mbs, treasury}] oldest first
    (dollars). treasury = bills + notes and bonds + TIPS principal + FRNs + TIPS inflation compensation, which is how the
    H.4.1 counts Treasury securities held outright."""
    rows = []
    for r in find_list(summary, "asOfDate"):
        d = to_date(r.get("asOfDate"))
        if not d:
            continue
        row = {"week": d.isoformat()}
        for k, _ in SOMA_PARTS:
            row[k] = num(r.get(k)) or 0.0
        row["treasury"] = sum(row[k] for k in ("bills", "notesbonds", "tips", "frn", "tipsInflationCompensation"))
        rows.append(row)
    rows.sort(key=lambda x: x["week"])
    return rows


def op_kind(t):
    t = (t or "").lower()
    for k in ("bill", "coupon", "tips", "frn"):
        if k in t:
            return k
    return "other"


OP_LABELS = {"bill": "Bills", "coupon": "Notes and bonds (coupons)", "tips": "TIPS", "frn": "Floating rate notes",
             "other": "Other"}


def operations(bank_rows, live_rows):
    """Every Treasury purchase or sale with results, one per operation id, newest copy wins."""
    seen = {}
    for r in list(bank_rows or []) + list(live_rows or []):
        oid = r.get("operationId")
        if not oid or (r.get("auctionStatus") or "").lower() != "results":
            continue
        seen[oid] = r
    out = []
    for r in seen.values():
        d = to_date(r.get("settlementDate")) or to_date(r.get("operationDate"))
        amt = num(r.get("totalParAmtAccepted"))
        if not d or amt is None:
            continue
        out.append({"id": r.get("operationId"), "date": (to_date(r.get("operationDate")) or d).isoformat(),
                    "settle": d.isoformat(), "type": r.get("operationType"), "kind": op_kind(r.get("operationType")),
                    "direction": "sale" if (r.get("operationDirection") or "P").upper() == "S" else "purchase",
                    "accepted": amt, "submitted": num(r.get("totalParAmtSubmitted")),
                    "maturity_from": r.get("maturityRangeStart"), "maturity_to": r.get("maturityRangeEnd")})
    out.sort(key=lambda x: (x["settle"], x["id"]))
    return out


def td_legacy(r):
    """Same mapping as the auction desk's td_legacy. TreasuryDirect renamed its result fields in late 2026 (auctionDate -> competitiveAuctionCloseDate,
    totalAccepted -> grandTotalParAwarded, ...). Fill the old names from the new ones where the old are empty,
    so rows of either shape read the same. Investor-class accepted/tendered amounts stay competitive-only,
    as in Treasury's results release."""
    if not isinstance(r, dict):
        return r
    out = dict(r)
    pairs = (("auctionDate", ("competitiveAuctionCloseDate",)),
             ("totalAccepted", ("grandTotalParAwarded",)), ("totalTendered", ("grandTotalParRecognized",)),
             ("primaryDealerAccepted", ("primaryDealersCompetitiveParAwarded",)),
             ("directBidderAccepted", ("directBiddersCompetitiveParAwarded",)),
             ("indirectBidderAccepted", ("indirectBiddersCompetitiveParAwarded",)),
             ("primaryDealerTendered", ("primaryDealersCompetitiveParRecognized",)),
             ("directBidderTendered", ("directBiddersCompetitiveParRecognized",)),
             ("indirectBidderTendered", ("indirectBiddersCompetitiveParRecognized",)),
             ("competitiveAccepted", ("subtotalCompetitiveParAwardedInsideOfOfferingAmount",)),
             ("competitiveTendered", ("subtotalCompetitiveParRecognizedInsideOfOfferingAmount",)),
             ("somaAccepted", ("somaNoncompetitiveParAwarded",)),
             ("highInvestmentRate", ("investmentRate",)), ("highDiscountRate", ("highRate",)),
             ("averageMedianYield", ("medianYield",)), ("averageMedianDiscountRate", ("medianRate",)),
             ("averageMedianDiscountMargin", ("medianDiscountMargin",)), ("lowDiscountRate", ("lowRate",)),
             ("allocationPercentage", ("allottedAtHighYieldPercentage", "allottedAtHighRatePercentage",
                                       "allottedAtHighDiscountMarginPercentage")),
             ("tips", ("inflationProtected", "inflationIndexSecurity")),
             ("inflationIndexSecurity", ("inflationProtected",)),
             ("pdfFilenameCompetitiveResults", ("treasuryAuctionResultsPressReleaseFileName",)))
    for old, news in pairs:
        if out.get(old) in (None, ""):
            for new in news:
                if out.get(new) not in (None, ""):
                    out[old] = out[new]
                    break
    if out.get("noncompetitiveAccepted") in (None, "") and out.get("subtotalNoncompetitiveParAwardedInsideOfOfferingAmount") not in (None, ""):
        # the old figure left out FIMA's noncompetitive awards (checked against FiscalData, ops 7589)
        try:
            out["noncompetitiveAccepted"] = str(float(out["subtotalNoncompetitiveParAwardedInsideOfOfferingAmount"])
                                                - float(out.get("fimaNoncompetitiveParAwarded") or 0))
        except (TypeError, ValueError):
            pass
    return out


def td_rows(items):
    """TreasuryDirect's auctioned-securities answer in FiscalData's field names (camelCase to snake_case), results only."""
    import re as _re
    out = []
    for x in items or []:
        if not isinstance(x, dict):
            continue
        r = {_re.sub(r"(?<!^)(?=[A-Z])", "_", k).lower(): v for k, v in td_legacy(x).items()}
        r["noncomp_accepted"] = r.get("noncompetitive_accepted")
        if num(r.get("total_accepted")) and to_date(r.get("auction_date")):
            r["auction_date"] = str(r["auction_date"])[:10]
            r["issue_date"] = str(r.get("issue_date") or "")[:10]
            out.append(r)
    return out


def auction_rows(bank):
    """FiscalData auction rows from the auction desk's bank, in whatever wrapper it is kept."""
    if isinstance(bank, dict) and isinstance(bank.get("rows"), dict):
        rows = list(bank["rows"].values())   # the auction desk keeps FiscalData rows keyed by record
    elif isinstance(bank, dict) and isinstance(bank.get("rows"), list):
        rows = bank["rows"]
    else:
        rows = bank if isinstance(bank, list) else find_list(bank, "auction_date")
    out = []
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        d = to_date(r.get("auction_date"))
        if not d:
            continue
        out.append({"auction_date": d.isoformat(), "issue_date": (to_date(r.get("issue_date")) or d).isoformat(),
                    "type": str(r.get("security_type") or ""), "term": str(r.get("security_term") or ""),
                    "cusip": r.get("cusip"), "total": num(r.get("total_accepted")), "pd": num(r.get("primary_dealer_accepted")),
                    "direct": num(r.get("direct_bidder_accepted")), "indirect": num(r.get("indirect_bidder_accepted")),
                    "noncomp": num(r.get("noncomp_accepted")), "soma": num(r.get("soma_accepted")),
                    "tips": str(r.get("inflation_index_security") or "").lower() == "yes",
                    "frn": str(r.get("floating_rate") or "").lower() == "yes"})
    # one row per security and auction date
    uniq = {}
    for r in out:
        uniq[(r["cusip"], r["auction_date"])] = r
    return sorted(uniq.values(), key=lambda x: x["auction_date"])


def sec_class(a):
    if a["tips"]:
        return "TIPS"
    if a["frn"]:
        return "FRN"
    t = a["type"].lower()
    if "bill" in t:
        return "Bills"
    if "bond" in t:
        return "Bonds"
    if "note" in t:
        return "Notes"
    return a["type"] or "Other"


def fed_weekly(weeks, ops, auctions, n=26):
    """The Fed's Treasury buying, week by week (weeks ending Wednesday): change in holdings by type, operation purchases
    and sales settled in the week, auction add-ons issued in the week, and the rest (maturities not replaced and
    inflation compensation)."""
    by_week_ops, by_week_add = {}, {}
    for o in ops:
        w = week_end(to_date(o["settle"])).isoformat()
        d = by_week_ops.setdefault(w, {"purchases": 0.0, "sales": 0.0, "bill": 0.0, "coupon": 0.0, "tips": 0.0,
                                       "frn": 0.0, "other": 0.0, "n": 0})
        sign = 1 if o["direction"] == "purchase" else -1
        d["purchases" if sign > 0 else "sales"] += o["accepted"]
        d[o["kind"]] += sign * o["accepted"]
        d["n"] += 1
    for a in auctions:
        if a["soma"]:
            w = week_end(to_date(a["issue_date"])).isoformat()
            by_week_add[w] = by_week_add.get(w, 0.0) + a["soma"]
    out = []
    for prev, cur in zip(weeks, weeks[1:]):
        w = cur["week"]
        o = by_week_ops.get(w) or {}
        add = by_week_add.get(w, 0.0)
        chg = cur["treasury"] - prev["treasury"]
        bought = (o.get("purchases") or 0.0) - (o.get("sales") or 0.0)
        out.append({"week": w, "treasury_bn": bn(cur["treasury"], 1), "change_bn": bn(chg),
                    "bills_change_bn": bn(cur["bills"] - prev["bills"]),
                    "notesbonds_change_bn": bn(cur["notesbonds"] - prev["notesbonds"]),
                    "tips_change_bn": bn(cur["tips"] - prev["tips"]), "frn_change_bn": bn(cur["frn"] - prev["frn"]),
                    "inflation_comp_change_bn": bn(cur["tipsInflationCompensation"] - prev["tipsInflationCompensation"]),
                    "mbs_change_bn": bn(cur["mbs"] - prev["mbs"]),
                    "bought_in_operations_bn": bn(bought), "bill_purchases_bn": bn(o.get("bill") or 0.0),
                    "coupon_purchases_bn": bn((o.get("coupon") or 0.0) + (o.get("tips") or 0.0) + (o.get("frn") or 0.0)),
                    "sold_bn": bn(o.get("sales") or 0.0), "operations": o.get("n", 0),
                    "auction_addons_bn": bn(add),
                    "matured_not_replaced_bn": bn(chg - bought - add - (cur["tipsInflationCompensation"] - prev["tipsInflationCompensation"]))})
    return out[-n:] if n else out


def window(rows, n, field):
    vals = [r[field] for r in rows[-n:] if r.get(field) is not None]
    return rnd(sum(vals), 2) if vals else None


def monthly_history(weeks_all, ops, auctions, gcf, first=HISTORY_FROM):
    """Month by month for the charts: Fed Treasury holdings at month end by type ($bn), the month's change, purchases
    in operations by kind, auction add-ons, and the GCF repo month averages."""
    end_of_month = {}
    for w in weeks_all:
        end_of_month[w["week"][:7]] = w
    months = sorted(m for m in end_of_month if m >= first)
    buys, adds = {}, {}
    for o in ops:
        m = o["settle"][:7]
        d = buys.setdefault(m, {"bill": 0.0, "coupon": 0.0, "sale": 0.0})
        if o["direction"] == "sale":
            d["sale"] += o["accepted"]
        elif o["kind"] == "bill":
            d["bill"] += o["accepted"]
        else:
            d["coupon"] += o["accepted"]
    for a in auctions:
        if a["soma"]:
            m = a["issue_date"][:7]
            adds[m] = adds.get(m, 0.0) + a["soma"]
    g = {}
    for r in gcf:
        m = r["date"][:7]
        x = g.setdefault(m, {"tsy": [], "mbs": [], "vol": [], "spr": []})
        if r.get("tsy_rate") is not None:
            x["tsy"].append(r["tsy_rate"])
        if r.get("mbs_rate") is not None:
            x["mbs"].append(r["mbs_rate"])
        if r.get("tsy_par") is not None:
            x["vol"].append(r["tsy_par"])
        if r.get("tsy_vs_tgcr_bp") is not None:
            x["spr"].append(r["tsy_vs_tgcr_bp"])
    rows, prev = [], None
    for m in months:
        w = end_of_month[m]
        b = buys.get(m, {})
        row = {"m": m, "treasury": bn(w["treasury"], 1), "bills": bn(w["bills"], 1), "notesbonds": bn(w["notesbonds"], 1),
               "tips": bn(w["tips"] + w["tipsInflationCompensation"], 1), "frn": bn(w["frn"], 1), "mbs": bn(w["mbs"], 1),
               "change": bn(w["treasury"] - prev["treasury"], 1) if prev else None,
               "bill_purchases": bn(b.get("bill", 0.0), 1), "coupon_purchases": bn(b.get("coupon", 0.0), 1),
               "sales": bn(b.get("sale", 0.0), 1), "auction_addons": bn(adds.get(m, 0.0), 1)}
        x = g.get(m)
        if x:
            avg = lambda v: sum(v) / len(v) if v else None  # noqa: E731
            row.update({"gcf_tsy": rnd(avg(x["tsy"]), 3), "gcf_mbs": rnd(avg(x["mbs"]), 3),
                        "gcf_vol": bn(avg(x["vol"]), 1), "gcf_spread": rnd(avg(x["spr"]), 1)})
        rows.append(row)
        prev = w
    return rows


# ---------------------------------------------------------------- auction buyers
CLASSES = ("Bills", "Notes", "Bonds", "TIPS", "FRN")


def auction_buyers(auctions, today, days=365):
    """Who took the auctions over the last year by security class: primary dealers, direct bidders, indirect bidders
    (mostly foreign official and investment funds bidding through dealers), non-competitive bidders, and what the Fed
    added on top. Shares are of the amount sold to the public (total accepted, which excludes the Fed's add-on)."""
    cut = (today - timedelta(days=days)).isoformat()
    out = []
    for cls in ("All",) + CLASSES:
        rows = [a for a in auctions if a["auction_date"] >= cut and (cls == "All" or sec_class(a) == cls) and a["total"]]
        if not rows:
            continue
        tot = sum(a["total"] for a in rows)
        part = {k: sum(a[k] or 0.0 for a in rows) for k in ("pd", "direct", "indirect", "noncomp", "soma")}
        out.append({"class": cls, "auctions": len(rows), "sold_bn": bn(tot, 1),
                    "dealers_pct": rnd(part["pd"] / tot * 100, 1), "direct_pct": rnd(part["direct"] / tot * 100, 1),
                    "indirect_pct": rnd(part["indirect"] / tot * 100, 1),
                    "noncompetitive_pct": rnd(part["noncomp"] / tot * 100, 1),
                    "fed_addon_bn": bn(part["soma"], 1), "fed_addon_pct_of_sold": rnd(part["soma"] / tot * 100, 1)})
    return out


def auction_share_history(auctions, first=HISTORY_FROM):
    """Month by month share of notes and bonds (coupon auctions) taken by indirect bidders, dealers and direct bidders.
    Shares use only auctions whose bidder split is published; months without one carry no shares."""
    g = {}
    for a in auctions:
        m = a["auction_date"][:7]
        if m < first or sec_class(a) not in ("Notes", "Bonds") or not a["total"]:
            continue
        x = g.setdefault(m, [0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
        x[0] += a["total"]
        x[4] += a["soma"] or 0.0
        if a["pd"] or a["indirect"]:
            x[5] += a["total"]
            x[1] += a["pd"] or 0.0
            x[2] += a["direct"] or 0.0
            x[3] += a["indirect"] or 0.0
    return [{"m": m, "indirect_pct": rnd(x[3] / x[5] * 100, 1) if x[5] else None,
             "dealers_pct": rnd(x[1] / x[5] * 100, 1) if x[5] else None,
             "direct_pct": rnd(x[2] / x[5] * 100, 1) if x[5] else None,
             "coupon_sold_bn": bn(x[0], 1), "coupon_fed_addon_bn": bn(x[4], 1)}
            for m, x in sorted(g.items())]


def recent_auctions(auctions, n=20):
    rows = [a for a in auctions if a["total"]][-n:]
    out = []
    for a in reversed(rows):
        t = a["total"]
        out.append({"auction_date": a["auction_date"], "issue_date": a["issue_date"], "class": sec_class(a), "term": a["term"],
                    "sold_bn": bn(t, 1), "dealers_pct": rnd((a["pd"] or 0) / t * 100, 1),
                    "direct_pct": rnd((a["direct"] or 0) / t * 100, 1), "indirect_pct": rnd((a["indirect"] or 0) / t * 100, 1),
                    "fed_addon_bn": bn(a["soma"] or 0.0, 2)})
    return out


# ---------------------------------------------------------------- overnight repo: DTCC GCF Repo Index
def parse_gcf(text):
    out = []
    rd = csv.reader(io.StringIO(text))
    head = [h.strip().lower() for h in next(rd, [])]

    def col(*names):
        for i, h in enumerate(head):
            if all(n in h for n in names):
                return i
        return None
    i_d, i_mp, i_mr = col("date"), col("mbs", "par"), col("mbs", "average")
    i_tp, i_tr = col("treasury", "par"), col("treasury", "average")
    if i_d is None or i_tr is None:
        return out
    for r in rd:
        try:
            d = datetime.strptime(r[i_d].strip(), "%m/%d/%Y").date()
        except (ValueError, IndexError):
            continue
        out.append({"date": d.isoformat(), "tsy_rate": num(r[i_tr]), "tsy_par": num(r[i_tp]) if i_tp is not None else None,
                    "mbs_rate": num(r[i_mr]) if i_mr is not None else None,
                    "mbs_par": num(r[i_mp]) if i_mp is not None else None})
    return out


def rate_map(bank):
    out = {}
    for r in find_list(bank, "effectiveDate"):
        d, v = r.get("effectiveDate"), num(r.get("percentRate"))
        if d and v is not None:
            out[str(d)[:10]] = v
    return out


def repo_section(gcf, tgcr, sofr):
    rows = []
    for r in gcf:
        t, s = tgcr.get(r["date"]), sofr.get(r["date"])
        r = dict(r)
        r["tgcr"], r["sofr"] = t, s
        r["tsy_vs_tgcr_bp"] = rnd((r["tsy_rate"] - t) * 100, 1) if r.get("tsy_rate") is not None and t is not None else None
        r["mbs_vs_tsy_bp"] = rnd((r["mbs_rate"] - r["tsy_rate"]) * 100, 1) if r.get("mbs_rate") is not None and r.get("tsy_rate") is not None else None
        rows.append(r)
    if not rows:
        return rows, {"available": False}
    last = rows[-1]
    hist_spr = sorted(x["tsy_vs_tgcr_bp"] for x in rows if x["tsy_vs_tgcr_bp"] is not None)
    pct = None
    if hist_spr and last["tsy_vs_tgcr_bp"] is not None:
        pct = rnd(sum(1 for x in hist_spr if x <= last["tsy_vs_tgcr_bp"]) / len(hist_spr) * 100, 0)
    tail = rows[-20:]
    avg = lambda f: rnd(sum(x[f] for x in tail if x.get(f) is not None) / max(1, sum(1 for x in tail if x.get(f) is not None)), 3)  # noqa: E731
    summary = {"available": True, "date": last["date"], "tsy_rate": last["tsy_rate"], "mbs_rate": last["mbs_rate"],
               "tsy_volume_bn": bn(last["tsy_par"], 1), "mbs_volume_bn": bn(last["mbs_par"], 1),
               "tgcr": last["tgcr"], "sofr": last["sofr"], "tsy_vs_tgcr_bp": last["tsy_vs_tgcr_bp"],
               "mbs_vs_tsy_bp": last["mbs_vs_tsy_bp"], "spread_percentile": pct, "days_banked": len(rows),
               "first_day": rows[0]["date"], "tsy_rate_20d_avg": avg("tsy_rate"), "tsy_vs_tgcr_20d_avg_bp": avg("tsy_vs_tgcr_bp"),
               "tsy_volume_20d_avg_bn": bn(avg("tsy_par"), 1) if avg("tsy_par") else None}
    return rows, summary


# ---------------------------------------------------------------- Treasury investor class allotments
def investor_class_links(html):
    return sorted(set(re.findall(r'href=["\']?([^"\'\s>]+\.(?:xls|xlsx))', html or "", re.I)))


IC_CLASSES = (("fed", "Federal Reserve (SOMA)"), ("banks", "Banks"), ("individuals", "Individuals"),
              ("dealers", "Dealers and brokers"), ("pension_insurance", "Pension funds and insurers"),
              ("investment_funds", "Investment funds"), ("foreign", "Foreign and international"), ("other", "Other"))
IC_KEYS = [k for k, _ in IC_CLASSES]


def current_ic_links(links):
    """The two workbooks that run from October 2009 to today (Treasury renames them each month: <Month>-<d>-<yyyy>-IC-...)."""
    out = {}
    for l in links:
        name = l.rsplit("/", 1)[-1]
        for kind, tag in (("bills", "IC-Bills"), ("coupons", "IC-Coupons")):
            if tag.lower() in name.lower() and not re.search(r"(19|20)\d\d-Sep|Aug-2001|Jan-2000", name) and kind not in out:
                out[kind] = l if l.startswith("http") else "https://home.treasury.gov" + l
    return out


def ic_rows(book, kind):
    """Each auction's allotment by investor class (billions) from one workbook (old Excel format, read with xlrd)."""
    import xlrd
    sh = xlrd.open_workbook(file_contents=book).sheet_by_index(0)
    out = []
    for i in range(sh.nrows):
        r = sh.row_values(i)
        if len(r) < 14 or not isinstance(r[0], float) or not isinstance(r[5], float) or r[5] <= 0:
            continue
        row = {"issue": (date(1899, 12, 30) + timedelta(days=int(r[0]))).isoformat(), "term": str(r[1]).strip(),
               "kind": kind, "cusip": str(r[3]).strip(), "total": r[5]}
        for j, k in enumerate(IC_KEYS, 6):
            row[k] = r[j] if isinstance(r[j], float) else 0.0
        out.append(row)
    return out


def _shares(rows, ex_fed=False):
    tot = {k: sum(r[k] for r in rows) for k in IC_KEYS}
    base = sum(r["total"] for r in rows) - (tot["fed"] if ex_fed else 0)
    if base <= 0:
        return None
    return {k: {"bn": round(tot[k], 1), "share_pct": round(100 * tot[k] / base, 1)} for k in IC_KEYS if not (ex_fed and k == "fed")}


def ic_summary(rows, today, first="2009-10"):
    """Who bought Treasury auctions over the last year (and the year before), by bills, notes and bonds, and all;
    the month-by-month shares since October 2009 and the newest auctions."""
    if not rows:
        return {"available": False}
    rows = sorted(rows, key=lambda r: (r["issue"], r["kind"], r["term"]))
    y1, y2 = (today - timedelta(days=365)).isoformat(), (today - timedelta(days=730)).isoformat()
    win = {}
    for name, keep in (("all", lambda r: True), ("bills", lambda r: r["kind"] == "bills"), ("coupons", lambda r: r["kind"] == "coupons")):
        last = [r for r in rows if keep(r) and r["issue"] > y1]
        prior = [r for r in rows if keep(r) and y2 < r["issue"] <= y1]
        win[name] = {"auctions": len(last), "issued_bn": round(sum(r["total"] for r in last), 1),
                     "last_year": _shares(last), "prior_year": _shares(prior), "last_year_ex_fed": _shares(last, True)}
    hist = {}
    for name, keep in (("all", lambda r: True), ("coupons", lambda r: r["kind"] == "coupons")):
        by = {}
        for r in rows:
            if keep(r) and r["issue"][:7] >= first:
                by.setdefault(r["issue"][:7], []).append(r)
        hist[name] = []
        for m in sorted(by):
            sh = _shares(by[m])
            if sh:
                rec = {"m": m, "issued": round(sum(r["total"] for r in by[m]), 1)}
                rec.update({k: sh[k]["share_pct"] for k in IC_KEYS})
                hist[name].append(rec)
    recent = []
    for r in reversed([x for x in rows if x["kind"] == "coupons"][-16:]):
        rec = {"issue": r["issue"], "term": r["term"], "total_bn": round(r["total"], 2)}
        rec.update({k: round(100 * r[k] / r["total"], 1) for k in IC_KEYS})
        recent.append(rec)
    return {"available": True, "as_of": rows[-1]["issue"], "auctions": len(rows), "first_issue": rows[0]["issue"],
            "classes": [{"key": k, "name": n} for k, n in IC_CLASSES], "windows": win, "history": hist,
            "recent_coupons": recent,
            "note": "Treasury's allotments by investor class, issue by issue, in billions. Investment funds include mutual "
                    "funds, money market funds and hedge funds; foreign and international includes foreign central banks; "
                    "the Federal Reserve's amount is its add-on for maturing holdings, on top of the amount sold to the public."}


# ---------------------------------------------------------------- build
def headline(weekly, ops):
    if not weekly:
        return None
    w = weekly[-1]
    parts = ["In the week to %s the Fed's Treasury holdings %s $%.1f billion" % (
        w["week"], "rose" if (w["change_bn"] or 0) >= 0 else "fell", abs(w["change_bn"] or 0))]
    b = w.get("bought_in_operations_bn") or 0
    if b:
        parts.append("it bought $%.1f billion in its own operations (bills $%.1f billion)" % (b, w.get("bill_purchases_bn") or 0))
    if w.get("auction_addons_bn"):
        parts.append("added $%.1f billion at auctions" % w["auction_addons_bn"])
    return "; ".join(parts) + "."


def build(src, now, log=print):
    weeks = soma_weeks(src.get("soma"))
    ops = operations(src.get("tsy_bank"), src.get("tsy_live"))
    auctions = auction_rows(src.get("auctions"))
    if src.get("auctions_recent"):
        merged = {(a["cusip"], a["auction_date"]): a for a in auctions}
        for a in auction_rows(src["auctions_recent"]):
            merged[(a["cusip"], a["auction_date"])] = a
        auctions = sorted(merged.values(), key=lambda x: x["auction_date"])
    gcf_rows, repo = repo_section(src.get("gcf") or [], rate_map(src.get("tgcr")), rate_map(src.get("sofr")))
    weekly_all = fed_weekly(weeks, ops, auctions, n=0)
    weekly = weekly_all[-26:]
    today = now.date()
    year_ago = (today - timedelta(days=365)).isoformat()
    ops_year = [o for o in ops if o["settle"] >= year_ago]
    ytd = [o for o in ops if o["settle"] >= "%d-01-01" % today.year]
    last = weeks[-1] if weeks else None
    fed = {"as_of": last["week"] if last else None,
           "holdings_bn": {k: bn(last[k], 1) for k, _ in SOMA_PARTS} if last else {},
           "treasury_bn": bn(last["treasury"], 1) if last else None,
           "change_1w_bn": window(weekly_all, 1, "change_bn"), "change_4w_bn": window(weekly_all, 4, "change_bn"),
           "change_13w_bn": window(weekly_all, 13, "change_bn"), "change_52w_bn": window(weekly_all, 52, "change_bn"),
           "bought_4w_bn": window(weekly_all, 4, "bought_in_operations_bn"),
           "bought_13w_bn": window(weekly_all, 13, "bought_in_operations_bn"),
           "bought_52w_bn": window(weekly_all, 52, "bought_in_operations_bn"),
           "addons_4w_bn": window(weekly_all, 4, "auction_addons_bn"),
           "addons_13w_bn": window(weekly_all, 13, "auction_addons_bn"),
           "bought_ytd_bn": bn(sum(o["accepted"] * (1 if o["direction"] == "purchase" else -1) for o in ytd), 1),
           "operations_last_year": len(ops_year),
           "operations_by_kind_last_year": {OP_LABELS[k]: bn(sum(o["accepted"] for o in ops_year if o["kind"] == k and o["direction"] == "purchase"), 1)
                                            for k in OP_LABELS if any(o["kind"] == k for o in ops_year)},
           "headline": headline(weekly, ops)}
    recent_ops = [{"date": o["date"], "settle": o["settle"], "type": o["type"], "direction": o["direction"],
                   "accepted_bn": bn(o["accepted"], 3), "submitted_bn": bn(o["submitted"], 2),
                   "cover": rnd(o["submitted"] / o["accepted"], 2) if o["submitted"] and o["accepted"] else None,
                   "maturity_from": o["maturity_from"], "maturity_to": o["maturity_to"], "id": o["id"]}
                  for o in reversed(ops[-30:])]
    buyers = auction_buyers(auctions, today)
    if src.get("ic_rows"):
        investor_class = ic_summary(src["ic_rows"], today)
        investor_class["files"] = src.get("ic_files") or []
    else:
        investor_class = src.get("investor_class") or {"available": False,
                                                       "note": "Treasury's investor class workbooks were not read on this run."}
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(),
           "fed": fed, "fed_weekly": list(reversed(weekly)), "fed_operations": recent_ops,
           "auction_buyers_last_year": buyers, "recent_auctions": recent_auctions(auctions),
           "investor_class": investor_class,
           "repo": repo, "repo_days": list(reversed(gcf_rows[-30:])),
           "history": monthly_history(weeks, ops, auctions, gcf_rows),
           "auction_share_history": auction_share_history(auctions),
           "freshness": {"soma_week": last["week"] if last else None, "newest_operation": ops[-1]["date"] if ops else None,
                         "newest_auction": auctions[-1]["auction_date"] if auctions else None,
                         "gcf_day": repo.get("date"), "operations_banked": len(ops), "auctions_banked": len(auctions),
                         "auctions_topped_up": len(src.get("auctions_recent") or []), "soma_weeks": len(weeks)},
           "how_to_read": [
               "The Fed's weekly change in Treasury holdings = what it bought in its own operations + what it added at "
               "auctions (rolling maturing holdings into new issues) + TIPS inflation compensation - securities that "
               "matured and were not replaced. All four come from the New York Fed's and Treasury's own numbers.",
               "Bill purchases since December 2025 have two purposes. Some are reserve management purchases, which "
               "add bank reserves; the Fed says they are not a change in the stance of policy. The rest put money "
               "from mortgage bonds that paid off into bills, which keeps the Fed's total steady. The Fed Treasury "
               "buying page shows how much each plan sets aside for each.",
               "At auctions, indirect bidders are mostly foreign central banks and investment funds bidding through "
               "dealers; direct bidders buy for their own account; primary dealers take what is left. A dealer share "
               "well above normal means weak end demand.",
               "The GCF Repo Index is the rate on overnight general collateral repo between dealers, cleared at DTCC. "
               "When it trades well above the New York Fed's TGCR, dealers are short of cash to finance their "
               "Treasury holdings: watch it around month ends, tax dates and big settlements."],
           "sources": [
               {"name": "Federal Reserve Bank of New York, SOMA holdings and Treasury operations",
                "link": "https://www.newyorkfed.org/markets/soma-holdings"},
               {"name": "U.S. Treasury, FiscalData auction results", "link": "https://fiscaldata.treasury.gov/datasets/treasury-securities-auctions-data/"},
               {"name": "U.S. Treasury, investor class auction allotments", "link": IC_PAGE},
               {"name": "DTCC, GCF Repo Index", "link": "https://www.dtcc.com/charts/dtcc-gcf-repo-index"},
               {"name": "Federal Reserve Bank of New York, reference rates (TGCR, SOFR)",
                "link": "https://www.newyorkfed.org/markets/reference-rates"}],
           "missing": src.get("missing") or []}
    return doc


def fetch_all(s3, log=print):
    missing = []
    src = {}
    try:
        src["soma"] = json.loads(http(NYFED + "/soma/summary.json"))
    except Exception as e:  # noqa: BLE001
        missing.append("NY Fed SOMA summary: %s" % e)
        src["soma"] = {}
    bank = read_bank(s3, TSY_BANK, log)
    src["tsy_bank"] = find_list(bank, "operationId") if bank else []
    try:
        start = (date.today() - timedelta(days=45)).isoformat()
        src["tsy_live"] = find_list(json.loads(http(NYFED + "/tsy/all/results/summary/search.json?startDate=" + start)), "operationId")
    except Exception as e:  # noqa: BLE001
        missing.append("NY Fed Treasury operations (latest): %s" % e)
        src["tsy_live"] = []
    src["auctions"] = read_bank(s3, AUCTION_BANK, log) or []
    if not src["auctions"]:
        missing.append("auction bank (justhodl-auction-desk) unreadable")
    # top up with FiscalData's newest results: the desk's bank can lag
    have = auction_rows(src["auctions"])
    start = (to_date(have[-1]["auction_date"]) - timedelta(days=10)).isoformat() if have else (date.today() - timedelta(days=400)).isoformat()
    try:
        recent, page = [], 1
        while page <= 10:
            body = json.loads(http(FD_AUCTIONS + "?filter=auction_date:gte:%s&sort=-auction_date&page%%5Bsize%%5D=500&page%%5Bnumber%%5D=%d" % (start, page)))
            recent += [r for r in body.get("data") or [] if num(r.get("total_accepted"))]
            if page >= int(((body.get("meta") or {}).get("total-pages")) or 1):
                break
            page += 1
        src["auctions_recent"] = recent
        log("[fiscaldata] %d auctions with results since %s, newest %s" % (len(recent), start, max([str(r.get("auction_date")) for r in recent] or ["none"])))
    except Exception as e:  # noqa: BLE001
        missing.append("FiscalData auctions (newest): %s" % e)
    # and with TreasuryDirect's own results, published the afternoon of each auction (FiscalData can lag by weeks)
    try:
        days = max(14, min(400, (date.today() - to_date(start)).days + 5))
        td = td_rows(json.loads(http(TD_AUCTIONS + "?format=json&days=%d" % days, ua=BROWSER_UA)))
        src["auctions_recent"] = (src.get("auctions_recent") or []) + td
        log("[treasurydirect] %d auctions with results in the last %d days, newest %s" % (len(td), days, max([r["auction_date"] for r in td] or ["none"])))
    except Exception as e:  # noqa: BLE001
        missing.append("TreasuryDirect auctions (newest): %s" % str(e)[:200])
    src["tgcr"] = read_bank(s3, TGCR_BANK, log) or {}
    src["sofr"] = read_bank(s3, SOFR_BANK, log) or {}
    banked = read_bank(s3, GCF_BANK, log) or {}
    days = {r["date"]: r for r in banked.get("days", [])}
    try:
        txt = http(GCF_CSV + "?v=%d" % int(time.time() * 1000), ua=BROWSER_UA).decode("utf-8", "replace")
        new = parse_gcf(txt)
        for r in new:
            days[r["date"]] = r
        log("[gcf] %d days in DTCC's file, %d banked" % (len(new), len(days)))
    except Exception as e:  # noqa: BLE001
        missing.append("DTCC GCF Repo Index: %s" % e)
    src["gcf"] = sorted(days.values(), key=lambda r: r["date"])
    try:
        links = current_ic_links(investor_class_links(http(IC_PAGE, ua=BROWSER_UA).decode("utf-8", "replace")))
        rows = []
        for kind in ("bills", "coupons"):
            if kind not in links:
                raise RuntimeError("no %s workbook link on Treasury's page" % kind)
            got = ic_rows(http(links[kind], timeout=90, ua=BROWSER_UA), kind)
            log("[investor class] %s: %d auctions" % (kind, len(got)))
            rows += got
        src["ic_rows"] = rows
        src["ic_files"] = [links[k].rsplit("/", 1)[-1] for k in ("bills", "coupons")]
    except Exception as e:  # noqa: BLE001
        missing.append("Treasury investor class workbooks: %s" % e)
        ic = read_bank(s3, IC_BANK, log)
        if ic:
            src["investor_class"] = ic
    src["missing"] = missing
    return src


def run(s3, now=None, dry=False, log=print, src=None):
    now = now or datetime.now(timezone.utc)
    t0 = time.time()
    src = src or fetch_all(s3, log=log)
    doc = build(src, now, log=log)
    doc["took_seconds"] = round(time.time() - t0, 1)
    if dry:
        return doc
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    if src.get("ic_rows") and doc["investor_class"].get("available"):
        s3.put_object(Bucket=BUCKET, Key=IC_BANK, ContentType="application/json",
                      Body=json.dumps(doc["investor_class"], separators=(",", ":")).encode("utf-8"))
    if src.get("gcf"):
        s3.put_object(Bucket=BUCKET, Key=GCF_BANK, ContentType="application/json",
                      Body=json.dumps({"engine": ENGINE, "updated": now.isoformat(), "days": src["gcf"]},
                                      separators=(",", ":")).encode("utf-8"))
    log("[treasury-buyers] wrote %s (%d bytes), SOMA week %s" % (DOCUMENT, len(body), doc["fed"]["as_of"]))
    return doc


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    s3 = boto3.client("s3", region_name="us-east-1")
    doc = run(s3, dry=bool(event.get("dry")))
    return {"ok": True, "soma_week": doc["fed"]["as_of"], "headline": doc["fed"]["headline"],
            "gcf_day": doc["repo"].get("date"), "missing": doc["missing"]}
