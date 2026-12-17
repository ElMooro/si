"""Fill the gap when fiscaldata's auctions_query stops updating.

FiscalData returned no auction after 2026-10-22 (and its last rows carry no results), while
TreasuryDirect's TA_WS securities/auctioned feed keeps publishing same-day results under the field
names it adopted in late 2026. When the newest fiscaldata auction with a bid-to-cover is more than
STALE_DAYS old, completed TreasuryDirect auctions after it are mapped to fiscaldata's field names and
added; a fiscaldata row for the same date and CUSIP that has no results is replaced. A fiscaldata row
after its last result that has no results and no TreasuryDirect match (an announcement TreasuryDirect
never reports as auctioned) is dropped, so one blank amount does not withhold the supply comparison.
Added, replaced and dropped rows are counted in the output; added rows are not part of the captured
fiscaldata originals.
"""
import json
import urllib.request
from datetime import date

TD_URL = "https://www.treasurydirect.gov/TA_WS/securities/auctioned?format=json&days=%d"
STALE_DAYS = 5
MAX_DAYS = 200

# Same normalisation as justhodl-auction-desk's td_legacy (TreasuryDirect renamed its result fields
# in late 2026); tests/test_auction_td_supplement.py keeps the two in step.
PAIRS = (("auctionDate", ("competitiveAuctionCloseDate",)),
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
         ("pdfFilenameCompetitiveResults", ("treasuryAuctionResultsPressReleaseFileName",)))

# TreasuryDirect name -> fiscaldata auctions_query name read by the detector.
FIELD_MAP = (("issueDate", "issue_date"), ("maturityDate", "maturity_date"),
             ("securityType", "security_type"), ("securityTerm", "security_term"),
             ("originalSecurityTerm", "original_security_term"), ("cusip", "cusip"),
             ("tips", "inflation_index_security"), ("floatingRate", "floating_rate"), ("reopening", "reopening"),
             ("highDiscountRate", "high_discnt_rate"), ("lowDiscountRate", "low_discnt_rate"),
             ("averageMedianDiscountRate", "median_discnt_rate"), ("highInvestmentRate", "high_investment_rate"),
             ("highYield", "high_yield"), ("lowYield", "low_yield"), ("averageMedianYield", "median_yield"),
             ("highDiscountMargin", "high_discount_margin"), ("lowDiscountMargin", "low_discount_margin"),
             ("averageMedianDiscountMargin", "median_discount_margin"),
             ("bidToCoverRatio", "bid_to_cover_ratio"), ("allocationPercentage", "allocation_pctage"),
             ("primaryDealerAccepted", "primary_dealer_accepted"), ("directBidderAccepted", "direct_bidder_accepted"),
             ("indirectBidderAccepted", "indirect_bidder_accepted"), ("totalAccepted", "total_accepted"),
             ("totalTendered", "total_tendered"), ("offeringAmount", "offering_amt"),
             ("competitiveAccepted", "comp_accepted"), ("noncompetitiveAccepted", "noncomp_accepted"))


def _blank(v):
    return v is None or (isinstance(v, str) and v.strip() in ("", "null"))


def _num(v):
    try:
        return None if _blank(v) else float(str(v).replace(",", ""))
    except (TypeError, ValueError):
        return None


def td_legacy(r):
    out = dict(r)
    for old, news in PAIRS:
        if _blank(out.get(old)):
            for new in news:
                if not _blank(out.get(new)):
                    out[old] = out[new]
                    break
    if _blank(out.get("noncompetitiveAccepted")) and not _blank(out.get("subtotalNoncompetitiveParAwardedInsideOfOfferingAmount")):
        try:
            out["noncompetitiveAccepted"] = str(float(out["subtotalNoncompetitiveParAwardedInsideOfOfferingAmount"])
                                                - float(out.get("fimaNoncompetitiveParAwarded") or 0))
        except (TypeError, ValueError):
            pass
    return out


def to_fiscal(row):
    """One TreasuryDirect auctioned row -> a fiscaldata-shaped record, or None when it has no results."""
    if not isinstance(row, dict):
        return None
    r = td_legacy(row)
    day = str(r.get("auctionDate") or "")[:10]
    try:
        date.fromisoformat(day)
    except ValueError:
        return None
    cusip = r.get("cusip")
    if not isinstance(cusip, str) or not cusip.strip() or _num(r.get("bidToCoverRatio")) is None:
        return None
    out = {"auction_date": day}
    for td, fd in FIELD_MAP:
        v = r.get(td)
        out[fd] = None if _blank(v) else str(v)
    for key in ("issue_date", "maturity_date"):
        if out.get(key):
            out[key] = out[key][:10]
    return out


def _fetch(days):
    req = urllib.request.Request(TD_URL % days, headers={"Accept": "application/json",
                                 "User-Agent": "justhodl-auction-crisis-detector/2.3", "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=25) as resp:
        if resp.status != 200:
            raise ValueError("TreasuryDirect HTTP %s" % resp.status)
        body = json.loads(resp.read(8 * 1024 * 1024))
    if not isinstance(body, list):
        raise ValueError("TreasuryDirect answer is not a list")
    return body


def supplement(raw, end_date, fetch=None):
    """Return (rows, info). Rows are raw plus TreasuryDirect auctions newer than fiscaldata's last result."""
    complete = [r.get("auction_date") for r in raw if isinstance(r, dict) and _num(r.get("bid_to_cover_ratio")) is not None
                and isinstance(r.get("auction_date"), str)]
    newest = max(complete) if complete else None
    end = date.fromisoformat(end_date)
    gap = (end - date.fromisoformat(newest)).days if newest else MAX_DAYS
    info = {"source": "treasurydirect.gov TA_WS securities/auctioned", "fiscaldata_newest_result": newest,
            "gap_days": gap, "status": "not_needed", "added": 0, "replaced": 0, "dropped": [], "newest_added": None}
    if not raw:  # an empty fiscaldata window keeps the detector's own no-data path
        info["status"] = "no_fiscaldata_rows"
        return raw, info
    if gap <= STALE_DAYS:
        return raw, info
    try:
        rows = (fetch or _fetch)(min(MAX_DAYS, gap + 7))
    except Exception as exc:  # the fiscaldata rows still publish; the gap is reported
        info.update(status="failed", error=type(exc).__name__)
        return raw, info
    index = {(r.get("auction_date"), r.get("cusip")): i for i, r in enumerate(raw) if isinstance(r, dict)}
    out = list(raw)
    seen = set()
    for row in rows:
        rec = to_fiscal(row)
        if rec is None or rec["auction_date"] > end_date or (newest and rec["auction_date"] <= newest):
            continue
        key = (rec["auction_date"], rec["cusip"])
        if key in seen:
            continue
        seen.add(key)
        if key in index:
            if _num(out[index[key]].get("bid_to_cover_ratio")) is None:
                out[index[key]] = rec
                info["replaced"] += 1
            continue
        out.append(rec)
        info["added"] += 1
        info["newest_added"] = max(info["newest_added"] or "", rec["auction_date"])
    kept = []
    for r in out:
        day = r.get("auction_date") if isinstance(r, dict) else None
        if (isinstance(day, str) and newest and day > newest and (day, r.get("cusip")) not in seen
                and _num(r.get("bid_to_cover_ratio")) is None and _num(r.get("total_accepted")) is None):
            info["dropped"].append({"auction_date": day, "cusip": r.get("cusip"), "security_term": r.get("security_term")})
            continue
        kept.append(r)
    out = kept
    out.sort(key=lambda r: (str(r.get("auction_date") or ""), str(r.get("cusip") or "")), reverse=True)
    info["status"] = "supplemented" if info["added"] or info["replaced"] or info["dropped"] else "nothing_new"
    return out, info
