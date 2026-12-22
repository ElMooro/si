"""TreasuryDirect's auction fields under the names engines read.

TreasuryDirect renamed them in October 2026 (auctionDate became competitiveAuctionCloseDate, totalAccepted became
grandTotalParAwarded and so on). An engine that still asked for the old names saw a calendar with no dates and results
with no amounts. Same map as justhodl-auction-desk's td_legacy; an old name still wins where the record carries it.
"""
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
         ("fimaNoncompetitiveAccepted", ("fimaNoncompetitiveParAwarded",)),
         ("somaAccepted", ("somaNoncompetitiveParAwarded",)),
         ("highInvestmentRate", ("investmentRate",)), ("highDiscountRate", ("highRate",)),
         ("averageMedianYield", ("medianYield",)), ("averageMedianDiscountRate", ("medianRate",)),
         ("averageMedianDiscountMargin", ("medianDiscountMargin",)), ("lowDiscountRate", ("lowRate",)),
         ("allocationPercentage", ("allottedAtHighYieldPercentage", "allottedAtHighRatePercentage",
                                   "allottedAtHighDiscountMarginPercentage")),
         ("tips", ("inflationProtected", "inflationIndexSecurity")),
         ("pdfFilenameCompetitiveResults", ("treasuryAuctionResultsPressReleaseFileName",)))


def _blank(v):
    return v is None or (isinstance(v, str) and v.strip() in ("", "null"))


def legacy(r):
    if not isinstance(r, dict):
        return r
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
