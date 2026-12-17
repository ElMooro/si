## fiscaldata newest rows

**Status:** success  
**Duration:** 2.5s  
**Finished:** 2026-12-17T17:11:23+00:00  

## Log
- `17:11:21` status 200 total-count 11154
- `17:11:21` {"auction_date": "2026-10-22", "security_term": "5-Year", "cusip": "91282CRR4", "high_yield": "null", "high_investment_rate": "null", "bid_to_cover_ratio": "null", "record_date": "2026-10-30"}
- `17:11:21` {"auction_date": "2026-10-21", "security_term": "19-Year 10-Month", "cusip": "912810UX4", "high_yield": "null", "high_investment_rate": "null", "bid_to_cover_ratio": "null", "record_date": "2026-10-23"}
- `17:11:21` {"auction_date": "2026-10-20", "security_term": "6-Week", "cusip": "912797VA2", "high_yield": "null", "high_investment_rate": "null", "bid_to_cover_ratio": "null", "record_date": "2026-10-22"}
- `17:11:21` {"auction_date": "2026-10-19", "security_term": "13-Week", "cusip": "912797TM9", "high_yield": "null", "high_investment_rate": "null", "bid_to_cover_ratio": "null", "record_date": "2026-10-22"}
- `17:11:21` {"auction_date": "2026-10-19", "security_term": "26-Week", "cusip": "912797WV5", "high_yield": "null", "high_investment_rate": "null", "bid_to_cover_ratio": "null", "record_date": "2026-10-22"}
- `17:11:21` {"auction_date": "2026-10-15", "security_term": "8-Week", "cusip": "912797WF0", "high_yield": "null", "high_investment_rate": "4.132000", "bid_to_cover_ratio": "2.260000", "record_date": "2026-10-20"}
- `17:11:21` {"auction_date": "2026-10-15", "security_term": "4-Week", "cusip": "912797VX2", "high_yield": "null", "high_investment_rate": "4.068000", "bid_to_cover_ratio": "2.560000", "record_date": "2026-10-20"}
- `17:11:21` {"auction_date": "2026-10-14", "security_term": "17-Week", "cusip": "912797WZ6", "high_yield": "null", "high_investment_rate": "4.313000", "bid_to_cover_ratio": "2.790000", "record_date": "2026-10-20"}
- `17:11:21` after Oct 22: total-count 0
- `17:11:21` oct22 {"auction_date": "2026-10-22", "security_term": "5-Year", "cusip": "91282CRR4", "high_yield": "null", "bid_to_cover_ratio": "null", "primary_dealer_accepted": "null"}
- `17:11:21` ✅ fiscaldata read
## TreasuryDirect last 60 days

- `17:11:22` status 200 rows 67 first [''] last ['']
- `17:11:22` keys accruedInterest,accruedInterestPerAmount,adjustedAccruedInterest,adjustedCurrentlyOutstanding,adjustedPrice,allottedAtHighDiscountMarginPercentage,allottedAtHighPercentageDecimals,allottedAtHighRatePercentage,allottedAtHighYieldPercentage,announcedAsCorpusCusip,announcedAsCusip,announcedAsOriginalDatedDate,announcedAsOriginalIssueDate,announcedAsReopening,announcedAsSecurityDescription,announcedAsSecurityType,announcementDate,approximateAmountRemainingForCompetitiveBids,averageDiscountMargin,averageInvestmentRate,averagePrice,averageRate,averageYield,bidToCoverRatio,callable,calledDate,cashManagementBill,competitiveAuctionCloseDate,competitiveAuctionCloseDateYear,competitiveAuctionCloseTime,competitiveBidDecimals,competitiveBidExpression,competitiveDiscountMarginBidIncrements,competitiveRateBidIncrements,competitiveYieldBidIncrements,corpusCusip,cpiBaseReferencePeriod,currentlyOutstanding,cusip,datedDate,datedDateDifferentFromIssueDate,daysIssueToMaturity,directBiddersCompetitiveParAwarded,directBiddersCompetitiveParRecognized,directBiddersNoncompetitiveParAwarded,directBiddersNoncompetitiveParRecognized,directParticipantBidsAccepted,directParticipantsInsideOfOfferingAmount,eligibleToCallDate,fimaCompetitiveBidsAccepted,fimaCompetitiveInsideOfOfferingAmount,fimaNoncompetitiveBidsAccepted,fimaNoncompetitiveInsideOfOfferingAmount,fimaNoncompetitiveParAwarded,fimaNoncompetitiveParRecognized,firstInterestPaymentLength,floatingRate,frequencyOfInterestPayments,grandTotalParAwarded,
- `17:11:22` ✅ treasurydirect read
## crisis engine log

- `17:11:23` INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `17:11:23` START RequestId: 56e276ae-9b6f-40fa-8baa-b53329fb563d Version: $LATEST
- `17:11:23` [auction-crisis] start 2026-12-16T19:50:31.120012+00:00
- `17:11:23` [auction-crisis] fetched 411 auction records
- `17:11:23` [auction-crisis] Fed funds rate: 4.14
- `17:11:23` [auction-crisis] v2: building expansion layers…
- `17:11:23` [auction-crisis] v2 elapsed: 6.69s
- `17:11:23` [auction-crisis] done: {'status': 'ok', 'elapsed_sec': 12.62, 'regime': 'UNAVAILABLE', 'composite_score': None, 'n_recent': 0, 'issuance_anomaly_pct': None, 'latest_auction_date': '2026-10-22', 'latest_cusip': '91282CRR4', 'hours_since_latest_auction': 1339.8, 'is_new_auction_this_run': False}
- `17:11:23` END RequestId: 56e276ae-9b6f-40fa-8baa-b53329fb563d
- `17:11:23` REPORT RequestId: 56e276ae-9b6f-40fa-8baa-b53329fb563d	Duration: 16671.85 ms	Billed Duration: 17246 ms	Memory Size: 1024 MB	Max Memory Used: 133 MB	Init Duration: 573.60 ms	
XRAY TraceId: 1-6b22eb86-04791e141b6255fc6df17da6	SegmentId: 4cea3f01239809a3	Sampled: true
- `17:11:23` ✅ log read
