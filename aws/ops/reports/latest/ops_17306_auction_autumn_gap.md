
**Status:** failure  
**Duration:** 0.4s  
**Finished:** 2026-12-24T15:37:35+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17306_auction_autumn_gap.py", line 38, in main
    r.log("%s: TreasuryDirect gives %d, %s to %s" % (a, len(got), min(q["auctionDate"][:10] for q in got), max(q["auctionDate"][:10] for q in got)))
                                                                  ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17306_auction_autumn_gap.py", line 38, in <genexpr>
    r.log("%s: TreasuryDirect gives %d, %s to %s" % (a, len(got), min(q["auctionDate"][:10] for q in got), max(q["auctionDate"][:10] for q in got)))
                                                                      ~^^^^^^^^^^^^^^^
KeyError: 'auctionDate'

```

## Log

