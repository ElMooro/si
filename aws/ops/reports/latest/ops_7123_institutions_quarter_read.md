# 7123 - the 13F quarter on the site: 2026-09-30 against 2026-06-30 (version 1.2.0, written 2026-11-30T23:22:06+00:00)

**Status:** failure  
**Duration:** 0.3s  
**Finished:** 2026-11-30T23:55:16+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7123_institutions_quarter_read.py", line 46, in main
    sec = sorted((d.get("sectors") or {}).values(), key=lambda g: -(g.get("net") or 0))
                 ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
AttributeError: 'list' object has no attribute 'values'

```

## Log
- `23:55:16` managers 8875 (8502 in both quarters); held $74.21tn; bought $5.37tn, sold $4.95tn, net +$427.1bn; stocks net +$235.8bn, ETFs net +$215.6bn; new listings $108bn, gone $183bn
- `23:55:16` bought       [('MSFT', '+$44.8bn', '6350 holders'), ('INTC', '+$35.3bn', '3607 holders'), ('SPCX', '+$29.0bn', '2761 holders'), ('META', '+$26.2bn', '5278 holders'), ('NVDA', '+$21.0bn', '6029 holders'), ('VMRK', '+$20.5bn', '922 holders'), ('TSLA', '+$17.8bn', '4216 holders'), ('AMZN', '+$16.3bn', '6186 holders'), ('PLTR', '+$9.9bn', '3246 holders'), ('ORCL', '+$8.7bn', '3469 holders')]
- `23:55:16` sold         [('BRK-A', '-$7.0bn', '1390 holders'), ('CRM', '-$7.0bn', '2703 holders'), ('NFLX', '-$6.6bn', '3358 holders'), ('GEV', '-$6.0bn', '3329 holders'), ('WDAY', '-$5.4bn', '1014 holders'), ('EBAY', '-$5.2bn', '1303 holders'), ('KLAC', '-$4.3bn', '2310 holders'), ('HCA', '-$4.0bn', '1366 holders'), ('AAPL', '-$3.7bn', '6159 holders'), ('DELL', '-$3.6bn', '2376 holders')]
- `23:55:16` etfs_bought  [('SPYM', '+$10.0bn', '1807 holders'), ('IUSB', '+$8.8bn', '877 holders'), ('VOO', '+$8.7bn', '4106 holders'), ('EFV', '+$7.2bn', '1300 holders'), ('TLT', '+$6.6bn', '1045 holders'), ('ACWX', '+$6.5bn', '887 holders'), ('VTEB', '+$5.9bn', '1419 holders'), ('CORO', '+$5.8bn', '499 holders'), ('IJH', '+$5.7bn', '2730 holders'), ('MUB', '+$5.4bn', '1647 holders')]
- `23:55:16` etfs_sold    [('IVV', '-$42.8bn', '4159 holders'), ('EEM', '-$35.8bn', '1655 holders'), ('SPY', '-$23.1bn', '4660 holders'), ('MTUM', '-$7.1bn', '1171 holders'), ('MBB', '-$4.2bn', '942 holders'), ('IEF', '-$3.7bn', '1106 holders'), ('IGV', '-$2.4bn', '939 holders'), ('VTV', '-$2.3bn', '2840 holders'), ('SCZ', '-$2.0bn', '782 holders'), ('VGT', '-$1.5bn', '2236 holders')]
- `23:55:16` holders_up   [('SPCX', 990), ('MBGL', 765), ('PLTR', 371), ('MPC', 298), ('CRWD', 290), ('PSX', 289), ('MRNA', 268), ('VLO', 223)]
- `23:55:16` holders_down [('GLW', -319), ('DBRG', -249), ('IBM', -247), ('AMAT', -222), ('MCD', -209), ('APP', -203), ('KLAC', -197), ('CAT', -192)]
- `23:55:16` new_listings [('SKHY', '$35.0bn'), ('DUHP', '$9.6bn'), ('BSP', '$6.2bn'), ('DFSV', '$5.5bn'), ('JMKE', '$4.1bn'), ('CSQR', '$2.6bn'), ('DCOR', '$2.0bn'), ('MFP', '$1.9bn')]
- `23:55:16` gone         [('EA', '$0.0bn'), ('AVB', '$0.0bn'), ('WBS', '$0.0bn'), ('GTLS', '$0.0bn'), ('BLD', '$0.0bn'), ('NUVL', '$0.0bn'), ('CRNX', '$0.0bn'), ('JHG', '$0.0bn')]
