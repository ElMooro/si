# 1. The run (in memory)

**Status:** failure  
**Duration:** 92.0s  
**Finished:** 2026-11-30T04:42:23+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7077_etf_universe_dry_run.py", line 173, in main
    say("%s %s (aum $%.0fm, 5d %.0fm = %s%%, 20d %sm): shares in millions %s; notes %s" % (bname, row["t"], (fd.get("aum") or 0) / 1e6, (fd.get("w5") or 0) / 1e6, fd.get("p5"),
TypeError: main.<locals>.say() takes 1 positional argument but 2 were given

```

## Log
- `04:42:21` profiles re-read: 5850 funds from 5892 files (27 s)
- `04:42:21` ETF Global daily files: 2026-10.json.gz, 2026-11.json.gz, 229339 rows, 5869 funds
- `04:42:21` funds read: 7345 ({'etfg': 5869, 'fmp': 1476}); newest day 2026-11-27
- `04:42:21` FMP holdings file: 4 parts, 1994386 rows of 6639 US funds (46 s)
- `04:42:21` issuers' own holdings in the ETF bank: 0 funds
- `04:42:21` holdings: {'FMP holdings file': 6639, 'none': 706}; 8099 securities held by at least one fund
- `04:42:21` result: {"ok": true, "dry_run": true, "as_of": "2026-11-27", "funds": 7345, "stocks": 8099, "sources": {"funds": {"etfg": 5869, "fmp": 1476}, "aum_usd": {"etfg": 15721188247973, "fmp": 2347517873010}, "holdings": {"FMP holdings file": 6639, "none": 706}, "funds_in_both_issuer_and_etf_global": 0, "splits_taken_out": 31, "days_set_aside": 78, "round_trips_netted": 82, "inputs": {"etf_global_files": ["2026-10.json.gz", "2026-11.json.gz"], "profiles_built_at": "2026-11-30T04:41:27+00:00", "profiles": 5850, "ledgers_updated_at": {"ishares": null, "ssga": null, "invesco": null, "proshares": null, "direxion": null, "fmp": null}, "fmp_profile_date": "2026-11-29"}}, "totals": {"funds": 7345, "current": 7224, "aum": 18068706120983, "w1": 13699546311, "w5": 66665245774, "w20": 216705709937, "in5": 1641, "out5": 1384}, "documents": 15448, "documents_changed": 15448, "bytes_changed": 61651351, "seconds": 89.8}
- `04:42:21` ✅ built in 90 s with 1339 MB at its peak: 7345 funds as of 2026-11-27, 8099 securities held by a fund
- `04:42:21` sources: {"funds": {"etfg": 5869, "fmp": 1476}, "aum_usd": {"etfg": 15721188247973, "fmp": 2347517873010}, "holdings": {"FMP holdings file": 6639, "none": 706}, "funds_in_both_issuer_and_etf_global": 0, "splits_taken_out": 31, "days_set_aside": 78, "round_trips_netted": 82, "inputs": {"etf_global_files": ["2026-10.json.gz", "2026-11.json.gz"], "profiles_built_at": "2026-11-30T04:41:27+00:00", "profiles": 5850, "ledgers_updated_at": {"ishares": null, "ssga": null, "invesco": null, "proshares": null, "direxion": null, "fmp": null}, "fmp_profile_date": "2026-11-29"}}
- `04:42:21` totals: {"funds": 7345, "current": 7224, "aum": 18068706120983, "w1": 13699546311, "w5": 66665245774, "w20": 216705709937, "in5": 1641, "out5": 1384}
- `04:42:21` in1: [('SOXX', 2566, 8.736, 1, 'etfg'), ('VOO', 1929, 1.396, 18, 'etfg'), ('SPY', 1828, 1.352, 2, 'etfg'), ('QQQ', 1078, 1.26, 4, 'etfg'), ('IVV', 576, -0.072, 3, 'etfg'), ('IEMG', 575, 0.412, 1, 'etfg'), ('VEU', 548, 0.971, 8, 'etfg'), ('SOXL', 487, 19.849, 4, 'etfg')]
- `04:42:21` out1: [('VCIT', -389, 0.368, -1, 'etfg'), ('SEQ', -356, -0.196, -2, 'etfg'), ('SOXS', -339, -17.283, -2, 'etfg'), ('IBIT', -328, -4.132, -8, 'etfg'), ('IAUM', -321, -4.952, -3, 'etfg'), ('BIL', -226, 1.727, -1, 'etfg'), ('SGOV', -216, 1.533, -1, 'etfg'), ('BHYB', -201, -6.559, -1, 'etfg')]
- `04:42:21` in5: [('VOO', 14423, 1.396, 18, 'etfg'), ('SPY', 10525, 1.352, 2, 'etfg'), ('QQQ', 5752, 1.26, 4, 'etfg'), ('SOXX', 3232, 8.736, 1, 'etfg'), ('SOXL', 2998, 19.849, 4, 'etfg'), ('QQQM', 2857, 2.687, 6, 'etfg'), ('IEF', 2317, 5.082, 5, 'etfg'), ('VTI', 2192, 0.331, 40, 'etfg')]
- `04:42:21` out5: [('CNEQ', -2442, -74.186, 1, 'etfg'), ('IBIT', -1902, -4.132, -8, 'etfg'), ('ALAI', -1591, -75.204, 2, 'etfg'), ('GLD', -1206, -0.994, 0, 'etfg'), ('IQMM', -850, -4.695, -4, 'etfg'), ('XLV', -831, -1.719, -3, 'etfg'), ('BNDX', -818, -0.956, -1, 'etfg'), ('BAI', -658, -5.727, 0, 'etfg')]
- `04:42:21` in20: [('VOO', 44093, 1.396, 18, 'etfg'), ('QQQ', 21180, 1.26, 4, 'etfg'), ('SPY', 10728, 1.352, 2, 'etfg'), ('IVV', 9787, -0.072, 3, 'etfg'), ('QQQM', 7066, 2.687, 6, 'etfg'), ('VTI', 7041, 0.331, 40, 'etfg'), ('SPYM', 6880, 0.675, 4, 'etfg'), ('SOXL', 6497, 19.849, 4, 'etfg')]
- `04:42:21` out20: [('SOXS', -5221, -17.283, -2, 'etfg'), ('IBIT', -5108, -4.132, -8, 'etfg'), ('GOVT', -4681, -0.508, -3, 'etfg'), ('XLE', -2083, -0.757, 4, 'etfg'), ('CNEQ', -1907, -74.186, 1, 'etfg'), ('DRAM', -1887, -5.114, -14, 'etfg'), ('ALAI', -1692, -75.204, 2, 'etfg'), ('SDY', -1602, -0.035, 0, 'etfg')]
- `04:42:21` in5_pct: [('ENHV', 687, 95.747, 0, 'etfg'), ('SVIX', 261, 58.772, 7, 'etfg'), ('EXUS', 45, 34.578, 0, 'etfg'), ('AGGM', 50, 27.645, 0, 'etfg'), ('FXN', 316, 26.842, 0, 'etfg'), ('KRE', 960, 23.621, 1, 'etfg'), ('XRT', 229, 23.468, 4, 'etfg'), ('SNXX', 108, 22.246, 2, 'etfg')]
- `04:42:21` out5_pct: [('ALAI', -1591, -75.204, 2, 'etfg'), ('CNEQ', -2442, -74.186, 1, 'etfg'), ('ATFV', -441, -71.14, 0, 'etfg'), ('ISVL', -194, -62.538, 0, 'etfg'), ('VXX', -164, -37.014, 0, 'etfg'), ('GCOR', -282, -33.139, 0, 'etfg'), ('CRAK', -132, -32.357, 0, 'etfg'), ('UVIX', -43, -27.817, 0, 'etfg')]
- `04:42:21` runs_in: [('VEA', 426, 0.195, 40, 'etfg'), ('VTI', 2192, 0.331, 40, 'etfg'), ('VWO', 150, 0.135, 40, 'etfg'), ('VXUS', 550, 0.356, 40, 'etfg'), ('FQAL', 250, 12.378, 29, 'etfg'), ('IUSG', 247, 0.792, 21, 'etfg'), ('VOO', 14423, 1.396, 18, 'etfg'), ('BLCR', 73, 0.751, 15, 'etfg')]
- `04:42:21` runs_out: [('AKRE', -36, -0.747, -19, 'etfg'), ('PPA', -39, -0.543, -19, 'etfg'), ('SCO', -105, -11.927, -18, 'etfg'), ('DRAM', -636, -5.114, -14, 'etfg'), ('BSCQ', -267, -10.406, -8, 'etfg'), ('ETHA', -316, -7.032, -8, 'etfg'), ('HGER', -230, -5.515, -8, 'etfg'), ('IBIT', -1902, -4.132, -8, 'etfg')]
- `04:42:21` asset classes: [('Equity', 4149, 12461, 15330, 59519, 189213), ('Fixed Income', 1081, 2773, -454, 12462, 36948), ('Not classified', 1420, 2298, 0, 0, 0), ('Commodities', 99, 273, -427, -2643, -2912), ('Currency', 162, 92, -532, -2903, -8325), ('Real Estate', 43, 90, -178, -71, 1376), ('Multi Asset', 270, 83, -40, 301, 405)]
- `04:42:21` categories: [('Equity / Size and Style', 1526, 6825, 40101), ('Equity / Broad Equity', 496, 3263, 11999), ('Not classified', 1420, 2298, 0), ('Equity / Strategy', 1642, 1255, -50), ('Equity / Sector', 478, 1115, 7348), ('Fixed Income / Broad Debt', 323, 1041, 1097), ('Fixed Income / U.S. Government', 203, 834, 8847), ('Fixed Income / Corporate', 289, 558, 677), ('Fixed Income / Municipals', 179, 266, 2051), ('Commodities / Precious Metals', 34, 239, -1601), ('Real Estate / Sector', 43, 90, -71), ('Currency / Alternative Currency', 129, 87, -2877), ('Multi Asset / Asset Allocation', 112, 35, 315), ('Fixed Income / Sovereign', 17, 33, -276), ('Multi Asset / Strategy', 102, 29, -46), ('Fixed Income / Strategy', 35, 26, -51)]
- `04:42:21` issuers: [('iShares', 588, 4551, 12028), ('Vanguard', 118, 4546, 24498), ('SSgA', 210, 2185, 14863), ('Other', 816, 2113, 0), ('Invesco', 359, 978, 8768), ('Charles Schwab', 35, 617, 1921), ('JPMorgan', 99, 360, 629), ('First Trust', 365, 283, 625), ('Fidelity', 91, 188, 529), ('Dimensional Fund Advisors', 32, 186, 187), ('Capital Group', 25, 163, 1181), ('American Century Investments', 52, 161, 1426), ('Van Eck', 108, 145, 428), ('ProShares', 181, 104, -245)]
- `04:42:21` leverage: [('Unleveraged', 6197, 17842, 62994), ('Leveraged and inverse', 1027, 226, 3671)]; management: [('Passive', 2312, 13660, 65973), ('Not classified', 1418, 2298, 0), ('Active', 3494, 2110, 692)]
- `04:42:21` look-through bought: [('AAPL', 3969, 832, 15.19), ('NVDA', 3282, 932, 15.51), ('MSFT', 2665, 931, 15.49), ('AMZN', 1621, 834, 12.7), ('AVGO', 1460, 819, 16.67), ('GOOGL', 1157, 777, 7.02), ('MU', 1024, 745, 19.22), ('AMD', 1007, 714, 19.32), ('META', 941, 805, 13.69), ('TSLA', 835, 598, 10.94)]
- `04:42:21` look-through sold: [('AGPXX', -308, 281, 13.61), ('TLN', -175, 190, 20.87), ('NBIS', -91, 202, 7.54), ('ANT', -63, 126, 0.26), ('NTRA', -62, 253, 12.72), ('SNOW', -54, 356, 11.88), ('SE', -54, 149, 2.02), ('QXO', -51, 116, 10.33), ('FIGR', -49, 100, 10.78), ('HEI-A', -46, 117, 5.38)]
- `04:42:21` most owned by funds: [('SIRI', 59.25, 189), ('PLUS', 50.58, 145), ('DMC', 48.22, 80), ('OFG', 45.13, 145), ('VMRK', 45.0, 198), ('DXC', 44.97, 147), ('ATEN', 43.43, 146), ('WKC', 42.5, 140), ('FUL', 42.22, 144), ('TENB', 41.34, 168)]
# 2. Window sums against ETF Global's rows, summed here

- `04:42:23` ✅ 16959 window sums of funds read from ETF Global equal the sums taken here: 16959 of 16959; 154 funds with a split taken out or a day set aside are not compared
- `04:42:23` splits taken out and days set aside (191): [('ALAI', '2026-11-20', '26.2 million shares created from 2026-11-05 and redeemed again by 2026-11-20 (a heartbeat trade): only what stayed is counted'), ('ATFV', '2026-11-20', '5.1 million shares created from 2026-11-06 and redeemed again by 2026-11-20 (a heartbeat trade): only what stayed is counted'), ('CNEQ', '2026-11-20', '75.6 million shares created from 2026-11-05 and redeemed again by 2026-11-20 (a heartbeat trade): only what stayed is counted'), ('GIGL', '2026-11-20', "a flow of 147% of the fund's assets in one day: set aside"), ('JOET', '2026-11-20', '1.5 million shares created from 2026-11-09 and redeemed again by 2026-11-20 (a heartbeat trade): only what stayed is counted'), ('KDEC', '2026-11-20', '2.4 million shares created from 2026-11-09 and redeemed again by 2026-11-20 (a heartbeat trade): only what stayed is counted'), ('NDEC', '2026-11-20', '2.0 million shares created from 2026-11-09 and redeemed again by 2026-11-20 (a heartbeat trade): only what stayed is counted'), ('REGS', '2026-11-20', "a flow of 119% of the fund's assets in one day: set aside"), ('SPXN', '2026-11-20', "a flow of 153% of the fund's assets in one day: set aside"), ('WINN', '2026-11-20', '12.3 million shares created from 2026-11-09 and redeemed again by 2026-11-20 (a heartbeat trade): only what stayed is counted'), ('AMDD', '2026-11-23', "a flow of 107% of the fund's assets in one day: set aside"), ('ARKQ', '2026-11-23', '24.4 million shares created from 2026-11-10 and redeemed again by 2026-11-23 (a heartbeat trade): only what stayed is counted'), ('CNEQ', '2026-11-23', "a flow of 66% of the fund's assets in one day: set aside"), ('DNOV', '2026-11-23', "a flow of 85% of the fund's assets in one day: set aside"), ('FHDG', '2026-11-23', "a flow of 103% of the fund's assets in one day: set aside"), ('FNOV', '2026-11-23', "a flow of 76% of th
- `04:42:23` funds read from the issuers' own figures: 0 (they appear once the ETF bank has two days on file)
- `04:42:23` SPY: aum $778.6bn, 1d 1828, 5d 10525, 20d 10728 ($m), run 2, as of 2026-11-27, source etfg, holdings 505
- `04:42:23` IVV: aum $847.9bn, 1d 576, 5d -612, 20d 9787 ($m), run 3, as of 2026-11-27, source etfg, holdings 508
- `04:42:23` QQQ: aum $456.4bn, 1d 1078, 5d 5752, 20d 21180 ($m), run 4, as of 2026-11-27, source etfg, holdings 106
- `04:42:23` VOO: aum $1033.4bn, 1d 1929, 5d 14423, 20d 44093 ($m), run 18, as of 2026-11-25, source etfg, holdings 517
- `04:42:23` TLT: aum $49.0bn, 1d -123, 5d 604, 20d 1701 ($m), run -1, as of 2026-11-27, source etfg, holdings 49
- `04:42:23` IBIT: aum $44.1bn, 1d -328, 5d -1902, 20d -5108 ($m), run -8, as of 2026-11-27, source etfg, holdings 2
- `04:42:23` SOXL: aum $15.1bn, 1d 487, 5d 2998, 20d 6497 ($m), run 4, as of 2026-11-27, source etfg, holdings 44
- `04:42:23` ARKK: aum $5.5bn, 1d -61, 5d 276, 20d 244 ($m), run -1, as of 2026-11-25, source etfg, holdings 44
- `04:42:23` JEPI: aum $46.0bn, 1d -8, 5d -40, 20d 551 ($m), run -1, as of 2026-11-27, source etfg, holdings 135
# 3. The classes add up

- `04:42:23` ✅ aum by asset class sums to the whole: 18068706120983 against 18068706120983
- `04:42:23` ✅ w1 by asset class sums to the whole: 13699546311 against 13699546311
- `04:42:23` ✅ w5 by asset class sums to the whole: 66665245774 against 66665245774
- `04:42:23` ✅ w20 by asset class sums to the whole: 216705709937 against 216705709937
- `04:42:23` ✅ each current fund is in one asset class: 7224 of 7224
- `04:42:23` current 7224 of 7345 funds; not current by source: {'etfg': 121}
# 4. Holdings

- `04:42:23` ✅ of 1847 unleveraged funds with 20 to 100 holdings, the weights add to between 90 and 110 on 95.0% (median 100.0)
- `04:42:23` ✅ AAPL: 832 funds hold it (15.19% of its shares, $773.4bn); its largest holders each list it: [('VOO', 7.69484), ('VTI', 6.90493), ('IVV', 8.31), ('SPY', 8.365674), ('VUG', 13.68797), ('QQQ', 9.18488)]
- `04:42:23` ✅ NVDA: 932 funds hold it (15.51% of its shares, $657.8bn); its largest holders each list it: [('VOO', 7.57659), ('VTI', 6.43214), ('IVV', 5.78), ('VUG', 12.78244), ('SPY', 5.824482), ('VGT', 16.92072)]
- `04:42:23` ✅ TSLA: 598 funds hold it (10.94% of its shares, $170.6bn); its largest holders each list it: [('VOO', 1.72386), ('VTI', 1.54801), ('QQQ', 3.534518), ('IVV', 1.79), ('SPY', 1.727134), ('VUG', 3.16319)]
