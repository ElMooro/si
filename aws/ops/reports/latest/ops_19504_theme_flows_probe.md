- `17:26:22` theme funds 123, with a document 123
- `17:26:22` readings: w1 123, w5 123, w20 108, w60 53, w126 53, w252 53
**Status:** failure  
**Duration:** 4.3s  
**Finished:** 2026-12-30T17:26:26+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19504_theme_flows_probe.py", line 60, in <module>
    r.log("stocks %d with a document %d; non-zero by window %s" % (len(names), sum(1 for d in S.values() if d), [sum(1 for d in S.values() if d and d["flows_usd"][i]) for i in range(6)]))
                                                                                                                 ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19504_theme_flows_probe.py", line 60, in <genexpr>
    r.log("stocks %d with a document %d; non-zero by window %s" % (len(names), sum(1 for d in S.values() if d), [sum(1 for d in S.values() if d and d["flows_usd"][i]) for i in range(6)]))
                                                                                                                                                    ~^^^^^^^^^^^^^
KeyError: 'flows_usd'

```

## Log
- `17:26:22` source: {'copy': 57, 'etfg': 13, 'issuer': 53}; as_of: [('2026-12-29', 109), ('2026-12-09', 13), ('2026-12-28', 1)]; days: [14, 16, 21, 21, 21, 49, 419, 419, 419, 419, 419]
- `17:26:22` daily rows kept per fund: [14, 16, 21, 21, 21, 49, 130, 130, 130, 130, 130]; first day: [('2026-06', 51), ('2026-11', 40), ('2026-12', 17), ('2026-10', 13), ('2026-08', 2)]
- `17:26:22` no 1-year sum: [('AIQ', 'copy', 21), ('AIRR', 'copy', 21), ('ARKF', 'etfg', 49), ('ARKG', 'etfg', 48), ('ARKK', 'etfg', 48), ('ARKQ', 'etfg', 49), ('ARKW', 'etfg', 48), ('ARKX', 'etfg', 49), ('AWAY', 'copy', 15), ('BATT', 'copy', 15), ('BITQ', 'copy', 20), ('BLOK', 'copy', 15), ('BOAT', 'copy', 19), ('BOTZ', 'copy', 21), ('BUG', 'copy', 21), ('CHAT', 'copy', 21), ('CIBR', 'copy', 21), ('CLOU', 'copy', 21), ('COPX', 'copy', 21), ('CPER', 'etfg', 49), ('DRIV', 'copy', 21), ('DRNZ', 'copy', 19), ('DTCR', 'copy', 21), ('EPI', 'etfg', 49), ('ESPO', 'copy', 21), ('FBTC', 'etfg', 49), ('FCG', 'copy', 21), ('FDN', 'copy', 21), ('FINX', 'copy', 21), ('FIW', 'copy', 21), ('GBTC', 'copy', 21), ('GDX', 'copy', 21), ('GDXJ', 'copy', 21), ('GNOM', 'copy', 21), ('GRID', 'copy', 21), ('HACK', 'copy', 15), ('HERO', 'copy', 21), ('HYDR', 'copy', 21), ('IPAY', 'copy', 15), ('JEDI', 'copy', 16)]
- `17:26:22` SPY: {'as_of': '2026-12-29', 'src': 'issuer', 'aum': 787856280002, 'w1': 1328791673, 'w5': -6344269518, 'w20': 1460312337, 'w60': 8951727514, 'w126': 19667416326, 'w252': 29302356063} last rows [['2026-12-24', 1775632306, 1068032116, 739.846794, 'issuer'], ['2026-12-28', 296666229, 1068433727, 738.69, 'issuer'], ['2026-12-29', 1328791673, 1070238783, 736.15, 'issuer']]
- `17:26:22` SMH: {'as_of': '2026-12-29', 'src': 'copy', 'aum': 57634111051, 'w1': 221957557, 'w5': -612567841, 'w20': -2234746256, 'w60': None, 'w126': None, 'w252': None} last rows [['2026-12-24', -740246668, 129892375, 448.53, 'copy'], ['2026-12-28', -293672841, 129242613, 451.97, 'copy'], ['2026-12-29', 221957557, 129742270, 444.22, 'copy']]
- `17:26:22` XBI: {'as_of': '2026-12-29', 'src': 'issuer', 'aum': 10521390000, 'w1': -54489160, 'w5': 133704050, 'w20': 35562867, 'w60': 454525113, 'w126': 132868557, 'w252': 269409817} last rows [['2026-12-24', -290732402, 68675000, 157.15265, 'issuer'], ['2026-12-28', -50408000, 68350541, 155.36, 'issuer'], ['2026-12-29', -54489160, 67998384, 154.73, 'issuer']]
- `17:26:22` IBIT: {'as_of': '2026-12-29', 'src': 'issuer', 'aum': 33718201331, 'w1': 76927773, 'w5': 176669156, 'w20': -1745901110, 'w60': -5767039380, 'w126': -639903159, 'w252': -2316888210} last rows [['2026-12-24', 60176908, 1237000000, 27.35314, 'issuer'], ['2026-12-28', 136413764, 1241960000, 27.502775, 'issuer'], ['2026-12-29', 76927773, 1244800000, 27.087244, 'issuer']]
- `17:26:22` GLD: {'as_of': '2026-12-29', 'src': 'issuer', 'aum': 118938270001, 'w1': -97102999, 'w5': -262256942, 'w20': 405744656, 'w60': -2343285730, 'w126': 4880703116, 'w252': -4140615150} last rows [['2026-12-24', 0, 363900000, 333.705827, 'issuer'], ['2026-12-28', -66738240, 363700000, 333.691199, 'issuer'], ['2026-12-29', -97102999, 363403312, 327.29, 'issuer']]
- `17:26:22` XRT: {'as_of': '2026-12-29', 'src': 'issuer', 'aum': 565180000, 'w1': 8476292, 'w5': -241992384, 'w20': -232705586, 'w60': 230928605, 'w126': 210445794, 'w252': -60013066} last rows [['2026-12-24', -165539618, 6650226, 84.892112, 'issuer'], ['2026-12-28', -8505462, 6550226, 85.054616, 'issuer'], ['2026-12-29', 8476292, 6649959, 84.99, 'issuer']]
- `17:26:23` whole universe: 6071 funds; share of assets with a reading {'w1': 100, 'w5': 100, 'w20': 87, 'w60': 72}
- `17:26:24` the 600 largest: share of assets with a reading {'w1': 100, 'w5': 100, 'w20': 89, 'w60': 76, 'w126': 76, 'w252': 75}; sources by assets {'issuer': 76, 'copy': 24, 'etfg': 0, 'fmp': 0}
