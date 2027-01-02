# 7282 - the switch: the symbol directory stays in auto, 2026-12-07T02:29:55+00:00 (APPLY)

**Status:** success  
**Duration:** 0.5s  
**Finished:** 2026-12-07T02:29:55+00:00  

## Log
- `02:29:55` the switch before: massive=first | except ['justhodl-daily-report-v3'] | modes {'justhodl-breadth-thrust': 'off', 'justhodl-ma200-reclaim': 'off', 'justhodl-supply-chain-graph': 'off', 'justhodl-crypto-ma200': 'off', 'justhodl-corporate-actions': 'off', 'justhodl-deal-scanner': 'off', 'justhodl-factor-risk': 'off', 'justhodl-liquidity-profile': 'off'} | set_by ops_7272_massive_off_first_group at 2026-12-07T00:20:24+00:00
- `02:29:55` ✅ the switch is one this op knows: a mode for the fleet and a list of engines left in auto
- `02:29:55` ✅ the directory has no mode of its own in the switch
- `02:29:55` the stand-in decides - before: {"justhodl-symdir": "first", "justhodl-daily-report-v3": "auto", "justhodl-crypto-ma200": "off", "justhodl-corporate-actions": "off", "justhodl-risk-regime": "first", "justhodl-leaders": "first", "justhodl-bottom": "first"}
- `02:29:55` the stand-in decides - after:  {"justhodl-symdir": "auto", "justhodl-daily-report-v3": "auto", "justhodl-crypto-ma200": "off", "justhodl-corporate-actions": "off", "justhodl-risk-regime": "first", "justhodl-leaders": "first", "justhodl-bottom": "first"}
- `02:29:55` ✅ the directory is in auto; no other engine's mode changes
- `02:29:55` ✅ the switch reads back as written: except ['justhodl-daily-report-v3', 'justhodl-symdir']; the off group and its start time unchanged
