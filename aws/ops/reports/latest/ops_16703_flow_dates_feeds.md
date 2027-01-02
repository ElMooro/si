- `00:59:43` ✅ justhodl-systematic-flows ran: {"ok": true, "dry_run": false, "as_of": "2026-12-23", "markets": 30, "spx_pos": 3.1, "spx_bn": 1.3, "vc_exposure_pct": 45.2, "rp_leverage": 1.73, "events": 18, "sizes": {"cache": 2023700, "doc": 103297, "history": 387252}, "signals": 0, "fund_check": {"DBMF": {"weeks": 397, "from": "2019-W20", "corr
- `00:59:50` ✅ justhodl-opex-calendar ran: {"statusCode": 200, "body": "{\"state\": \"POST_OPEX\", \"prev\": \"POST_OPEX\", \"intensity\": 0, \"next_opex\": \"2027-01-15\"}"}
**Status:** success  
**Duration:** 63.9s  
**Finished:** 2026-12-24T01:00:23+00:00  

## Data

| problems |
|---|
| 0 |

## Log
- `00:59:55` ✅ justhodl-tool-verdicts ran: {"headline": "20 tools are proven, 28 cut risk, 64 moved to reference and 24 were never tested.", "counts": {"edge": 20, "risk": 28, "weak": 8, "none": 56, "untested": 24}, "missing": ["wbclus", "wball", "wbarr"], "not_read": ["data/who-buys.json"], "changes": [{"date": "2026-12-24", "id": "rb_ind",
- `01:00:14` ✅ justhodl-decision-desk ran: {"as_of": "2026-12-22", "conclusion": "No tested call on stocks: Keep your usual stock weight. The market regime says risk off and the S&P 500 score leans down, but neither has beaten simply holding stocks since 2011. Favor Long bonds. Hold less Gold, Bitcoin. Backdrop: Disinflation with growth stea
- `01:00:23` ✅ justhodl-catalyst-calendar ran: {"statusCode": 200, "body": "{\"ok\": true, \"dry_run\": false, \"n_events\": 137, \"n_ahead\": 115, \"high_impact_next_7d\": 10, \"by_type\": {\"EARNINGS_ACTUAL\": 11, \"TAIWAN_SALES\": 3, \"GOV_CONTRACT\": 10, \"AUCTION\": 8, \"ECON\": 62, \"QUARTER_END\": 1, \"EARNINGS\": 37, \"OPEX\": 2, \"VIX_E
- `01:00:23` ✅ fund-flow page and quarter-end page give one size: {'date': '2026-12-31', 'kind': 'quarter', 'flow_bn': 136.0, 'stocks_pct': -3.3, 'bonds_pct': 3.14, 'through': '2026-12-23', 'usual_bn': 23.0}
- `01:00:23` 2026-12-23 bought put: [(7250.0, 1.0), (7300.0, 0.55), (7200.0, 0.46), (7245.0, 0.15), (7150.0, 0.07), (7290.0, 0.06), (7225.0, 0.03), (7265.0, 0.03), (7175.0, 0.03)]
- `01:00:23` 2026-12-23 sold put: [(6050.0, 1.0), (6100.0, 0.96), (6150.0, 0.62), (6110.0, 0.55), (6180.0, 0.12), (6070.0, 0.11), (6125.0, 0.08), (6170.0, 0.08), (6075.0, 0.06)]
- `01:00:23` 2026-12-23 sold call: [(8150.0, 1.0), (8160.0, 0.95), (8100.0, 0.9), (8180.0, 0.84), (8040.0, 0.84), (8000.0, 0.78), (8050.0, 0.77), (8190.0, 0.73), (8070.0, 0.61)]
- `01:00:23` 2026-12-17 bought put: [(7250.0, 1.0), (7300.0, 0.56), (7200.0, 0.38), (7245.0, 0.15), (7290.0, 0.06), (7150.0, 0.05), (7265.0, 0.03), (7190.0, 0.02), (7260.0, 0.02)]
- `01:00:23` 2026-12-17 sold put: [(6100.0, 1.0), (6150.0, 0.56), (6110.0, 0.48), (6050.0, 0.27), (6070.0, 0.07), (6125.0, 0.07), (6170.0, 0.07), (6075.0, 0.05), (6160.0, 0.04)]
- `01:00:23` 2026-12-17 sold call: [(8150.0, 1.0), (8160.0, 0.95), (8100.0, 0.9), (8180.0, 0.84), (8040.0, 0.84), (8050.0, 0.77), (8190.0, 0.73), (8070.0, 0.61), (8130.0, 0.6)]
- `01:00:23` ✅ tool verdicts: {"id": "mendgap", "name": "Month-end trade back between stocks and bonds", "family": "Timing", "href": "/flow-dates.html#s-pattern", "icon": null, "links": ["/flow-dates.html#s-pattern"], "kind": "tool", "does": "holds more stocks for a month's last five sessions after they lagged Treasuries, fewer after they led", "from": "data/flow-dates.json", "verdict": "edge", "said": "edge", "record": "After costs, 2011 on: 11.4% a year against 9.2% for a plain 60/40 mix (t 2.82), worst fall -18.8% against -20.9%; costs took 0.3% a year. Whole record t 2.54 (luck bar 3.0). Data: index levels, nothing left out.", "cmp": {"vs": "a plain 60/40 mix", "periods": ["1996-2010", "2011 on"], "early": [[8.2, -21.1], [7.2, -27.7]], "late": [[11.4, -18.8], [9.2, -20.9]]}, "basis": "engine", "as_of": "2026-12-23", "group": "proven", "strict": {"v": "after_costs", "label": "Holds after costs, not the full strict
- `01:00:23` ✅ final decisions read it: in": null, "test": null, "pull": 0.0, "rank": 9}, {"name": "Month-end trade back between stocks and bonds", "source": "Month-end trade back between stocks and bonds", "page": "/flow-dates.html", "kind": "context", "w": 0.0, "z": null, "lean": "flat", "read": "Stocks +1.1 points against Treasuries this month, read for 2026-12-31: too little for a push", "as_of": "2026-12-23", "grade": "B", "grade_text": "Holds up: carries weight and still pointed the right way after 2010", "ab
- `01:00:23` ✅ event calendar: [('2026-12-31', 'QUARTER_END'), ('2027-01-15', 'OPEX'), ('2027-01-20', 'VIX_EXPIRY'), ('2027-02-17', 'VIX_EXPIRY'), ('2027-02-19', 'OPEX')]
