- `04:27:11` code in place justhodl-pick-models (1381334 bytes, 2026-12-24T04:27:06.000+0000)
- `04:30:07` pick-models: {"engine": "justhodl-pick-models", "version": "1.3.0", "at": "2026-12-24T04:27:53+00:00", "as_of": "2026-12-23", "month_end": "2026-11-30", "counts": {"edge": 7, "risk": 6, "none": 12}, "stocks": 501, "sym_written": 497, "bytes": {"monthly": 37053, "doc": 26464, "record": 80303, "stocks": 70496}, "elapsed_seconds": 175.5, "ok": true} (176 s)
**Status:** success  
**Duration:** 187.6s  
**Finished:** 2026-12-24T04:30:12+00:00  

## Log
- `04:30:07` SOURCE {"source": "sharadar", "survivor": "free", "text": "Tested on S&P 500 members as they were each month, companies that later left included, with statements as first reported (Sharadar, Khalid's subscription), from 1997."}
- `04:30:07` COVERAGE [["1997", 493, 500], ["1998", 495, 500], ["1999", 496, 500], ["2000", 497, 500], ["2001", 499, 500], ["2002", 499, 500], ["2003", 498, 500], ["2004", 499, 500], ["2005", 498, 500], ["2006", 499, 500], ["2007", 499, 500], ["2008", 499, 500], ["2009", 499, 500], ["2010", 499, 500], ["2011", 498, 500], ["2012", 498, 500], ["2013", 498, 500], ["2014", 500, 502], ["2015", 503, 505], ["2016", 503, 505], ["2017", 503, 505], ["2018", 503, 505], ["2019", 503, 505], ["2020", 503, 505], ["2021", 503, 505], ["2022", 503, 505], ["2023", 501, 503], ["2024", 502, 504], ["2025", 501, 503], ["2026", 501, 503]]
- `04:30:07` PM resmom    old ('none', 'fails', False, 0.1403, 0.1212, 0.81, 0.92) | new ('none', 'fails', False, 0.139, 0.1205, 0.78, 0.66)
- `04:30:07` PM high52    old ('risk', 'fails', True, 0.1318, 0.1215, -0.02, -1.48) | new ('risk', 'fails', True, 0.1321, 0.1211, 0.02, -0.73)
- `04:30:07` PM athdeep   old ('none', 'fails', False, 0.0904, 0.1216, -0.51, 1.27) | new ('none', 'fails', False, 0.0874, 0.1208, -0.57, 0.19)
- `04:30:07` PM indmom    old ('none', 'fails', False, 0.1311, 0.1231, 0.19, -0.06) | new ('risk', 'fails', False, 0.1438, 0.1212, 0.82, 0.89)
- `04:30:07` PM lowbeta   old ('risk', 'fails', True, 0.1106, 0.1212, -0.66, -2.2) | new ('risk', 'fails', True, 0.1098, 0.1205, -0.67, -1.38)
- `04:30:07` PM nsi       old ('none', 'after_costs', False, 0.1451, 0.1223, 2.12, 1.91) | new ('edge', 'after_costs', False, 0.1517, 0.1242, 2.47, 2.71)
- `04:30:07` PM agr       old ('none', 'fails', False, 0.1327, 0.1223, 0.98, 1.62) | new ('edge', 'weak', False, 0.1333, 0.1211, 1.12, 1.81)
- `04:30:07` PM magic     old ('none', 'fails', False, 0.1208, 0.1234, -0.23, 0.51) | new ('none', 'fails', False, 0.105, 0.1231, -1.02, -0.08)
- `04:30:07` PM qmj       old ('none', 'fails', False, 0.1342, 0.1221, 0.59, 0.05) | new ('none', 'fails', False, 0.1365, 0.1206, 0.83, 0.91)
- `04:30:07` PM lowcorr   old ('risk', 'fails', True, 0.1076, 0.1212, -0.91, -1.22) | new ('risk', 'fails', True, 0.108, 0.1205, -0.87, -1.86)
- `04:30:07` PM lowdbeta  old ('none', 'fails', False, 0.1102, 0.1212, -0.93, -1.85) | new ('none', 'fails', False, 0.1105, 0.1205, -0.88, -1.57)
- `04:30:07` PM lowivol   old ('none', 'fails', False, 0.1279, 0.1212, 0.15, -1.57) | new ('none', 'fails', False, 0.1282, 0.1205, 0.2, -0.14)
- `04:30:07` PM season    old ('edge', 'fails', False, 0.1258, 0.123, -0.26, 0.93) | new ('edge', 'fails', False, 0.122, 0.1213, -0.43, 0.02)
- `04:30:07` PM annprem   old ('edge', 'fails', False, 0.1348, 0.1228, 0.25, 1.43) | new ('edge', 'fails', False, 0.1359, 0.1244, 0.21, 1.14)
- `04:30:07` PM gpa       old ('none', 'fails', False, 0.1276, 0.1242, 0.26, 0.21) | new ('none', 'fails', False, 0.1225, 0.123, 0.0, 0.57)
- `04:30:07` PM strev     old ('none', 'fails', False, 0.117, 0.1216, -0.26, 0.67) | new ('none', 'fails', False, 0.1171, 0.1212, -0.21, -0.64)
- `04:30:07` PM vmq       old ('edge', 'weak', False, 0.141, 0.1222, 1.42, 2.02) | new ('edge', 'fails', False, 0.1326, 0.1213, 0.85, 3.2)
- `04:30:07` PM def       old ('risk', 'fails', True, 0.1272, 0.1217, -0.09, -0.85) | new ('risk', 'fails', True, 0.1257, 0.1206, -0.1, -0.06)
- `04:30:07` PM sector    old ('none', 'fails', False, 0.1276, 0.1282, -0.11, 0.1) | new ('none', 'fails', False, 0.1276, 0.1282, -0.11, 0.1)
- `04:30:07` PM gem       old ('none', None, None, 0.0816, 0.1357, None, None) | new ('none', None, None, 0.0816, 0.1357, None, None)
- `04:30:07` PM country   old ('none', 'fails', False, 0.0655, 0.0732, -0.74, 0.26) | new ('none', 'fails', False, 0.0655, 0.0732, -0.74, 0.26)
- `04:30:07` PM com_val   old ('risk', 'after_costs', True, 0.1238, 0.0401, 2.92, 2.97) | new ('risk', 'after_costs', True, 0.1238, 0.0401, 2.92, 2.97)
- `04:30:07` PM com_mom   old ('none', 'fails', False, -0.0163, 0.0405, -1.43, -0.87) | new ('none', 'fails', False, -0.0163, 0.0405, -1.43, -0.87)
- `04:30:07` PM bond      old ('edge', 'weak', False, 0.0209, 0.0103, 1.82, 1.96) | new ('edge', 'weak', False, 0.0209, 0.0103, 1.82, 1.96)
- `04:30:07` PM bond_mom  old ('edge', 'pass', False, 0.0237, 0.0103, 2.97, 3.61) | new ('edge', 'pass', False, 0.0237, 0.0103, 2.97, 3.61)
- `04:30:10` justhodl-proven-mix: {"statusCode": 200, "body": "{\"ok\": true, \"months\": 334, \"best_late\": \"balanced\", \"seconds\": 1.9}"}
- `04:30:12` justhodl-tool-verdicts: {"headline": "20 tools are proven, 30 cut risk, 64 moved to reference and 21 were never tested.", "counts": {"edge": 20, "risk": 30, "weak": 9, "none": 55, "untested": 21}, "missing": ["ddwarn", "pm_dd", "pm_lowvol"], "not_read": [], "changes": [{"date": "2026-12-24", "id": "pm_nsi", "name": "Picking model: Net share issuance", "from": "none", "to": "edge"}, {"date": "2026-12-24", "id": "wbarr", "
- `04:30:12` MIX index       old [{"ann": 0.0793, "vol": 0.0959, "worst": -0.1773, "ratio": 0.827, "months": 190}, null, null] | new [{"ann": 0.0788, "vol": 0.0961, "worst": -0.1772, "ratio": 0.819, "months": 190}, null, null]
- `04:30:12` MIX proven6040  old [{"ann": 0.0944, "vol": 0.0999, "worst": -0.194, "ratio": 0.945, "months": 190}, "after_costs", null] | new [{"ann": 0.0896, "vol": 0.101, "worst": -0.1871, "ratio": 0.887, "months": 190}, "weak", null]
- `04:30:12` MIX three       old [{"ann": 0.0856, "vol": 0.0825, "worst": -0.1687, "ratio": 1.037, "months": 190}, "fails", null] | new [{"ann": 0.0816, "vol": 0.0832, "worst": -0.1628, "ratio": 0.98, "months": 190}, "fails", null]
- `04:30:12` MIX balanced    old [{"ann": 0.0398, "vol": 0.0377, "worst": -0.0828, "ratio": 1.056, "months": 190}, "fails", null] | new [{"ann": 0.0386, "vol": 0.0379, "worst": -0.0884, "ratio": 1.018, "months": 190}, "fails", null]
- `04:30:12` MIX credit      old [{"ann": 0.0602, "vol": 0.0591, "worst": -0.0855, "ratio": 1.019, "months": 190}, "fails", null] | new [{"ann": 0.0578, "vol": 0.0594, "worst": -0.09, "ratio": 0.973, "months": 190}, "fails", null]
- `04:30:12` TV rows [{"id": "pm_bond_mom", "name": "Picking model: Government bonds: momentum", "family": "Picks", "href": "/pick-models.html#s-bond", "icon": null, "links": ["/pick-models.html#s-bond"], "kind": "tool", "does": "ranks its group and holds the best", "from": "data/pick-models.json", "verdict": "edge", "said": "edge", "record": "Picks from 18 government bond markets. 2011-2026: 2.4% a year against 1.0% just holding, worst fall -23% against -24%; 1996-2010: 3.5% a year against 2.4% just holding, worst fall -11% against -11%.", "cmp": {"vs": "all of 18 government bond markets held", "periods": ["1996-2010", "2011-2026"], "early": [[3.5, -11.2], [2.4, -10.9]], "late": [[2.4, -22.6], [1.0, -23.6]]}, "basis": "engine", "as_of": "2026-12-23", "group": "proven", "strict": {"v": "pass", "label": "Passes the strict test", "words": "After costs, 2011 on: 2.3% a year against 1.0% for the field (t 2.97), worst fall -23.2% against -23.6%; costs took 0.1% a year. Whole record t 3.61 (luck bar 3.0). Data: names and prices as they were at the time.", "survivor": "free", "from": "picking models", "late_t": 2.97, "whole_t": 3.61, "net_ann": 0.0227, "base_ann": 0.0103, "cost_ann": 0.0011, "turnover_m": 0.1484, "net_worst": -0.2315, "base_worst": -0.2362}}, {"id": "pm_nsi", "name": "Picking model: Net share issuance", "family": "Picks", "href": "/pick-models.html#s-score", "icon": null, "links": ["/pick-models.html#s-score"], "kind": "tool", "does": "ranks its group and holds the best", "from": "data/
- `04:30:12` ✅ honest records published
