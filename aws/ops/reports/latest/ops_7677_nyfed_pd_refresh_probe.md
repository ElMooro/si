# ops 7677 - NY Fed primary dealer refresh probe

**Status:** success  
**Duration:** 5.9s  
**Finished:** 2026-12-13T03:46:19+00:00  

## Log
## /pd/list/timeseries.json

- `03:46:13` status 200, 335616 bytes, 0.3 s
- `03:46:13` top keys ['pd']; pd keys ['timeseries']
- `03:46:13` timeseries: 1539 rows; first rows [{"seriesbreak": "SBN2024", "keyid": "PDPOSMBS-TOT", "description": "Total - Mortgage-backed Securities: Federal Agency and GSE MBS: Long - Mortgage-backed Securities: Federal Agency and GSE MBS: Short"}, {"seriesbreak": "SBN2024", "keyid": "PDPOSABS-TOT", "description": "Total - ASSET-BACKED SECURITIES - LONG. - ASSET-BACKED SECURITIES - SHORT."}, {"seriesbreak": "SBN2024", "keyid": "PDPOSCS-TOT", "description": "Total - CORPORATE SECURITIES DEALER POSITION - LONG. - CORPORATE SECURITIES: DEALER POSITION - SHORT."}]
- `03:46:13` timeseries: last row [{"seriesbreak": "SBN2024", "keyid": "PDFTD-CSC", "description": "CORPORATE SECURITIES : DEALER FINANCING FAILS TO DELIVER. - Change From Previous Week"}]
## /pd/list/seriesbreaks.json

- `03:46:14` status 200, 716 bytes, 0.1 s
- `03:46:14` top keys ['pd']; pd keys ['seriesbreaks']
- `03:46:14` seriesbreaks: 6 rows; first rows [{"label": "JAN 1998 TO JUN 2001", "seriesbreak": "SBP2001", "startdate": "1998-01-28", "enddate": "2001-06-30"}, {"label": "JUL 2001 TO MAR 2013", "seriesbreak": "SBP2013", "startdate": "2001-07-01", "enddate": "2013-03-31"}, {"label": "APR 2013 TO DEC 2014", "seriesbreak": "SBN2013", "startdate": "2013-04-01", "enddate": "2014-12-31"}]
- `03:46:14` seriesbreaks: last row [{"label": "JUL 2024 AND ON", "seriesbreak": "SBN2024", "startdate": "2024-07-03", "enddate": "9999-12-31"}]
## /pd/latest/SBN2024.json

- `03:46:14` status 200, 114740 bytes, 0.1 s
- `03:46:14` top keys ['pd']; pd keys ['timeseries']
- `03:46:14` timeseries: 1539 rows; first rows [{"asofdate": "2026-12-02", "keyid": "PDWOTIPSC", "value": "3559"}, {"asofdate": "2026-12-02", "keyid": "PDABTOTC", "value": "-4929"}, {"asofdate": "2026-12-02", "keyid": "PDSOOS-FGM", "value": "35847"}]
- `03:46:14` timeseries: last row [{"asofdate": "2026-10-30", "keyid": "PDMEFNMAFHLMC15-DR55", "value": "15991"}]
## /pd/get/SBN2024/timeseries/PDABTOT.json

- `03:46:16` status 200, 8647 bytes, 0.9 s
- `03:46:16` top keys ['pd']; pd keys ['timeseries']
- `03:46:16` timeseries: 127 rows; first rows [{"asofdate": "2024-07-03", "keyid": "PDABTOT", "value": "*"}, {"asofdate": "2024-07-10", "keyid": "PDABTOT", "value": "1022"}, {"asofdate": "2024-07-17", "keyid": "PDABTOT", "value": "3854"}]
- `03:46:16` timeseries: last row [{"asofdate": "2026-12-02", "keyid": "PDABTOT", "value": "1845"}]
## /pd/get/all/timeseries.csv

- `03:46:18` status 200, 27300625 bytes, 1.6 s
- `03:46:18` lines 770294; head: ['"As Of Date","Time Series","Value (millions)"', '"2026-12-02","PDSI5TSTS-T","2177"', '"2026-12-02","PDSI5F-TR","367"', '"2026-12-02","PDSI5F-TD","171"']
- `03:46:18` tail: ['"1998-01-28","PDSUSGTIISFT","0"', '"1998-01-28","PDSUSGTIISOT","554"', '"1998-01-28","PDSUSGTIISPT","0"']
- `03:46:18` dates 1983, first ['"1998-01-28"'] last ['"2026-12-02"']
- `03:46:18` distinct keys 2290
