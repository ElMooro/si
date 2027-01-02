- `19:20:34` WS_CREDIT_GAP https://stats.bis.org/api/v1/data/WS_CREDIT_GAP/all/all?format=csv: HTTPError HTTP Error 503: Service Unavailable
- `19:20:34` WS_CREDIT_GAP https://stats.bis.org/api/v2/data/dataflow/BIS/WS_CREDIT_GAP/1.0/all?f: HTTPError HTTP Error 503: Service Unavailable
**Status:** success  
**Duration:** 5.1s  
**Finished:** 2026-12-30T19:20:38+00:00  

## Log
- `19:20:35`   zip ['WS_CREDIT_GAP_csv_flat.csv'] -> WS_CREDIT_GAP_csv_flat.csv 6576955 bytes
- `19:20:35` WS_CREDIT_GAP data.bis.org/static/bulk/WS_CREDIT_GAP_csv_flat.zip: 6576955 bytes 1s application/zip, cols ['STRUCTURE', 'STRUCTURE_ID', 'ACTION', 'FREQ:Frequency', "BORROWERS_CTY:Borrowers' country", 'TC_BORROWERS:Borrowing sector', 'TC_LENDERS:Lending sector', 'CG_DTYPE:Credit gap data type'], periods None .. None, 0 rows
- `19:20:36` WS_DSR https://stats.bis.org/api/v1/data/WS_DSR/all/all?format=csv: HTTPError HTTP Error 503: Service Unavailable
- `19:20:36` WS_DSR https://stats.bis.org/api/v2/data/dataflow/BIS/WS_DSR/1.0/all?format=c: HTTPError HTTP Error 503: Service Unavailable
- `19:20:37`   zip ['WS_DSR_csv_flat.csv'] -> WS_DSR_csv_flat.csv 1511406 bytes
- `19:20:37` WS_DSR data.bis.org/static/bulk/WS_DSR_csv_flat.zip: 1511406 bytes 1s application/zip, cols ['STRUCTURE', 'STRUCTURE_ID', 'ACTION', 'FREQ:Frequency', "BORROWERS_CTY:Borrowers' country", 'DSR_BORROWERS:Borrowers', 'TIME_PERIOD:Time period or range', 'OBS_VALUE:Observation Value'], periods None .. None, 0 rows
- `19:20:38` data/warm/bis/_state.json: NoSuchKey
- `19:20:38` data/warm/bis/state.json: NoSuchKey
- `19:20:38` data/sdmx-walker.json: NoSuchKey
- `19:20:38` data/warm/_sdmx_walker_state.json: NoSuchKey
- `19:20:38` prefix data/warm/bis/cycle/
- `19:20:38` prefix data/warm/bis/data/
- `19:20:38` prefix data/warm/bis/xru/
- `19:20:38` obj data/warm/bis/catalog.json.gz 2026-12-23T07:59 840
- `19:20:38` ✅ probe done
