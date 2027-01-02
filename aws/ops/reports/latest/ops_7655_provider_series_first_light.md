# ops 7653 - EIA series library: deployed, built, listed, served

**Status:** failure  
**Duration:** 75.7s  
**Finished:** 2026-12-12T23:33:50+00:00  

## Data

| all_series | finished | minutes | providers | providers_built | series | status | with_series_pages |
|---|---|---|---|---|---|---|---|
|  |  |  |  | 14 | 3241 |  |  |
| 1710844 |  |  | 115 |  |  |  | 36 |
|  | 2026-12-12T23:33:50 | 1.3 |  |  |  | RED |  |

## Log
## A. what is deployed

- `23:32:35` justhodl-provider-series: code of 2026-12-12T23:30:50; 2048 MB, 900 s
- `23:32:35` ✅ justhodl-provider-series deployed code is the repository's
- `23:32:35` justhodl-symdir: code of 2026-12-12T23:31:30; 6144 MB, 900 s
- `23:32:35` ✅ justhodl-symdir deployed code is the repository's
- `23:32:35` justhodl-data-library: code of 2026-12-12T23:30:32; 3008 MB, 900 s
- `23:32:35` ✅ justhodl-data-library deployed code is the repository's
- `23:32:35` ✅ schedule justhodl-provider-series-daily: cron(45 23 * * ? *) ENABLED
- `23:32:35` ✅ schedule justhodl-data-library-daily: cron(30 6 * * ? *) ENABLED
## B. build

- `23:32:56` run 1: 21 s; built ['eba-risk-dashboard', 'epu', 'esma-ratings', 'fao-food-price-index', 'fdic-bankfind', 'fhfa-hpi', 'fragile-states-index', 'nyfed-cmdi', 'nyfed-hhdc', 'official-yields', 'risk', 'te-mirror', 'world-uncertainty-index', 'worldbank-wgi']; failed {}; pending []; providers 14; series 3241
- `23:32:56` ✅ every reader ran (failed: {})
- `23:32:56`   eba-risk-dashboard       built    series 460     stored 460     shards 1   categories [('Eu', 20), ('Country', 248), ('Sovereign', 192)] 
- `23:32:56`   epu                      built    series 26      stored 26      shards 1   categories [('Global', 2), ('Country', 22), ('Us', 2)] 
- `23:32:56`   esma-ratings             built    series 160     stored 160     shards 1   categories [('Country', 158), ('Tape', 2)] 
- `23:32:56`   fao-food-price-index     built    series 6       stored 6       shards 1   categories [('Index', 6)] 
- `23:32:56`   fdic-bankfind            built    series 14      stored 14      shards 1   categories [('System', 14)] 
- `23:32:56`   fhfa-hpi                 built    series 171     stored 171     shards 1   categories [('National', 20), ('State', 51), ('Msa', 100)] 
- `23:32:56`   fragile-states-index     built    series 187     stored 187     shards 1   categories [('Total', 187)] 
- `23:32:56`   nyfed-cmdi               built    series 11      stored 11      shards 1   categories [('Index', 3), ('Band', 8)] 
- `23:32:56`   nyfed-hhdc               built    series 166     stored 166     shards 1   categories [('Page3', 7), ('Page4', 4), ('Page5', 3), ('Page6', 6), ('Page7', 3)] 
- `23:32:56`   official-yields          built    series 33      stored 0       shards 0   categories [('AU', 4), ('BR', 1), ('CA', 4), ('CH', 1), ('CN', 1)] 
- `23:32:56`   risk                     built    series 102     stored 102     shards 5   categories [('Composite', 5), ('Bitcoin', 2), ('Pillar', 10), ('Froth pillar', 3), ('Stress:credit', 9)] 
- `23:32:56`   te-mirror                built    series 180     stored 0       shards 0   categories [('Kept copies of FRED series', 180)] 
- `23:32:56`   world-uncertainty-index  built    series 441     stored 441     shards 1   categories [('Global', 10), ('Country', 143), ('Country ma', 143), ('Trade', 2), ('Trade country', 143)] 
- `23:32:56`   worldbank-wgi            built    series 1284    stored 1284    shards 1   categories [('Cc', 214), ('Ge', 214), ('Pv', 214), ('Rl', 214), ('Rq', 214)] 
- `23:32:56` ✅ providers built: 14
## C. the data library

- `23:33:49` ✅ library run in 53 s: {"engine": "justhodl-data-library", "version": "1.2.0", "generated_at": "2026-12-12T23:32:56+00:00", "providers": 115, "totals": {"providers": 115, "series": 1710844, "datasets": 48182, "symbols": 18083, "series_in_datasets": 576244600, "with_series_pages": 36}, "files": 2161, "written": 601, "seconds": 51.8, "reviewed": {"imf": {"rows": 0, "total": null}, "census": {"rows": 0, "total": null}, "oecd": {"rows": 0, "total": null}, "bis": {"rows": 0, "total": null}, "regionalfed": {"rows": 0, "total": null}, "defillama": {"rows": 0, "total": null}, "cboe": {"rows": 0, "total": null}, "cftc": {"ro
- `23:33:49` ✅ eba-risk-dashboard: level series, 460 series in 3 categories, first ['AT — NPL ratio', 'AT banks — sovereign exposure to home country (% of total)']
- `23:33:49` ✅ epu: level series, 26 series in 3 categories, first ['Australia — EPU', 'Global EPU (current-GDP weights)']
- `23:33:49` ✅ esma-ratings: level series, 160 series in 2 categories, first ['CHINA — consensus notch (AAA=21)', 'Sovereign upgrades per month (main agencies)']
- `23:33:49` ✅ fao-food-price-index: level series, 6 series in 1 categories, first ['FAO Food Price Index', 'Meat price index']
- `23:33:49` ✅ fdic-bankfind: level series, 14 series in 1 categories, first ['Uninsured deposits / total deposits — banks ≥ $1bn (reporting base)', 'HTM unrealised loss / equity — all FDIC banks']
- `23:33:49` ✅ fhfa-hpi: level series, 171 series in 3 categories, first ['Los Angeles-Long Beach-Glendale, CA (MSAD) — all-transactions HPI (NSA, quarterly)', 'Alaska — purchase-only HPI (SA, quarterly)']
- `23:33:49` ✅ fragile-states-index: level series, 187 series in 1 categories, first ['Afghanistan — FSI total', 'Albania — FSI total']
- `23:33:49` ✅ nyfed-cmdi: level series, 11 series in 2 categories, first ['Historical percentile band p5', 'CMDI — whole corporate bond market']
- `23:33:49` ✅ nyfed-hhdc: level series, 166 series in 24 categories, first ['Total Debt Balance per Capita* by State — AZ', 'Percent of Balance 90+ Days Late by State — AZ']
- `23:33:49` ✅ official-yields: level series, 33 series in 18 categories, first ['Australia 10Y government bond yield (daily, RBA F2)', 'Canada 10Y benchmark bond yield (daily, Bank of Canada)']
- `23:33:49` ✅ risk: level series, 102 series in 17 categories, first ['Pillar · Credit spreads', 'ICE BofA US HY OAS · percentile']
- `23:33:49` ✅ te-mirror: level series, 180 series in 1 categories, first ['ICE BofA US Corporate Index Option-Adjusted Spread', 'ICE BofA US Corporate Index Effective Yield']
- `23:33:49` ✅ world-uncertainty-index: level series, 441 series in 5 categories, first ['AFG — WUI', 'AFG — WUI, 3-quarter weighted MA']
- `23:33:49` ✅ worldbank-wgi: level series, 1284 series in 6 categories, first ['Aruba — Control of Corruption (estimate)', 'Aruba — Government Effectiveness (estimate)']
## D. through the data proxy

- `23:33:49` ✗ lib:fhfa-hpi/US_SA: 429 b'{"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rate Exceeded."}'
- `23:33:49` ✗ lib:nyfed-hhdc/P3_TOTAL: 429 b'{"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rate Exceeded."}'
- `23:33:50` ✗ lib:epu/GEPU_CURRENT: 429 b'{"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rate Exceeded."}'
- `23:33:50` ✗ official-yields:au-10y-rba: 429 b'{"Reason":"ReservedFunctionConcurrentInvocationLimitExceeded","Type":"User","message":"Rate Exceeded."}'
- `23:33:50` ✗ search fhfa-hpi 'texas': 429, None found, first []
- `23:33:50` ✗ search nyfed-hhdc 'credit card': 429, None found, first []
- `23:33:50` ✗ search lib 'uncertainty': 429, None found, first []
- `23:33:50` ✗ search official-yields 'germany': 429, None found, first []
