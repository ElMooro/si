# ops 7298 - the Taiwan export-orders feeds: why they fail and where the files are, 2026-12-07 08:17 UTC

**Status:** success  
**Duration:** 4.3s  
**Finished:** 2026-12-07T08:17:45+00:00  

## Log
## A. what the engine published last

- `08:17:41` generated 2026-12-07T06:03:47.880771+00:00; errors: ["export_orders: HTTP Error 403: Forbidden", "semiconductor: HTTP Error 403: Forbidden"]
- `08:17:41` export_orders: {"error": "HTTP Error 403: Forbidden"}
- `08:17:41` semiconductor: {"error": "HTTP Error 403: Forbidden"}
- `08:17:41` kept copies, newest first (when, bytes): [('2026-12-07 06:03', 559), ('2026-12-06 06:03', 559), ('2026-12-05 06:03', 559), ('2026-12-04 06:03', 559), ('2026-12-03 06:03', 559), ('2026-12-02 06:03', 559), ('2026-12-01 06:03', 559), ('2026-11-30 06:03', 559), ('2026-11-29 06:03', 559), ('2026-11-28 06:03', 559), ('2026-11-27 06:03', 559), ('2026-11-26 06:03', 559), ('2026-11-25 06:03', 559)]
## B. the two addresses the engine asks, asked from here

- `08:17:42` 經濟部統計處_外銷訂單_按地區分.csv               honest client                  -> HTTP 403 | text/html; charset=UTF-8 | 2,000 bytes | <!DOCTYPE html> <!--[if lt IE 7]> <html class="no-js ie6 oldie" lang="en-US"> <![endif]--> <!--[if IE 7]>    <html class="no-js ie7 oldie" lang="en-US"> <![endif]--> <!--[if IE 8]>    <html class="no-
- `08:17:42` 經濟部統計處_外銷訂單_按地區分.csv               the engine's own client string -> HTTP 403 | text/html; charset=UTF-8 | 2,000 bytes | <!DOCTYPE html> <!--[if lt IE 7]> <html class="no-js ie6 oldie" lang="en-US"> <![endif]--> <!--[if IE 7]>    <html class="no-js ie7 oldie" lang="en-US"> <![endif]--> <!--[if IE 8]>    <html class="no-
- `08:17:42` 經濟部統計處_工業生產_電子零組件業.csv             honest client                  -> HTTP 403 | text/html; charset=UTF-8 | 2,000 bytes | <!DOCTYPE html> <!--[if lt IE 7]> <html class="no-js ie6 oldie" lang="en-US"> <![endif]--> <!--[if IE 7]>    <html class="no-js ie7 oldie" lang="en-US"> <![endif]--> <!--[if IE 8]>    <html class="no-
- `08:17:42` 經濟部統計處_工業生產_電子零組件業.csv             the engine's own client string -> HTTP 403 | text/html; charset=UTF-8 | 2,000 bytes | <!DOCTYPE html> <!--[if lt IE 7]> <html class="no-js ie6 oldie" lang="en-US"> <![endif]--> <!--[if IE 7]>    <html class="no-js ie7 oldie" lang="en-US"> <![endif]--> <!--[if IE 8]>    <html class="no-
- `08:17:42` the host answers on 443; certificate valid until Feb  1 10:19:10 2027 GMT
- `08:17:42` guess 統計處外銷訂單_按地區分.csv                         -> HTTP 403 | text/html; charset=UTF-8 | 2,000 bytes
- `08:17:42` guess 統計處_外銷訂單_按地區分.csv                        -> HTTP 403 | text/html; charset=UTF-8 | 2,000 bytes
- `08:17:42` guess 統計處工業生產_電子零組件業.csv                       -> HTTP 403 | text/html; charset=UTF-8 | 2,000 bytes
- `08:17:42` guess 統計處_工業生產_電子零組件業.csv                      -> HTTP 403 | text/html; charset=UTF-8 | 2,000 bytes
- `08:17:42` guess 外銷訂單_按地區分.csv                            -> HTTP 403 | text/html; charset=UTF-8 | 2,000 bytes
- `08:17:42` guess 工業生產_電子零組件業.csv                          -> HTTP 403 | text/html; charset=UTF-8 | 2,000 bytes
- `08:17:42` the folder itself -> HTTP 403 | text/html; charset=UTF-8 | 2000 bytes | <!DOCTYPE html> <!--[if lt IE 7]> <html class="no-js ie6 oldie" lang="en-US"> <![endif]--> <!--[if IE 7]>    <html class="no-js ie7 oldie" lang="en-US"> <![endi
## C. the open-data platform's record

- `08:17:43` https://data.gov.tw/api/v2/rest/dataset/146531 -> 200 | application/json | 2,048 bytes | {"help":"","success":true,"result":{"categoryService":"I00","categoryDataset":"A","datasetId":146531,"identifier":"","title":"統計處工業生產_電子零組件業","description":"電子零組件業之產銷存價值\n","type":"rawData","license":"1","cost":"free","dataProvider":"twwumoea","publisherOID":"2.16.886.101.20003.20007","publisherContactName":"林小姐","publisherContactPhone":"02-23212200#8503","publisherContactEmail":"***","updateFrequency":{"regularupdate":"2"},"dataQuality":"G","coverageStartedDate":"2021-11-17","cov
- `08:17:43` https://data.gov.tw/api/v2/rest/dataset/146531?format=json -> 200 | application/json | 2,048 bytes | {"help":"","success":true,"result":{"categoryService":"I00","categoryDataset":"A","datasetId":146531,"identifier":"","title":"統計處工業生產_電子零組件業","description":"電子零組件業之產銷存價值\n","type":"rawData","license":"1","cost":"free","dataProvider":"twwumoea","publisherOID":"2.16.886.101.20003.20007","publisherContactName":"林小姐","publisherContactPhone":"02-23212200#8503","publisherContactEmail":"***","updateFrequency":{"regularupdate":"2"},"dataQuality":"G","coverageStartedDate":"2021-11-17","cov
- `08:17:44` search for the export-orders dataset -> 200 | application/json | 5,200 bytes | {"success":true,"code":200,"message":"","payload":{"search_count":1,"search_result":[{"agency_name":"經濟部","agency_name_en":"Ministry of Economic Affairs","agency_tid":443,"category_dataset_tid":32386,"category_dataset_name":"檔案資料","category_tid":249,"category_name":"公共資訊","changed":{"date":"2026-09-21 13:36:07.000000","timezone":"Asia\/Taipei","timezone_type":3},"charge":"免費","check_freq_tid":20535,"check_freq_name":"每月","content":"外銷訂單按地區統計","coverage_spatial":"","coverage_temporal_start":{"date":"1984-01-01 00:00:00.000000","timezone":"Asia\/Taipei","timezone_type":3},"dataset_status":"c01","dataset_status_name":"已上架","dataset_type":"a01","language":"zh","liaison_displayname":"蔡小姐","liaiso
- `08:17:45` dataset 101580 -> 200 | 統計處外銷訂單_按地區分 | 
- `08:17:45` file addresses named by the platform: []
## D. what was found, read as the engine reads it

- `08:17:45` ⚠ no file was read from any address
## E. the same figures elsewhere in the bucket

- `08:17:45` asia-leads.taiwan_exports: fields ['calls_eligible', 'chg_3m_pct', 'definition_status', 'error', 'execution_eligible', 'forecast_qualified', 'frequency', 'history_24m', 'history_24m_basis', 'label', 'last_period', 'last_value', 'measurement_status', 'n_obs', 'note', 'seasonal_adjustment', 'sizing_eligible', 'source', 'source_id', 'unit', 'yoy_pct']
- `08:17:45`    last period 2026-07-01, last value 74790.0, error no observations, status measured
- `08:17:45` asia-leads.taiwan_orders: fields ['calls_eligible', 'error', 'execution_eligible', 'forecast_qualified', 'label', 'latest_usd_bn', 'levels_cached', 'period', 'raw_head', 'research_status', 'sizing_eligible', 'source', 'stage2', 'stage3_candidates', 'stage3_tried', 'stage4_tried', 'stage5_endpoints', 'stage5_tried', 'stage6_brute', 'stage6_hit', 'stage6_sitesns', 'stage6_tried', 'v17', 'via_stage1']
- `08:17:45`    last period None, last value None, error None, status None
- `08:17:45` ✅ probe done: nothing written, no function run
