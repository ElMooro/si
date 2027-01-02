# ops 7299 - other official doors to the two Taiwan files, 2026-12-07 08:19 UTC

**Status:** success  
**Duration:** 10.3s  
**Finished:** 2026-12-07T08:20:09+00:00  

## Log
## A. the open-data platform's record of each dataset

- `08:20:00` dataset 146531 (electronic-components production): {"title": "統計處工業生產_電子零組件業", "description": "電子零組件業之產銷存價值\n", "license": "1", "cost": "free", "updateFrequency": {"regularupdate": "2"}, "modifiedDate": "2025-09-19 13:20:28", "coverageStartedDate": "2021-11-17", "coverageEndedDate": "2021-11-17", "notes": ""}
- `08:20:00`    its fields: ['apiDocUrl', 'categoryDataset', 'categoryService', 'cost', 'coverageEndedDate', 'coverageStartedDate', 'dataProvider', 'dataQuality', 'datasetId', 'description', 'distribution', 'en', 'identifier', 'keyword', 'language', 'license', 'modifiedDate', 'notes', 'publishedDate', 'publisherContactEmail', 'publisherContactName', 'publisherContactPhone', 'publisherOID', 'relatedUrl', 'spatialCoverage', 'title', 'type', 'updateFrequency']
- `08:20:00`    file: format CSV | changed None | characters UTF-8 | fields [{"name": "統計項目", "description": ""}, {"name": "行業別", "description": ""}, {"name": "資料期(民國年)", "description": "", "uri": "api/CurrencyandFinancial/CommonData/No | https://service.moea.gov.tw/EE520/opendata/經濟部統計處_工業生產_電子零組件業.csv
- `08:20:00` dataset 101580 (export orders by region): {"title": "統計處外銷訂單_按地區分", "description": "外銷訂單按地區統計", "license": "1", "cost": "free", "updateFrequency": {"regularupdate": "2"}, "modifiedDate": "2025-06-12 14:10:22", "coverageStartedDate": "1984-01-01", "coverageEndedDate": "", "notes": ""}
- `08:20:00`    its fields: ['apiDocUrl', 'categoryDataset', 'categoryService', 'cost', 'coverageEndedDate', 'coverageStartedDate', 'dataProvider', 'dataQuality', 'datasetId', 'description', 'distribution', 'en', 'identifier', 'keyword', 'language', 'license', 'modifiedDate', 'notes', 'publishedDate', 'publisherContactEmail', 'publisherContactName', 'publisherContactPhone', 'publisherOID', 'relatedUrl', 'spatialCoverage', 'title', 'type', 'updateFrequency']
- `08:20:00`    file: format CSV | changed None | characters UTF-8 | fields [{"name": "統計項目", "description": ""}, {"name": "地區代碼", "description": ""}, {"name": "地區別", "description": ""}, {"name": "資料期(民國年)", "description": "", "uri": "a | https://service.moea.gov.tw/EE520/opendata/經濟部統計處_外銷訂單_按地區分.csv
## B. each file asked directly, and the platform's own copies

- `08:20:00` 146531 direct               -> HTTP 403 | text/html; charset=UTF-8 | 1,500 bytes | months None | <!DOCTYPE html> <!--[if lt IE 7]> <html class="no-js ie6 oldie" lang="en-US"> <![endif]--> <!--[if IE 7]>    <html class="no-js ie7 oldie" lang="en-US
- `08:20:01` 146531 platform copy, csv   -> 200 | text/csv; charset=utf-8 | 97,102 bytes | months ('1982-01', '2026-07', 535) | 統計項目,行業別,資料期(民國年),統計值(金額),計量單位 生產價值,電子零組件製造業,07101,5089291,千元 生產價值,電子零組件製造業,07102,6170040,千元 生產價值,電子零組件製造業,07103,6630238,千元 生產價值,電子零組件製造業,07104,689636
- `08:20:02` 146531 platform copy, json  -> 200 | application/json; charset=utf-8 | 252,713 bytes | months None | [{"統計項目":"生產價值","行業別":"電子零組件製造業","資料期(民國年)":"07101","統計值(金額)":"5089291","計量單位":"千元"},{"統計項目":"生產價值","行業別":"電子零組件製造業","資料期(民國年)":"07102","統計值(金額)":"617
- `08:20:02` 101580 direct               -> HTTP 403 | text/html; charset=UTF-8 | 1,500 bytes | months None | <!DOCTYPE html> <!--[if lt IE 7]> <html class="no-js ie6 oldie" lang="en-US"> <![endif]--> <!--[if IE 7]>    <html class="no-js ie7 oldie" lang="en-US
- `08:20:03` 101580 platform copy, csv   -> 200 | text/csv; charset=utf-8 | 229,946 bytes | months ('1950-01', '2029-05', 593) | 統計項目,地區代碼,地區別,資料期(民國年),統計值(金額),計量單位 外銷訂單金額_美元,00,地區別總計,07301,2627,百萬美元 外銷訂單金額_美元,00,地區別總計,07302,2321,百萬美元 外銷訂單金額_美元,00,地區別總計,07303,2821,百萬美元 外銷訂單金額_美元
- `08:20:05` 101580 platform copy, json  -> 200 | application/json; charset=utf-8 | 637,637 bytes | months None | [{"統計項目":"外銷訂單金額_美元","地區代碼":"00","地區別":"地區別總計","資料期(民國年)":"07301","統計值(金額)":"2627","計量單位":"百萬美元"},{"統計項目":"外銷訂單金額_美元","地區代碼":"00","地區別":"地區別總計","資料期(民
## C. the ministry's statistics pages on other hosts

- `08:20:07` https://www.moea.gov.tw/Mns/dos/home/Home.aspx -> HTTP 403 | text/html; charset=UTF-8 | 1,500 bytes | title Attention Required! | Cloudflare | file links []
- `08:20:07` https://www.moea.gov.tw/Mns/dos/content/SubMenu.aspx?menu_id=6819 -> HTTP 403 | text/html; charset=UTF-8 | 1,500 bytes | title Attention Required! | Cloudflare | file links []
- `08:20:08` https://www.moea.gov.tw/Mns/dos/content/ContentLink.aspx?menu_id=6820 -> HTTP 403 | text/html; charset=UTF-8 | 1,500 bytes | title Attention Required! | Cloudflare | file links []
- `08:20:08` https://dmz26.moea.gov.tw/GA/common/Common.aspx?code=A&no=1 -> URLError: [Errno -5] No address associated with hostname | None | 0 bytes | title None | file links []
- `08:20:09` https://nstatdb.dgbas.gov.tw/dgbasall/webMain.aspx?k=engmain -> 200 | text/html; charset=utf-8 | 34,467 bytes | title Macro Database | file links []
## D. what answered with months

- `08:20:09` ✅ 146531 (electronic-components production): platform copy, csv gives 535 months, 1982-01 to 2026-07, in 97,102 bytes | https://quality.data.gov.tw/dq_download_csv.php?nid=146531&md5_url=a3913390763e3f605f4004328d304e7f
- `08:20:09` ✅ 101580 (export orders by region): platform copy, csv gives 593 months, 1950-01 to 2029-05, in 229,946 bytes | https://quality.data.gov.tw/dq_download_csv.php?nid=101580&md5_url=95052f17753e1881ef6239868d6bd097
- `08:20:09` ✅ probe done: nothing written, no function run
