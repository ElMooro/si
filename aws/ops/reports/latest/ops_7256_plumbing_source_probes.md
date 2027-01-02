# ops 7256 - probes of sources the system does not hold (read only)

**Status:** success  
**Duration:** 5.8s  
**Finished:** 2026-12-06T17:58:58+00:00  

## Data

| at |
|---|
| 2026-12-06T17:58:58Z |

## Log
## 1. New York Fed - reserve demand elasticity

- `17:58:53` the RDE page: HTTP 200, 98,503 bytes; matching links 16: /medialibrary/media/v4/css/basic.css | /medialibrary/media/v4/css/reset.css | /medialibrary/media/v4/css/960_12_col.css | /medialibrary/media/v4/components/styles/components.css | /medialibrary/media/favicon.ico | /medialibrary/media/v5/dxt-ui/css/dxt_desktop_print.c7687de8937417888ede.css | /medialibrary/media/v5/dxt-ui/css/dxt_desktop_megamenu_app.80cc0ce1869d66d087cf.css | /medialibrary/media/responsive/custom.css | /medialibrary/media/v4/css/legacy.css | /medialibrary/media/research/research_publication_ap_page/css/research-publication-ap-page.css | /data-and-statistics | /markets/data-hub | /markets/omo_transaction_data | /research/data_indicators/term-premia-tabs#/interactive
- `17:58:53`     https://www.newyorkfed.org/medialibrary/Research/Interactives/Data/elasticity/download-data -> HTTP 200 application/vnd.openxmlformats-officedocument.spre 113,060 bytes, starts b'PK\x03\x04'
- `17:58:53`     https://www.newyorkfed.org/medialibrary/media/research/data_indicators/rde-data.xlsx -> HTTP 200 text/html; charset=utf-8 101,163 bytes, starts b'<!DO'
## 2. Federal Reserve - daylight overdrafts

- `17:58:53` each two-week maintenance period: HTTP 200, text/plain, 156,941 bytes, 875 lines
- `17:58:53`     | Daylight Overdrafts of Depository Institutions and Related Fees (1)
- `17:58:53`     | (in millions of dollars)
- `17:58:53`     | Reserve
- `17:58:53`     | Maintenance     Aggregate (5)         Intraday Peak Overdrafts (2)                    Average Overdrafts (3)		            Collateralized Overdrafts (4)
- `17:58:53`     | Period          Fees                       (million $)                                    (million $)                                     (million $)
- `17:58:53`     | Ending        (dollars)
- `17:58:53`     | Total          Funds       Book-entry        Total           Funds        Book-entry      Peak         % of Total       Average       % of Total
- `17:58:53`     | 09/30/2026            $50         $9,406         $1,784         $8,093           $418           $355            $59         $9,364           100%           $406            97%
- `17:58:53`     | 09/16/2026            $44         $4,581         $1,096         $3,719           $255           $241            $12         $4,539            99%           $247            97%
- `17:58:53`     | 09/02/2026         $1,733        $10,607           $929         $9,894           $483           $204           $278        $10,584           100%           $464            96%
- `17:58:53`     | 08/19/2026             $0         $8,107         $1,051         $7,338           $305           $221            $81         $8,075           100%           $295            97%
- `17:58:53`     | 08/05/2026             $0         $6,044         $1,040         $5,382           $258           $232            $24         $6,018           100%           $247            96%
- `17:58:53`     | 07/22/2026           $106         $6,914         $1,322         $5,839           $327           $297            $28         $6,870            99%           $311            95%
- `17:58:53`     | 07/08/2026             $0         $7,320         $1,489         $6,490           $298           $263            $31         $7,295           100%           $290            97%
- `17:58:53`     | 06/24/2026            $66         $8,251         $1,569         $6,887           $384           $322            $60         $8,179            99%           $368            96%
- `17:58:53`     | 06/10/2026             $0        $14,136         $1,009        $13,550           $307           $173           $132        $14,097           100%           $296            96%
- `17:58:53`     | ...
- `17:58:53`     | Note 1: Beginning with December 8, 1997, average overdrafts are calculated based on an 18-hour Fedwire operating day.
- `17:58:53`     | Based on a 10-hour Fedwire operating day, average overdrafts are as follows:
- `17:58:53`     | 17-Dec-97: 49,747(total), 31,319(funds), 18,428(book-entry)
- `17:58:53`     | 31-Dec-97: 50,985(total), 32,193(funds), 18,791(book-entry)
- `17:58:53`     | Note 2: Beginning with May 17, 2004, average overdrafts are calculated based on an 21.5-hour Fedwire operating day.
- `17:58:53` peak, quarterly: HTTP 200, text/plain, 14,891 bytes, 176 lines
- `17:58:53`     | Peak Daylight Overdrafts - Quarterly Data [1]
- `17:58:53`     | (in billions of dollars)
- `17:58:53`     | Date      Total          Funds       Book-entry     Collateralized     Percent
- `17:58:53`     | Overdrafts[2]    of Total
- `17:58:53`     | 2026:Q3     $7.90          $1.19          $7.05          $7.87           100%
- `17:58:53`     | 2026:Q2     $9.36          $1.46          $8.33          $9.25            99%
- `17:58:53`     | 2026:Q1     $6.38          $1.10          $5.85          $6.25            98%
- `17:58:53`     | 2025:Q4     $6.20          $1.25          $5.68          $6.10            98%
- `17:58:53`     | 2025:Q3     $4.85          $0.97          $4.20          $4.78            99%
- `17:58:53`     | 2025:Q2     $4.24          $1.76          $2.85          $4.18            99%
- `17:58:53`     | ...
- `17:58:53`     | pledge of collateral. The Board began collecting this data on March 24, 2011, pursuant to the changes to the
- `17:58:53`     | Federal Reserve Policy on Payment System Risk [http://www.federalreserve.gov/newsevents/press/other/20100930a.htm].
- `17:58:53`     | This policy change applied to one week of the first quarter of 2011—March 24 through March 31, 2011. The collateralized
- `17:58:53`     | peak daylight overdrafts for this week were $36.63 billion, which represents 77 percent of total peak daylight overdrafts.
- `17:58:53` average, quarterly: HTTP 200, text/plain, 14,823 bytes, 176 lines
- `17:58:53`     | Average Daylight Overdrafts - Quarterly Data [1]
- `17:58:53`     | (in billions of dollars)
- `17:58:53`     | Date      Total          Funds       Book-entry     Collateralized     Percent
- `17:58:53`     | Overdrafts[2]    of Total
- `17:58:53`     | 2026:Q3     $0.35          $0.26          $0.08          $0.33            94%
- `17:58:53`     | 2026:Q2     $0.39          $0.29          $0.09          $0.36            92%
- `17:58:53`     | ...
- `17:58:53`     | This policy change applied to one week of the first quarter of 2011—March 24 through March 31, 2011.
- `17:58:53`     | The collateralized average daylight overdrafts for this week were $2.12 billion, which represents 94 percent of total
- `17:58:53`     | average daylight overdrafts.
## 3. OFR - what its two public services list today

- `17:58:54` short-term funding monitor: 442 series; families [('NYPD', 194), ('REPO', 164), ('MMF', 42), ('FNYR', 30), ('TYLD', 12)]
- `17:58:54` hedge fund monitor: 497 series; families [('FPF', 329), ('TFF', 153), ('SCOOS', 13), ('FICC', 2)]
- `17:58:54` OFR bank systemic risk monitor: HTTP 200, 41,710 bytes; matching links 9: https://fonts.googleapis.com/icon?family=Material+Icons | https://fonts.googleapis.com | https://fonts.googleapis.com/css2?family=Prompt:ital,wght@0,200;0,300;0,400;1,400&display=swap | /data/ | /data/financial-instrument-reference-database/ | /data/collections/ | /data/legal-entity-identifier/ | /data/interagency-data-inventory/ | /data/libor-alternatives/
- `17:58:54` OFR financial stress index: HTTP 200, 38,801 bytes; matching links 1: /financial-stress-index/files/FSI_Revision_History_2023-06-27.xlsx
## 4. Treasury - end-of-day prices of every Treasury security (FedInvest)

- `17:58:54` prices on 2026-12-04 (newest): not read (HTTPError HTTP Error 403:)
- `17:58:54` prices on 2020-03-18 (March 2020): not read (HTTPError HTTP Error 403:)
- `17:58:54` prices on 2008-10-10 (October 2008): not read (HTTPError HTTP Error 403:)
- `17:58:54` prices on 1996-12-31 (1996): not read (HTTPError HTTP Error 403:)
## 5. Bank of Canada - overnight repo rate against its target

- `17:58:55` CORRA and the target, last days: HTTP 200, application/json; charset=utf-8, 2,009 bytes, 71 lines
- `17:58:55`     | {
- `17:58:55`     | "terms": {
- `17:58:55`     | "url": "https://www.bankofcanada.ca/terms/"
- `17:58:55`     | },
- `17:58:55`     | "seriesDetail": {
- `17:58:55`     | "AVG.INTWO": {
- `17:58:55`     | "label": "Canadian Overnight Repo Rate Average (CORRA)",
- `17:58:55`     | "description": "A measure of the cost of overnight general collateral funding in Canadian dollars using Government of Canada treasury bills and bonds as collateral for repurchase transaction
- `17:58:55`     | "dimension": {
- `17:58:55`     | "key": "d",
- `17:58:55`     | "name": "Date"
- `17:58:55`     | },
- `17:58:55`     | "dateFormat": "daily",
- `17:58:55`     | "metadata": {
- `17:58:55`     | "unit": "Percent",
- `17:58:55`     | "frequency": "Business daily"
- `17:58:55`     | }
- `17:58:55`     | },
- `17:58:55`     | "V39079": {
- `17:58:55`     | "label": "Target for the overnight rate (business daily)",
- `17:58:55`     | "description": "Also called the policy interest rate, the average rate that the Bank of Canada wants to see in the market for overnight money market financing. (V39079)",
- `17:58:55`     | "dimension": {
- `17:58:55`     | "key": "d",
- `17:58:55`     | "name": "Date"
- `17:58:55`     | },
- `17:58:55`     | "dateFormat": "daily",
- `17:58:55`     | "metadata": {
- `17:58:55`     | "unit": "Percent",
- `17:58:55`     | "frequency": "Business daily"
- `17:58:55`     | }
- `17:58:55`     | }
- `17:58:55`     | },
- `17:58:55`     | "observations": [
- `17:58:55`     | {
- `17:58:55`     | "d": "2026-12-03",
- `17:58:55`     | "V39079": {
- `17:58:55`     | "v": "2.50"
- `17:58:55`     | },
- `17:58:55`     | "AVG.INTWO": {
- `17:58:55`     | "v": "2.5400"
- `17:58:55`     | ...
- `17:58:55`     | {
- `17:58:55`     | "terms": {
- `17:58:55`     | "url": "https://www.bankofcanada.ca/terms/"
- `17:58:55`     | },
- `17:58:55`     | "seriesDetail": {
- `17:58:55`     | "AVG.INTWO": {
- `17:58:55`     | "label": "Canadian Overnight Repo Rate Average (CORRA)",
- `17:58:55`     | "description": "A measure of the cost of overnight general collateral funding in Canadian dollars using Government of Canada treasury bills and bonds as collateral for repurchase transaction
- `17:58:55`     | "dimension": {
- `17:58:55`     | "key": "d",
- `17:58:55`     | "name": "Date"
- `17:58:55`     | },
- `17:58:55`     | "dateFormat": "daily",
- `17:58:55`     | "metadata": {
- `17:58:55`     | "unit": "Percent",
- `17:58:55`     | "frequency": "Business daily"
- `17:58:55`     | }
- `17:58:55`     | },
- `17:58:55`     | "V39079": {
- `17:58:55`     | "label": "Target for the overnight rate (business daily)",
- `17:58:55`     | "description": "Also called the policy interest rate, the average rate that the Bank of Canada wants to see in the market for overnight money market financing. (V39079)",
- `17:58:55`     | "dimension": {
- `17:58:55`     | "key": "d",
- `17:58:55`     | "name": "Date"
- `17:58:55`     | },
- `17:58:55`     | "dateFormat": "daily",
- `17:58:55`     | "metadata": {
- `17:58:55`     | "unit": "Percent",
- `17:58:55`     | "frequency": "Business daily"
- `17:58:55`     | }
- `17:58:55`     | }
- `17:58:55`     | },
- `17:58:55`     | "observations": [
- `17:58:55`     | {
- `17:58:55`     | "d": "2026-12-03",
- `17:58:55`     | "V39079": {
- `17:58:55`     | "v": "2.50"
- `17:58:55`     | },
- `17:58:55`     | "AVG.INTWO": {
- `17:58:55`     | "v": "2.5400"
- `17:58:55`     | }
- `17:58:55`     | },
- `17:58:55`     | {
- `17:58:55`     | "d": "2026-12-02",
- `17:58:55`     | "V39079": {
- `17:58:55`     | "v": "2.50"
- `17:58:55`     | },
- `17:58:55`     | "AVG.INTWO": {
- `17:58:55`     | "v": "2.5500"
- `17:58:55`     | }
- `17:58:55`     | },
- `17:58:55`     | {
- `17:58:55`     | "d": "2026-12-01",
- `17:58:55`     | "V39079": {
- `17:58:55`     | "v": "2.50"
- `17:58:55`     | },
- `17:58:55`     | "AVG.INTWO": {
- `17:58:55`     | "v": "2.5500"
- `17:58:55`     | }
- `17:58:55`     | },
- `17:58:55`     | {
- `17:58:55`     | "d": "2026-11-30",
- `17:58:55`     | "V39079": {
- `17:58:55`     | "v": "2.50"
- `17:58:55`     | },
- `17:58:55`     | "AVG.INTWO": {
- `17:58:55`     | "v": "2.5400"
- `17:58:55`     | }
- `17:58:55`     | }
- `17:58:55`     | ]
- `17:58:55`     | }
- `17:58:55` the series' first days: HTTP 200, application/json; charset=utf-8, 12,023 bytes, 574 lines
- `17:58:55`     | {
- `17:58:55`     | "terms": {
- `17:58:55`     | "url": "https://www.bankofcanada.ca/terms/"
- `17:58:55`     | },
- `17:58:55`     | "seriesDetail": {
- `17:58:55`     | "AVG.INTWO": {
- `17:58:55`     | "label": "Canadian Overnight Repo Rate Average (CORRA)",
- `17:58:55`     | "description": "A measure of the cost of overnight general collateral funding in Canadian dollars using Government of Canada treasury bills and bonds as collateral for repurchase transaction
- `17:58:55`     | ...
- `17:58:55`     | }
- `17:58:55`     | ]
- `17:58:55`     | }
## 6. Cleveland Fed - systemic risk indicator

- `17:58:56` the indicator's page: HTTP 200, 177,104 bytes; matching links 2: /assets/dist/cfed/favicon/webmanifest.json | /-/media/project/clevelandfedtenant/clevelandfedsite/indicators-and-data/systemic-risk-indicators/<long token>.xlsx
## 7. what the bucket holds for four things asked about

- `17:58:56` data/fdic (1): -bankfind.json 12-06 34,744
- `17:58:56` data/warm/fdic (18): -bankfind/_last-check.json 12-06 43; -bankfind/series/SYS_ASSETS_TN.json.gz 12-06 350; -bankfind/series/SYS_BROKERED_SHARE.json.gz 12-06 334; -bankfind/series/SYS_CRE_TO_TIER1.json.gz 12-06 338; -bankfind/series/SYS_DEPOSITS_TN.json.gz 12-06 361; -bankfind/series/SYS_EQUITY_TO_ASSETS.json.gz 12-06 314; -bankfind/series/SYS_HTM_LOSS_BN.json.gz 12-06 355; -bankfind/series/SYS_HTM_LOSS_TO_EQUITY.json.gz 12-06 368; -bankfind/series/SYS_NONCURRENT_RATIO.json.gz 12-06 317; -bankfind/series/SYS_N_BANKS.json.gz 12-06 319; -bankfind/series/SYS_N_CRE_GT300_TIER1.json.gz 12-06 318; -bankfind/series/SYS_N_HTM_LOSS_GT50_EQUITY.json.gz 12-06 307; -bankfind/series/SYS_N_UNINSURED_GT50_1BN.json.gz 12-06 336; -bankfind/series/SYS_UNINSURED_SHARE.json.gz 12-06 372; -bankfind/series/SYS_WHOLESALE_TO_ASSETS.json.gz 12-06 342; -bankfind/src/financials_20260630.json 11-24 2,268,209; -bankfind/src/financials_20260930.json 12-06 2,249,123; -bankfind/state.json 12-06 933
- `17:58:56` data/bank-fragility (0): 
- `17:58:56` data/warm/boj-full/_state/ (23): api_BP01.json 12-06 300,446; api_BS01.json 12-06 647; api_BS02.json 12-06 31,826; api_FF.json 12-06 735,115; api_FM01.json 12-06 186; api_FM02.json 12-06 1,032; api_FM03.json 12-06 394; api_FM08.json 12-06 858; api_IR01.json 12-06 147; api_IR02.json 12-06 2,045; api_IR03.json 12-06 2,816; api_IR04.json 12-06 1,195; api_LA01.json 12-06 97,190; api_MD01.json 12-06 353; api_MD02.json 12-06 2,693; api_MD11.json 12-06 14,264; api_MD12.json 12-06 42,357; api_MD13.json 12-06 678; api_PR01.json 12-06 668,835; api_PR02.json 12-06 58,618; api_PR03.json 12-06 582,076; api_PS01.json 12-06 232; state.json 12-06 2,909,262
- `17:58:56` data/warm/finra-full/src/ (8): otcMarket__blocksSummary.jsonl.gz 08-25 242,620; otcMarket__consolidatedShortInterest.jsonl.gz 08-25 168,098,633; otcMarket__monthlyDownloadDetails.jsonl.gz 08-25 3,757; otcMarket__monthlySummary.jsonl.gz 08-25 218,517,865; otcMarket__otcBlocksSummary.jsonl.gz 08-25 251,848; otcMarket__regShoDaily.jsonl.gz 08-25 97,549,419; otcMarket__weeklyDownloadDetails.jsonl.gz 08-25 21,718; otcMarket__weeklySummary.jsonl.gz 08-25 215,451,611
- `17:58:56` data/warm/fiscaldata-full/src/ (33): <long token>.jsonl.gz 12-05 852,037; v1_accounting_dts_debt_subject_to_limit.jsonl.gz 12-05 369,427; <long token>.jsonl.gz 12-05 12,946,243; v1_accounting_dts_federal_tax_deposits.jsonl.gz 11-30 742,827; <long token>.jsonl.gz 12-05 286,523; <long token>.jsonl.gz 12-05 30,652; <long token>.jsonl.gz 12-05 198,447; <long token>.jsonl.gz 12-05 1,410,617; <long token>.jsonl.gz 11-30 358,276; v1_accounting_mts_mts_table_1.jsonl.gz 11-30 46,793; v1_accounting_mts_mts_table_2.jsonl.gz 11-30 79,262; v1_accounting_mts_mts_table_3.jsonl.gz 11-30 432,099; v1_accounting_mts_mts_table_4.jsonl.gz 11-30 546,436; v1_accounting_mts_mts_table_5.jsonl.gz 11-30 8,114,112; v1_accounting_mts_mts_table_6.jsonl.gz 11-30 473,677; v1_accounting_mts_mts_table_7.jsonl.gz 11-30 1,575,719; v1_accounting_mts_mts_table_8.jsonl.gz 11-30 242,452; v1_accounting_mts_mts_table_9.jsonl.gz 11-30 171,510; v1_accounting_od_auctions_query.jsonl.gz 11-30 1,833,512; v1_accounting_od_rates_of_exchange.jsonl.gz 12-01 425,378; v1_accounting_od_slgs_securities.jsonl.gz 12-05 803,226; v1_debt_mspd_mspd_table_1.jsonl.gz 12-05 112,404; v1_debt_mspd_mspd_table_2.jsonl.gz 12-05 54,048; v1_debt_mspd_mspd_table_3.jsonl.gz 12-05 8,603,842; v1_debt_mspd_mspd_table_4.jsonl.gz 12-05 22,187; v1_debt_mspd_mspd_table_5.jsonl.gz 12-05 2,910,655; v2_accounting_od_avg_interest_rates.jsonl.gz 12-05 42,075; v2_accounting_od_debt_outstanding.jsonl.gz 11-30 4,528; v2_accounting_od_debt_to_penny.jsonl.gz 12-05 249,010; v2_accounting_od_gift_contributions.jsonl.gz 12-05 5,053; v2_accounting_od_gold_reserve.jsonl.gz 12-03 8,476; v2_accounting_od_interest_expense.jsonl.gz 12-05 141,045; v2_debt_tror.jsonl.gz 11-30 2,091,243
- `17:58:57` the BoJ bank's state files (23 read): names with forward / swap / basis: 0
- `17:58:57` data/ici-flows.json: call=None; calls_eligible=False; contract=ici-research.v1; decision={2}; dependency_graph={2}; duration_s=None; execution_eligible=False; forecast_qualified=False; generated_at=2026-11-21T21:08:22.353454+00:00; limitations=[5]; long_term={4}; method=Every published table cell retained with its unit, observati; mmf={14}; original_arithmetic_checks={7}; portfolio_consequences={2}; predecessors={3}; provisional=True; quality={4}; reconciliation={2}; regime=None; replay={2}; signal=None
- `17:58:57` data/treasury-noise.json: engine=justhodl-treasury-noise; ok=False; error=no CMT data; generated_at=2026-12-05T13:30:13.462110+00:00
- `17:58:58` data/fed-collateral.json: engine=fed-collateral; version=1.0.0; generated_at=2026-12-06T13:31:03.963116+00:00; reads=[2]; securities_lending={4}; ambs={3}
- `17:58:58` data/warm/finra-full/manifest.json: as_of=2026-12-06T02:29:28+00:00; engine=justhodl-finra-full; version=1.0.0; datasets_catalog=9; datasets_banked=8; rows=22212147; mb=700.1; invalid_named=10; failures=11; phase=COMPLETE; note=complete FINRA Query API warehouse: every discovered dataset
