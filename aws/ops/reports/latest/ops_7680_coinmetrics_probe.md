# ops 7680 - Coin Metrics community probe

**Status:** success  
**Duration:** 5.6s  
**Finished:** 2026-12-13T04:35:03+00:00  

## Data

| done |
|---|
| 1 |

## Log
## catalog-v2/asset-metrics?page_size=10000

- `04:34:58` status 200, 6418416 bytes, 0.8 s, rate headers {'x-ratelimit-plan': 'download', 'x-ratelimit-limit': '6000, 6000;w=20;comment="sliding window"', 'x-ratelimit-remaining': '5999', 'x-ratelimit-reset': '20'}
- `04:34:58` rows 3637, next_page False
- `04:34:58` first row: {"asset": "00", "metrics": [{"metric": "volume_reported_spot_usd_1d", "frequencies": [{"frequency": "1d", "min_time": "2026-07-08T00:00:00.000000000Z", "max_time": "2026-12-12T00:00:00.000000000Z", "community": true}]}]}
- `04:34:58` assets 3637, distinct metrics 32, asset-metric-frequency 44828, daily 14900
- `04:34:58` btc metrics: 31, sample ['AdrActCnt', 'AdrBalCnt', 'AssetCompletionTime', 'AssetEODCompletionTime', 'BlkCnt', 'CapMVRVCur', 'CapMrktCurUSD', 'CapMrktEstUSD', 'FeeTotNtv', 'FlowInExNtv', 'FlowInExUSD', 'FlowOutExNtv', 'FlowOutExUSD', 'HashRate', 'IssTotNtv', 'IssTotUSD', 'PriceBTC', 'PriceUSD', 'ROI1yr', 'ROI30d', 'ReferenceRate', 'ReferenceRateETH', 'ReferenceRateEUR', 'ReferenceRateUSD', 'SplyCur', 'SplyExNtv', 'SplyExUSD', 'SplyExpFut10yr', 'TxCnt', 'TxTfrCnt', 'volume_reported_spot_usd_1d']
## catalog/asset-metrics

- `04:34:59` status 200, 472120 bytes, 0.6 s, rate headers {'x-ratelimit-plan': 'download', 'x-ratelimit-limit': '6000, 6000;w=20;comment="sliding window"', 'x-ratelimit-remaining': '5998', 'x-ratelimit-reset': '20'}
- `04:34:59` rows 32, next_page False
- `04:34:59` first row: {"metric": "AdrActCnt", "full_name": "Addresses, active, count", "description": "The sum count of unique addresses that were active in the network (either as a recipient or originator of a ledger change) that interval. All parties in a ledger change action (recipients and originators) are counted. Individual addresses are not double-counted if previously active.", "product": "Network Data", "category": "Addresses", "subcategory": "Active", "unit": "Addresses", "data_type": "bigint", "type": "Sum", "frequencies": [{"frequency": "1d", "assets": ["1inch", "aave", "ada", "ae_eth", "aion_eth", "algo", "alpha", "ant", "avaxc", "avaxp", "avaxx", "bal", "bat", "bch", "bnb", "bnb_eth", "bsv", "btc", "btg", "btm_eth", "buidl_eth", "busd", "comp", "cro", "crv", "crvusd_eth", "cvc", "dai", "dash", "dcr", "dgb", "doge", "dot", "drgn", "elf", "eos", "eos_eth", "etc", "eth", "eurc_eth", "eurcv_eth", "f
## reference-data/asset-metrics?page_size=10000

- `04:35:01` status 200, 1047825 bytes, 2.9 s, rate headers {'x-ratelimit-plan': 'download', 'x-ratelimit-limit': '6000, 6000;w=20;comment="sliding window"', 'x-ratelimit-remaining': '5999', 'x-ratelimit-reset': '20'}
- `04:35:02` rows 1821, next_page False
- `04:35:02` first row: {"metric": "AdrAct30dCnt", "full_name": "Addresses, active, monthly, count", "description": "The sum count of unique addresses that were active in the network (either as a recipient or originator of a ledger change) in the trailing 30 days up to the end of that interval. All parties in a ledger change action (recipients and originators) are counted. Individual addresses are not double-counted if previously active.", "product": "Network Data", "category": "Addresses", "subcategory": "Active", "unit": "Addresses", "data_type": "bigint", "type": "Sum", "display_name": "Active Monthly Addr Cnt", "docs_url": "https://docs.coinmetrics.io/network-data/network-data-overview/addresses/active-addresses"}
## catalog-v2/exchange-metrics?page_size=10000

- `04:35:02` status 200, 11 bytes, 0.1 s, rate headers {'x-ratelimit-plan': 'download', 'x-ratelimit-limit': '6000, 6000;w=20;comment="sliding window"', 'x-ratelimit-remaining': '5997', 'x-ratelimit-reset': '20'}
- `04:35:02` rows 0, next_page False
## catalog-v2/market-metrics?page_size=100

- `04:35:02` status 200, 11 bytes, 0.1 s, rate headers {'x-ratelimit-plan': 'download', 'x-ratelimit-limit': '6000, 6000;w=20;comment="sliding window"', 'x-ratelimit-remaining': '5997', 'x-ratelimit-reset': '20'}
- `04:35:02` rows 0, next_page False
## catalog-v2/index-candles?page_size=100

- `04:35:02` status 403, 109 bytes, 0.1 s, rate headers {'x-ratelimit-plan': 'download', 'x-ratelimit-limit': '6000, 6000;w=20;comment="sliding window"', 'x-ratelimit-remaining': '5996', 'x-ratelimit-reset': '20'}
- `04:35:02` rows 0, next_page False
## history sample

- `04:35:02` status 200 1249142 bytes 0.7 s
- `04:35:02` rows 6553 first {'asset': 'btc', 'time': '2009-01-03T00:00:00.000000000Z', 'AdrActCnt': '0', 'CapMrktCurUSD': None, 'HashRate': None, 'PriceUSD': None} last {'asset': 'btc', 'time': '2026-12-12T00:00:00.000000000Z', 'AdrActCnt': '608174', 'CapMrktCurUSD': '957275554013.416356275032570512', 'HashRate': '1056844347.7071378864145699999307007830354083632', 'PriceUSD': '47567.5777922092'} next False
- `04:35:03` three assets: status 200 277479 bytes 0.2 s
