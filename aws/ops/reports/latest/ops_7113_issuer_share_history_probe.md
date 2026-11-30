# 7113 - issuers' own histories of shares outstanding: what answers (read-only)

**Status:** success  
**Duration:** 28.7s  
**Finished:** 2026-11-30T19:49:21+00:00  

## Data

| read_only |
|---|
| True |

## Log
## 1. State Street: the NAV history workbook

- `19:48:53`   SPY  HTTP 200, 279429 bytes; 5943 rows; the lines above the table [['Fund Name:', 'State Street® SPDR® S&P 500® ETF Trust'], ['Ticker Symbol:', 'SPY']]
- `19:48:53`        columns ['Date', 'NAV', 'Shares Outstanding', 'Total Net Assets']
- `19:48:53`        dated rows 5797; newest ['27-Nov-2026', '728.140359', '1.066682116E9', '7.7669429866231E11']; oldest ['Before investing in a ', '', '', '', '', '']
- `19:48:53`   BIL  HTTP 200, 224632 bytes; 5065 rows; the lines above the table [['Fund Name:', 'State Street® SPDR® Bloomberg 1-3 Month '], ['Ticker Symbol:', 'BIL']]
- `19:48:53`        columns ['Date', 'NAV', 'Shares Outstanding', 'Total Net Assets']
- `19:48:53`        dated rows 4919; newest ['27-Nov-2026', '91.66338', '5.68804503E8', '5.213854322859E10']; oldest ['Before investing in a ', '', '', '', '', '']
- `19:48:53`   XLK  HTTP 200, 269954 bytes; 5943 rows; the lines above the table [['Fund Name:', 'State Street® Technology Select Sector S'], ['Ticker Symbol:', 'XLK']]
- `19:48:53`        columns ['Date', 'NAV', 'Shares Outstanding', 'Total Net Assets']
- `19:48:53`        dated rows 5797; newest ['27-Nov-2026', '160.021928', '6.79111794E8', '1.086727786299E11']; oldest ['Before investing in a ', '', '', '', '', '']
- `19:48:54`   GLD  HTTP 200, 266969 bytes; 5735 rows; the lines above the table [['Fund Name:', 'SPDR® Gold Shares'], ['Ticker Symbol:', 'GLD®']]
- `19:48:54`        columns ['Date', 'NAV', 'Shares Outstanding', 'Total Net Assets']
- `19:48:54`        dated rows 5588; newest ['27-Nov-2026', '332.980175', '3.606E8', '1.2007265117679E11']; oldest ['Before investing in a ', '', '', '', '', '']
## 2. Invesco: its price service asked for a span

- `19:48:54`   HTTP 200    517 bytes  prices?idType=ticker&variationType=priceListing&productType=ETF                fields ['30dayAverageTradingVolume', 'bidAskMidpoint', 'bidAskMidpointPremiumDiscount', 'bidAskMidpointPremiumDiscountPercentage', 'closingPrice', 'currency', 'effectiveDate', 'marketValue', 'medianBidAskSpread', 'nav', 'oneDayNetAssetValueChangePercent', 'openingPrice', 'openingPriceEffectiveBusinessDate', 'previousDayTradingVolume', 'sharesOutstanding']; lists {}
- `19:48:55`   HTTP 200    517 bytes  prices?idType=ticker&variationType=priceListing&productType=ETF&startDate=2026 fields ['30dayAverageTradingVolume', 'bidAskMidpoint', 'bidAskMidpointPremiumDiscount', 'bidAskMidpointPremiumDiscountPercentage', 'closingPrice', 'currency', 'effectiveDate', 'marketValue', 'medianBidAskSpread', 'nav', 'oneDayNetAssetValueChangePercent', 'openingPrice', 'openingPriceEffectiveBusinessDate', 'previousDayTradingVolume', 'sharesOutstanding']; lists {}
- `19:48:56`   HTTP 200    517 bytes  prices?idType=ticker&variationType=priceListing&productType=ETF&fromDate=2026- fields ['30dayAverageTradingVolume', 'bidAskMidpoint', 'bidAskMidpointPremiumDiscount', 'bidAskMidpointPremiumDiscountPercentage', 'closingPrice', 'currency', 'effectiveDate', 'marketValue', 'medianBidAskSpread', 'nav', 'oneDayNetAssetValueChangePercent', 'openingPrice', 'openingPriceEffectiveBusinessDate', 'previousDayTradingVolume', 'sharesOutstanding']; lists {}
- `19:48:56`   HTTP 400      0 bytes  prices?idType=ticker&variationType=historical&productType=ETF                  
- `19:48:57`   HTTP 400      0 bytes  prices?idType=ticker&variationType=navHistory&productType=ETF                  
- `19:48:58`   HTTP 501      0 bytes  prices/historical?idType=ticker&productType=ETF                                
- `19:48:58`   HTTP 501      0 bytes  historicalPrices?idType=ticker&productType=ETF                                 
- `19:48:58`   HTTP 501      0 bytes  historical-prices?idType=ticker&productType=ETF                                
- `19:48:59`   HTTP 501      0 bytes  priceHistory?idType=ticker&productType=ETF                                     
- `19:49:00`   HTTP 200 2362257 bytes  navs?idType=ticker&productType=ETF                                             list of 3688; first ['bidAskMidpoint', 'bidAskMidpointPremiumDiscount', 'bidAskMidpointPremiumDiscountPercentage', 'bookValue', 'closingPrice', 'currencyCode', 'effectiveDate', 'marketToBookValueRatio', 'marketValue', 'marketValueNAV', 'netAssetValue', 'oneDayNetAssetValueChange', 'oneDayNetAssetValueChangePercent', 'openingPrice']
- `19:49:01`   HTTP 200    517 bytes  prices?idType=ticker&variationType=priceListing&productType=ETF&period=3M      fields ['30dayAverageTradingVolume', 'bidAskMidpoint', 'bidAskMidpointPremiumDiscount', 'bidAskMidpointPremiumDiscountPercentage', 'closingPrice', 'currency', 'effectiveDate', 'marketValue', 'medianBidAskSpread', 'nav', 'oneDayNetAssetValueChangePercent', 'openingPrice', 'openingPriceEffectiveBusinessDate', 'previousDayTradingVolume', 'sharesOutstanding']; lists {}
- `19:49:01`   HTTP 501      0 bytes  sharesOutstanding?idType=ticker&productType=ETF                                
- `19:49:02`   HTTP 501      0 bytes  ?idType=ticker&productType=ETF                                                 
## 3. First Trust

- `19:49:02`   the holdings page read each day: HTTP 200, 343025 bytes; neither net assets nor shares outstanding on it
- `19:49:02`   EtfNavHistory.aspx         HTTP 404, 0 bytes; ; links about history or downloads 
- `19:49:03`   EtfNAVHistory.aspx         HTTP 404, 0 bytes; ; links about history or downloads 
- `19:49:03`   NavHistory.aspx            HTTP 404, 0 bytes; ; links about history or downloads 
- `19:49:03`   EtfHistoricalNav.aspx      HTTP 404, 0 bytes; ; links about history or downloads 
- `19:49:03`   EtfPremiumDiscount.aspx    HTTP 404, 0 bytes; ; links about history or downloads 
- `19:49:05`   EtfSummary.aspx            HTTP 200, 2206977 bytes; ['Outstanding Shares -> 18,800,002 Daily Volume 62,671 Average 30-Day Daily Volume ', 'Total Net Assets -> $4,827,449,138 Outstanding Shares 18,800,002 Daily Volume 6', 'Net Assets -> $4,827,449,138 Outstanding Shares 18,800,002 Daily Volume 6']; links about history or downloads []
## 4. VanEck and Global X, read the way a browser does

- `19:49:11`   VanEck SMH     HTTP 200, 285087 bytes: ['Shares Outstanding ->. The NAV is not necessarily the same as the ETF’s market va', 'Total Net Assets -> $ 58.78B as of November 27, 2026 Total Expense Ratio * Van ', 'Net Assets -> $ 58.78B as of November 27, 2026 Total Expense Ratio * Van ']; names in the page ['Total Net Assets', 'shares outstanding']
- `19:49:13`   VanEck SMH     HTTP 200, 285113 bytes: ['Shares Outstanding ->. The NAV is not necessarily the same as the ETF’s market va', 'Total Net Assets -> $ 58.78B as of November 27, 2026 Total Expense Ratio * Van ', 'Net Assets -> $ 58.78B as of November 27, 2026 Total Expense Ratio * Van ']; names in the page ['Total Net Assets', 'shares outstanding']
- `19:49:15`   Global X BOTZ  HTTP 429, 0 bytes: ; names in the page 
## 5. Vanguard's advisers' page; Nasdaq's summary of an ETF

- `19:49:16`   Vanguard advisers' page VOO: HTTP 200, 161676 bytes; []; names in the page ['shares outstanding']
- `19:49:16`   advisors.vanguard.com/web/ecs/fpp-fas-product-details/price/daily-nav-history/0968       HTTP 404, 0 bytes []
- `19:49:16`   investor.vanguard.com/vmf/api/VOO/price/history                                          HTTP 404, 0 bytes []
- `19:49:16`   investor.vanguard.com/vmf/api/VOO/fund-data                                              HTTP 404, 0 bytes []
- `19:49:16`   investor.vanguard.com/vmf/api/VOO/portfolio                                              HTTP 404, 0 bytes []
- `19:49:16`   investor.vanguard.com/vmf/api/VOO/shares-outstanding                                     HTTP 404, 0 bytes []
- `19:49:17`   investor.vanguard.com/vmf/api/VOO/characteristic                                         HTTP 200, 1849 bytes ['equityCharacteristic.fund.shareClassTotalNetAssets=$1.0 trillion', 'equityCharacteristic.fund.shareClassTotalNetAssetsDate=2026-10-31T00:00:00-04:00', 'equityCharacteristic.fund.totalNetAssets=$1.7 trillion', 'equityCharacteristic.fund.totalNetAssetsDate=2026-10-31T00:00:00-04:00']
- `19:49:19`   Nasdaq summary VOO   HTTP 200: {'TodayHighLow': '$675.85/$669.93', 'ShareVolume': '6,443,095.312831', 'FiftyDayAvgDailyVol': 'N/A', 'PreviousClose': '$669.79', 'FiftTwoWeekHighLow': '$718.47/$578.46', 'MarketCap': '65,415,299,000', 'Alpha': 'N/A', 'WeightedAlpha': 'N/A', 'Beta': 'N/A', 'StandardDeviation': 'N/A', 'AvgDailyVol20Days': 'N/A', 'AvgDailyVol65Days': 'N/A', 'AUM': 'N/A', 'ExpenseRatio': 'N/A'}
- `19:49:21`   Nasdaq summary SCHD  HTTP 200: {'TodayHighLow': '$35.75/$35.4099', 'ShareVolume': '20,599,971.358811', 'FiftyDayAvgDailyVol': 'N/A', 'PreviousClose': '$35.67', 'FiftTwoWeekHighLow': '$36.38/$27.205', 'MarketCap': '1,576,453,080', 'Alpha': 'N/A', 'WeightedAlpha': 'N/A', 'Beta': 'N/A', 'StandardDeviation': 'N/A', 'AvgDailyVol20Days': 'N/A', 'AvgDailyVol65Days': 'N/A', 'AUM': 'N/A', 'ExpenseRatio': 'N/A'}
