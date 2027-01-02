# 7185 - the IPO and one-minute folders of the FMP bank, and Massive's IPO answer (read-only), 2026-12-03T00:27+00:00

**Status:** success  
**Duration:** 1.9s  
**Finished:** 2026-12-03T00:27:40+00:00  

## Log
## data/warm/fmp/ipos-calendar/

- `00:27:38` 218 objects, 0.3 MB; first ipos-calendar/2000-01.json.gz; last ipos-calendar/2026-12.json.gz; newest written ipos-calendar/2026-12.json.gz at 2026-12-02 23:31
- `00:27:38` the ten newest by name: ['ipos-calendar/2017-06.json.gz', 'ipos-calendar/2017-07.json.gz', 'ipos-calendar/2017-08.json.gz', 'ipos-calendar/2017-09.json.gz', 'ipos-calendar/2017-10.json.gz', 'ipos-calendar/2017-11.json.gz', 'ipos-calendar/2017-12.json.gz', 'ipos-calendar/2026-10.json.gz', 'ipos-calendar/2026-11.json.gz', 'ipos-calendar/2026-12.json.gz']
- `00:27:38` rows 10; fields ['actions', 'company', 'daa', 'date', 'dealSize', 'exchange', 'marketCap', 'priceRange', 'shares', 'symbol']
- `00:27:38` two rows: [{"symbol": "CPQI", "date": "2026-12-02", "daa": "2026-12-02T05:00:00.000Z", "company": "Counterpoint Quantitative International Equity ETF", "exchange": "NYSE", "actions": "Priced", "shares": null, "priceRange": null, "dealSize": null, "marketCap": null}, {"symbol": "RACV", "date": "2026-12-02", "daa": "2026-12-02T05:00:00.000Z", "company": "Research Alliance Corporation V", "exchange": "NASDAQ", "actions": "Priced", "shares": 6200000, "priceRange": null, "dealSize": 62000000, "marketCap": null}]
## data/warm/fmp/historical-chart-1min/

- `00:27:39` 1134 objects, 5.3 MB; first historical-chart-1min/AAAU/2026-10/2026-10-19.json.gz; last historical-chart-1min/SSB/2026-10/2026-10-23.json.gz; newest written historical-chart-1min/RSSB/2026-10/2026-10-20.json.gz at 2026-10-25 23:26
- `00:27:39` the ten newest by name: ['historical-chart-1min/SONY/2026-10/2026-10-22.json.gz', 'historical-chart-1min/SONY/2026-10/2026-10-23.json.gz', 'historical-chart-1min/SPY/2026-10/2026-10-20.json.gz', 'historical-chart-1min/SPY/2026-10/2026-10-21.json.gz', 'historical-chart-1min/SPY/2026-10/2026-10-22.json.gz', 'historical-chart-1min/SPY/2026-10/2026-10-23.json.gz', 'historical-chart-1min/SSB/2026-10/2026-10-20.json.gz', 'historical-chart-1min/SSB/2026-10/2026-10-21.json.gz', 'historical-chart-1min/SSB/2026-10/2026-10-22.json.gz', 'historical-chart-1min/SSB/2026-10/2026-10-23.json.gz']
- `00:27:39` rows 300; fields ['close', 'date', 'high', 'low', 'open', 'volume']
- `00:27:39` two rows: [{"date": "2026-10-20 15:59:00", "open": 29.96, "low": 29.92, "high": 29.96, "close": 29.92, "volume": 0}, {"date": "2026-10-20 15:58:00", "open": 29.99, "low": 29.99, "high": 29.99, "close": 29.99, "volume": 930}]
## data/warm/fmp/ipos-disclosure/

- `00:27:39` 110 objects, 1.4 MB; first ipos-disclosure/2016-06.json.gz; last ipos-disclosure/2026-12.json.gz; newest written ipos-disclosure/2026-12.json.gz at 2026-12-02 23:31
- `00:27:39` the ten newest by name: ['ipos-disclosure/2026-03.json.gz', 'ipos-disclosure/2026-04.json.gz', 'ipos-disclosure/2026-05.json.gz', 'ipos-disclosure/2026-06.json.gz', 'ipos-disclosure/2026-07.json.gz', 'ipos-disclosure/2026-08.json.gz', 'ipos-disclosure/2026-09.json.gz', 'ipos-disclosure/2026-10.json.gz', 'ipos-disclosure/2026-11.json.gz', 'ipos-disclosure/2026-12.json.gz']
## data/warm/fmp/ipos-prospectus/

- `00:27:39` 144 objects, 1.0 MB; first ipos-prospectus/2015-01.json.gz; last ipos-prospectus/2026-12.json.gz; newest written ipos-prospectus/2026-12.json.gz at 2026-12-02 23:31
- `00:27:39` the ten newest by name: ['ipos-prospectus/2026-03.json.gz', 'ipos-prospectus/2026-04.json.gz', 'ipos-prospectus/2026-05.json.gz', 'ipos-prospectus/2026-06.json.gz', 'ipos-prospectus/2026-07.json.gz', 'ipos-prospectus/2026-08.json.gz', 'ipos-prospectus/2026-09.json.gz', 'ipos-prospectus/2026-10.json.gz', 'ipos-prospectus/2026-11.json.gz', 'ipos-prospectus/2026-12.json.gz']
## Massive's IPO calendar

- `00:27:40` /vX/reference/ipos?limit=3&order=desc&sort=listing_date -> 3 rows; envelope fields ['next_url', 'request_id', 'results', 'status']; row fields ['announced_date', 'currency_code', 'final_issue_price', 'highest_offer_price', 'ipo_status', 'issuer_name', 'last_updated', 'lot_size', 'lowest_offer_price', 'max_shares_offered', 'primary_exchange', 'security_description', 'security_type', 'shares_outstanding', 'ticker', 'total_offer_size']
- `00:27:40`    statuses ['direct_listing_process', 'pending']
- `00:27:40`    a row (identifiers left out): {"ticker": "ZACAU", "last_updated": "2026-12-01", "announced_date": "2026-11-09", "issuer_name": "ZA Acquisition Corp. I", "currency_code": "USD", "final_issue_price": 10.0, "max_shares_offered": 7500000, "lowest_offer_price": 10.0, "highest_offer_price": 10.0, "total_offer_size": 75000000.0, "primary_exchange": "XNAS", "shares_outstanding": 7671750, "security_type": "SP", "lot_size": 100, "security_description": "Units 1 Ord Class A  1 Rts", "ipo_status": "pending"}
- `00:27:40`    a row (identifiers left out): {"ticker": "HFRT", "last_updated": "2026-12-01", "announced_date": "2026-11-06", "issuer_name": "Hifortune Holdings Inc.", "currency_code": "USD", "max_shares_offered": 1200000, "lowest_offer_price": 1.0, "highest_offer_price": 1.0, "total_offer_size": 1200000.0, "primary_exchange": "OTCM", "shares_outstanding": 11200000, "security_type": "CS", "lot_size": 100, "security_description": "Ordinary Shares", "ipo_status": "pending"}
- `00:27:40` /vX/reference/ipos?limit=1000&listing_date.gte=2026-11-01&order=asc&sort=listing_date -> 8 rows; envelope fields ['request_id', 'results', 'status']; row fields ['announced_date', 'currency_code', 'final_issue_price', 'highest_offer_price', 'ipo_status', 'isin', 'issuer_name', 'last_updated', 'listing_date', 'lot_size', 'lowest_offer_price', 'max_shares_offered', 'primary_exchange', 'security_description', 'security_type', 'shares_outstanding', 'ticker', 'total_offer_size', 'us_code']
- `00:27:40`    statuses ['history', 'new', 'pending']
- `00:27:40`    a row (identifiers left out): {"ticker": "NXXT", "last_updated": "2026-11-12", "listing_date": "2026-11-12", "issuer_name": "NextNRG Inc.", "currency_code": "USD", "final_issue_price": 4.0, "max_shares_offered": 6250000, "lowest_offer_price": 4.0, "highest_offer_price": 4.0, "total_offer_size": 25000000.0, "primary_exchange": "OTCM", "shares_outstanding": 25000000, "security_type": "CS", "lot_size": 100, "security_description": "Ordinary Shares", "ipo_status": "history"}
- `00:27:40`    a row (identifiers left out): {"ticker": "MDRN", "last_updated": "2026-11-16", "announced_date": "2023-06-09", "listing_date": "2026-11-13", "issuer_name": "Modern Mining Technology Corp", "currency_code": "USD", "final_issue_price": 4.25, "max_shares_offered": 9411764, "lowest_offer_price": 4.5, "highest_offer_price": 5.5, "total_offer_size": 39999997.0, "primary_exchange": "XASE", "shares_outstanding": 14963964, "security_type": "CS", "lot_size": 100, "security_description": "Ordinary Shares", "ipo_status": "history"}
- `00:27:40` ✅ read
