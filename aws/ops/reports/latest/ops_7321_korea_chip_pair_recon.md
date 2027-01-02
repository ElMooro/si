# ops 7321 - the Korea chip pair: what it reads and why it is empty (read only)

**Status:** success  
**Duration:** 17.9s  
**Finished:** 2026-12-07T15:02:49+00:00  

## Log
- `15:02:31` now 2026-12-07 15:02 UTC, day 7 of the month
## 1. the Asia leads document, Korea

- `15:02:31` version 1.5.0, generated 2026-12-07T14:01; top keys ['calls_eligible', 'compiler_sha256', 'contract', 'disclaimer', 'elapsed_s', 'elapsed_status', 'engine', 'execution_eligible', 'forecast_qualified', 'generated_at', 'korea_exports', 'korea_flash', 'korea_flash_tape', 'legacy_calculation', 'measurement_review', 'methodology', 'portfolio_action', 'publication_context', 'quality', 'research_limits', 'siblings', 'sizing_eligible', 'sources', 'taiwan_company_sales', 'taiwan_exports', 'taiwan_orders', 'version']
- `15:02:31` korea_exports keys: ['calls_eligible', 'chg_3m_pct', 'definition_status', 'error', 'execution_eligible', 'forecast_qualified', 'frequency', 'history_24m', 'history_24m_basis', 'label', 'last_period', 'last_value', 'measurement_status', 'n_obs', 'note', 'seasonal_adjustment', 'sizing_eligible', 'source', 'source_id', 'unit', 'yoy_pct']
- `15:02:31`     {"calls_eligible": false, "chg_3m_pct": 18.72510624441561, "definition_status": "reviewed_source_definition", "error": "no observations", "execution_eligible": false, "forecast_qualified": false, "frequency": "M", "history_24m": [{"p": "2024-10-01", "v": 57500190000.0}, {"p": "2024-11-01", "v": 56288630000.0}, {"p": "2024-12-01", "v": 61359250000.0}, {"p": "2025-01-01", "v": 49176980000.0}, {"p": "2025-02-01", "v": 52292300000.0}, {"p": "2025-03-01", "v": 58064560000.0}, {"p": "2025-04-01", "v": 58035740000.0}, {"p": "2025-05-01", "v": 57261060000.0}, {"p": "2025-06-01", "v": 59833800000.0}, {"p": "2025-07-01", "v": 60724320000.0}, {"p": "2025-08-01", "v": 58259330000.0}, {"p": "2025-09-01", "v": 65904120000.00001}, {"p": "2025-10-01", "v": 59511580000.0}, {"p": "2025-11-01", "v": 60752620000.0}, {"p": "2025-12-01", "v": 69513630000.0}, {"p": "2026-01-01", "v": 65843480000.0}, {"p": "2026-02-01", "v": 67640029999.99999}, {"p": "2026-03-01", "v": 87363610000.0}, {"p": "2026-04-01", "v": 85738050000.0}, {"p": "2026-05-01", "v": 87551330000.0}, {"p": "2026-06-01", "v": <account>.0}, {"p": "2026-07-01", "v": 99204920000.0}, {"p": "2026-08-01", "v": 98373700000.0}, {"p": "2026-09-01", "v": <account>.0}], "history_24m_basis": "Preserved legacy last-24-observed-row view; complete exact-
- `15:02:31` korea_flash keys: ['calls_eligible', 'error', 'execution_eligible', 'forecast_qualified', 'label', 'period', 'research_status', 'semis_usd_bn', 'semis_yoy_pct', 'sizing_eligible', 'source', 'total_usd_bn', 'total_yoy_pct', 'via']
- `15:02:31`     {"calls_eligible": false, "error": "no 수출입 현황 item on board", "execution_eligible": false, "forecast_qualified": false, "label": "Korea exports, 1st-20th of month (KCS provisional flash)", "period": null, "research_status": "retained_legacy_extraction_unqualified", "semis_usd_bn": null, "semis_yoy_pct": null, "sizing_eligible": false, "source": "https://www.customs.go.kr/kcs/na/ntt/selectNttList.do?mi=2889&bbsId=1362", "total_usd_bn": null, "total_yoy_pct": null, "via": "cf-edge /gov"}
- `15:02:31` korea_flash_tape keys: ['articles_scanned', 'calls_eligible', 'error', 'execution_eligible', 'forecast_qualified', 'label', 'latest', 'method', 'research_status', 'sizing_eligible', 'sources', 'validated_sample', 'validated_sample_status']
- `15:02:31`     {"articles_scanned": 67, "calls_eligible": false, "error": "no matching flash headline on tape yet", "execution_eligible": false, "forecast_qualified": false, "label": "Korea 1-20 day exports (news-tape parse)", "latest": null, "method": "news-tape", "research_status": "retained_legacy_extraction_unqualified", "sizing_eligible": false, "sources": [{"gnews": 67}, {"newsapi": 0}, {"fmp": 0}], "validated_sample": null, "validated_sample_status": "Legacy field name: an unverified prior-month news candidate, not external validation."}
- `15:02:32` the tape's kept file: written 2026-12-07T14:01, 0 hits
- `15:02:32`     kcs/flash-cache.json: not read (NoSuchKey)
## 2. the pair as boom stage published it

- `15:02:32` version 1.9.0, generated 2026-12-07T14:07; top keys ['breadth', 'calls_eligible', 'divergences', 'doctrine', 'execution_eligible', 'forecast_qualified', 'fred_measurements', 'generated_at', 'headline', 'history_preservation', 'macro', 'method', 'ok', 'pairs', 'portfolio_action', 'signals', 'signals_note', 'sizing_eligible', 'version']
- `15:02:32` KR-semis: {"canary": {"type": "GROWTH", "why": "memory pricing = tech demand pulse"}, "chokepoints": [{"name": "Taiwan Strait", "status": "NORMAL", "vs_baseline_pct": -3.9}, {"name": "Malacca Strait", "status": "NORMAL", "vs_baseline_pct": -5.1}], "context": {"air_cargo": -0.3, "industry_boom_score": 82.5}, "factor4": {"calls_eligible": false, "change_unit": "percentage_points", "comparison": "same_month_previous_calendar_year", "contract": "boom-fred-calendar.v1", "country": "US", "country_industry_mapping_qualified": false, "date": null, "execution_eligible": false, "forecast_qualified": false, "frequency": "monthly", "inherited_definition_qualified": false, "inherited_name": "Semiconductor capacity utilization", "level": null, "means": "No qualified inventory, supply, demand or investment inference.", "metadata": {"frequency": "Monthly", "frequency_short": "M", "id": "CAPUTLG3344S", "last_updated": "2026-11-24 11:07:36-06", "observation_end": "2026-10-01", "observation_start": "1972-01-01", "realtime_end": "2026-12-07", "realtime_start": "2026-12-07", "seasonal_adjustment": "Seasonally Adjusted", "seasonal_adjustment_short": "SA", "title": "Capacity Utilization: Manufacturing: Durable Goo
- `15:02:32` no day-by-day record in the document under 'history' (dict)
- `15:02:32` keys beside it: ['data/boom-stage.json']
## 3. the Asia trade bank's Korea lane

- `15:02:32` manifest: {"as_of": "2026-12-06T16:02:16+00:00", "version": "1.0.0", "hk_resources": 163, "cl_resources": 28, "kr_series": 0, "kr_status": "awaiting ECOS key (vault item key_hash=ecos, attr api_key) -- Bank of Korea StatisticSearch drains the moment it lands", "failures": 29}
## 4. official pages, one honest request each (status, type, size, title only)

- `15:02:34` Korea Customs Service trade statistics portal: status 200 | text/html; charset=utf-8 | 190863 bytes | title 관세청 수출입무역통계 | words {'수출': 70, 'export': 18}
- `15:02:38` Korea Customs Service statistics portal, English: status 200 | text/html; charset=utf-8 | 190863 bytes | title 관세청 수출입무역통계 | words {'수출': 70, 'export': 18}
- `15:02:40` Trade ministry, English site: status 200 | text/html;charset=UTF-8 | 67010 bytes | title Ministry of Trade, Industry and Resource | words {'export': 4}
- `15:02:42` Trade ministry, Korean site: status 200 | text/html;charset=UTF-8 | 160715 bytes | title 산업통상부 | words {'반도체': 2, '수출': 30}
- `15:02:45` Government press releases: status 200 | text/html;charset=UTF-8 | 225982 bytes | title 보도자료 | 브리핑룸 | 대한민국 정책브리핑 | words {}
- `15:02:48` National indicators, exports and imports: status 200 | text/html;charset=utf-8 | 245826 bytes | title 지표서비스 | e-나라지표 | words {'반도체': 1, '수출': 122}
- `15:02:49` UN Comtrade public preview, Korea HS 8542 monthly: status 200 | application/json; charset=utf-8 | 58 bytes | title None | words {} | json keys ['count', 'data', 'elapsedTime', 'error'], rows 0, first null
## Verdict

- `15:02:49` ✅ read only; the pair reads korea_flash_tape.latest = nothing
