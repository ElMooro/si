# ops 7548 - official lobbying source probe (read only)

**Status:** success  
**Duration:** 17.4s  
**Finished:** 2026-12-12T04:00:55+00:00  

## Log
## https://lda.senate.gov

- `04:00:37` /api/v1/filings/?filing_year=2026&filing_period=third_quarter&page_size=3 -> <urlopen error [Errno -2] Name or service not known>
- `04:00:41` /api/v1/filings/?filing_dt_posted_after=2026-11-01&page_size=3&ordering=-dt_posted -> <urlopen error [Errno -2] Name or service not known>
## https://lda.gov

- `04:00:46` /api/v1/filings/?filing_year=2026&filing_period=third_quarter&page_size=3 -> 200, count 27458, next True, headers {'Content-Type': 'application/json'}
- `04:00:46`   filing keys ['affiliated_organizations', 'client', 'conviction_disclosures', 'dt_posted', 'expenses', 'expenses_method', 'expenses_method_display', 'filing_document_content_type', 'filing_document_url', 'filing_period', 'filing_period_display', 'filing_type', 'filing_type_display', 'filing_uuid', 'filing_year', 'foreign_entities', 'income', 'lobbying_activities', 'posted_by_name', 'registrant', 'registrant_address_1', 'registrant_address_2', 'registrant_city', 'registrant_country', 'registrant_different_address', 'registrant_ppb_country', 'registrant_state', 'registrant_zip', 'termination_date', 'url']
- `04:00:46`   client {"id": 69893, "url": "https://lda.gov/api/v1/clients/69893/", "client_id": 69893, "name": "NAVIGATORS GLOBAL LLC ON BEHALF OF GOLDCO", "general_description": "Precious metals company", "client_government_entity": null, "client_self_select": false, "state": "CA", "state_display": "California", "country": "US", "country_display": "United States of America", "ppb_state": "CA", "ppb_state_display": "C
- `04:00:46`   registrant "LIBERTY GOVERNMENT AFFAIRS"
- `04:00:46`   income 10000.00 expenses None period third_quarter posted 2026-04-09T13:24:24-04:00
- `04:00:46`   activity keys ['description', 'foreign_entity_issues', 'general_issue_code', 'general_issue_code_display', 'government_entities', 'lobbyists']
- `04:00:46`   activity {"general_issue_code": "FIN", "general_issue_code_display": "Financial Institutions/Investments/Securities", "description": "General financial issues related to precious metals with regard to retirement, savings, and investment. General legislation actions regarding precious metals industry."}
- `04:00:46` ✅ https://lda.gov answers
- `04:00:51` /api/v1/filings/?filing_dt_posted_after=2026-11-01&page_size=3&ordering=-dt_posted -> 200, count 2359, next True, headers {'Content-Type': 'application/json'}
- `04:00:51`   filing keys ['affiliated_organizations', 'client', 'conviction_disclosures', 'dt_posted', 'expenses', 'expenses_method', 'expenses_method_display', 'filing_document_content_type', 'filing_document_url', 'filing_period', 'filing_period_display', 'filing_type', 'filing_type_display', 'filing_uuid', 'filing_year', 'foreign_entities', 'income', 'lobbying_activities', 'posted_by_name', 'registrant', 'registrant_address_1', 'registrant_address_2', 'registrant_city', 'registrant_country', 'registrant_different_address', 'registrant_ppb_country', 'registrant_state', 'registrant_zip', 'termination_date', 'url']
- `04:00:51`   client {"id": 76395, "url": "https://lda.gov/api/v1/clients/76395/", "client_id": 76395, "name": "CHESAPEAKE CONSERVANCY", "general_description": "Organization focused on land conservation and stream restoration", "client_government_entity": null, "client_self_select": false, "state": "MD", "state_display": "Maryland", "country": "US", "country_display": "United States of America", "ppb_state": "MD", "pp
- `04:00:51`   registrant "HIGH STREET STRATEGIES LLC"
- `04:00:51`   income None expenses None period fourth_quarter posted 2026-12-11T16:36:59-05:00
- `04:00:51`   activity keys ['description', 'foreign_entity_issues', 'general_issue_code', 'general_issue_code_display', 'government_entities', 'lobbyists']
- `04:00:51`   activity {"general_issue_code": "RES", "general_issue_code_display": "Real Estate/Land Use/Conservation", "description": "Land conservation, stream restoration, data and mapping, and general Chesapeake Bay issues"}
- `04:00:51` ✅ https://lda.gov answers
