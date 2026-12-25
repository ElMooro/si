# ops 18402 - which IMF question port cargo is refused

**Status:** failure  
**Duration:** 55.2s  
**Finished:** 2026-12-25T10:04:35+00:00  

## Data

| date_type | id_field | last_edit | layer_name | max_records | n_fields | std_sql |
|---|---|---|---|---|---|---|
| esriFieldTypeDateOnly | ObjectId | 1797948707141 | Daily_Ports_Data | 1000 | 30 | True |

## Log
- `10:03:40` fields: {"date": "esriFieldTypeDateOnly", "year": "esriFieldTypeInteger", "month": "esriFieldTypeInteger", "day": "esriFieldTypeInteger", "portid": "esriFieldTypeString", "portname": "esriFieldTypeString", "country": "esriFieldTypeString", "ISO3": "esriFieldTypeString", "portcalls_container": "esriFieldTypeInteger", "portcalls_dry_bulk": "esriFieldTypeInteger", "portcalls_general_cargo": "esriFieldTypeInteger", "portcalls_roro": "esriFieldTypeInteger", "portcalls_tanker": "esriFieldTypeInteger", "portcalls_cargo": "esriFieldTypeInteger", "portcalls": "esriFieldTypeInteger", "import_container": "esriFieldTypeInteger", "import_dry_bulk": "esriFieldTypeInteger", "import_general_cargo": "esriFieldTypeInteger", "import_roro": "esriFieldTypeInteger", "import_tanker": "esriFieldTypeInteger", "import_cargo": "esriFieldTypeInteger", "import": "esriFieldTypeInteger", "export_container": "esriFieldTypeInte
- `10:04:35` ✗ newest row refused: {"code": 400, "message": "Cannot perform query. Invalid query parameters.", "details": ["Unable to perform query. Please check your parameters."]}
