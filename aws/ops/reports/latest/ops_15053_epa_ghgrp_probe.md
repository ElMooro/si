- `10:13:05` pub_dim_facility/year/=/2023/rows/0:3/JSON -> 200, 4321 bytes: [
{
  "facility_id": 1000001,
  "latitude": 48.828707,
  "longitude": -122.685533,
  "city": "FERNDALE",
  "state": "WA",
  "zip": "98248",
  "county_fips": "53073",
  "county": "WHATCOM COUNTY",
  "address1": "5105 LAKE TERRELL ROAD",
  "address2": null,
  "facility_name": "PSE Ferndale Generating Station",
  "state_name": "Washington",
  "naics_code": "221112",
  "year": 2023,
  "bamm_used_desc": null,
  "emission_classification_code": "DEFAULT",
  "program_name": "FRS",
  "program_sys_id": "110000490166",
  "frs_id": "110000490166",
  "cems_used": null,
  "co2_captured": null,
  "reported_subparts": "D",
  "bamm_approved": null,
  "emitted_co2_supplied": null,
  "tribal_land_id": null,
  "eggrt_facility_id": 521939,
  "parent_company": "PUGET HOLDINGS LLC (100%)",
  "reported_industry_types": "D",
  "facility_types": "Direct Emitter",
  "submission_id": 357720,
  "uu_rd_exempt": null,
  "reporting_status": null,
  "process_stationary_cml": null,
  "comments": null,
  "rr_mrv_plan_url": null,
  "rr_monitoring_plan_filename": null,
  "rr_monitoring_plan": null
},
{
  "facility_id": 1000002,
  "latitude": 40.371053,
  "longitude": -85.198134,
  "city": "DUNKIRK",
  "state": "IN",
  "zip": "47336",
  "county_fips": "18075",
  "county": "JAY COUNTY",
  "address1": "524 E. CENTER STREET",
  "address2": null,
  "facility_name": "Ardagh Glass Inc. (Dunkirk)",
  "state_name": "Indiana",
  "naics_code": "327213",
  "year": 2023,
  "bamm_used_desc": null,
  "emission_classification_c
- `10:13:06` pub_dim_facility/year/=/2023/count/JSON -> 200, 36 bytes: [
{
  "TOTALQUERYRESULTS": 11281
}
]
**Status:** success  
**Duration:** 5.2s  
**Finished:** 2026-12-30T10:13:10+00:00  

## Log
- `10:13:07` pub_facts_sector_ghg_emission/year/=/2023/rows/0:3/JSON -> 200, 514 bytes: [
{
  "facility_id": 1000001,
  "year": 2023,
  "sector_id": 3,
  "subsector_id": 1,
  "gas_id": 1,
  "co2e_emission": 714523.1
},
{
  "facility_id": 1000001,
  "year": 2023,
  "sector_id": 3,
  "subsector_id": 1,
  "gas_id": 2,
  "co2e_emission": 333.25
},
{
  "facility_id": 1000001,
  "year": 2023,
  "sector_id": 3,
  "subsector_id": 1,
  "gas_id": 3,
  "co2e_emission": 400.81
},
{
  "facility_id": 1000002,
  "year": 2023,
  "sector_id": 8,
  "subsector_id": 7,
  "gas_id": 1,
  "co2e_emission": 116870.1
}
]
- `10:13:08` pub_facts_sector_ghg_emission/year/=/2023/count/JSON -> 200, 36 bytes: [
{
  "TOTALQUERYRESULTS": 26272
}
]
- `10:13:09` pub_facts_subp_ghg_emission/year/=/2023/rows/0:3/JSON -> 200, 435 bytes: [
{
  "facility_id": 1000001,
  "sub_part_id": 2,
  "co2e_emission": 333.25,
  "gas_id": 2,
  "year": 2023
},
{
  "facility_id": 1000001,
  "sub_part_id": 2,
  "co2e_emission": 400.81,
  "gas_id": 3,
  "year": 2023
},
{
  "facility_id": 1000001,
  "sub_part_id": 2,
  "co2e_emission": 714523.1,
  "gas_id": 1,
  "year": 2023
},
{
  "facility_id": 1000002,
  "sub_part_id": 1,
  "co2e_emission": 38.75,
  "gas_id": 2,
  "year": 2023
}
]
- `10:13:09` pub_dim_sector/rows/0:40/JSON -> 200, 2573 bytes: [
{
  "sector_id": 2,
  "sector_code": "WASTE",
  "sector_name": "Waste",
  "sector_type": "E",
  "sector_color": "#9B9EBB",
  "sort_order": 6
},
{
  "sector_id": 3,
  "sector_code": "POWERPLANTS",
  "sector_name": "Power Plants",
  "sector_type": "E",
  "sector_color": "#FFBD59",
  "sort_order": 1
},
{
  "sector_id": 4,
  "sector_code": "REFINERIES",
  "sector_name": "Refineries",
  "sector_type": "E",
  "sector_color": "#FFFF7F",
  "sort_order": 3
},
{
  "sector_id": 5,
  "sector_code": "CHEMICALS",
  "sector_name": "Chemicals",
  "sector_type": "E",
  "sector_color": "#99D8F5",
  "sort_order": 4
},
{
  "sector_id": 6,
  "sector_code": "METALS",
  "sector_name": "Metals",
  "sector_type": "E",
  "sector_color": "#B9B9CF",
  "sort_order": 7
},
{
  "sector_id": 7,
  "sector_code": "PULPANDPAPER",
  "sector_name": "Pulp and Paper",
  "sector_type": "E",
  "sector_color": "#D7D7E4",
  "sort_order": 9
},
{
  "sector_id": 8,
  "sector_code": "MINERALS",
  "sector_name": "Minerals",
  "sector_type": "E",
  "sector_color": "#DDEDF4",
  "sort_order": 8
},
{
  "sector_id": 9,
  "sector_code": "COAL_TO_LIQUIDS_SUP",
  "sector_name": "Coal-based Liquid Fuel Supply",
  "sector_type": "S",
  "sector_color": null,
  "sort_order": 1
},
{
  "sector_id": 10,
  "sector_code": "PETROLEUM_SUP",
  "sector_name": "Petroleum Product Suppliers",
  "sector_type": "S",
  "sector_color": null,
  "sort_order": 2
},
{
  "sector_id": 11,
  "sector_code": "NG_NGL_SUP",
  "sector_name": "Natural Gas and Na
- `10:13:09` pub_dim_facility/year/=/2010/count/JSON -> 200, 35 bytes: [
{
  "TOTALQUERYRESULTS": 6873
}
]
- `10:13:10` pub_dim_facility/year/=/2024/count/JSON -> 200, 32 bytes: [
{
  "TOTALQUERYRESULTS": 0
}
]
- `10:13:10` ✅ probe done
