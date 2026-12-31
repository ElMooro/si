- `16:50:30` zip ['WS_EER_csv_flat.csv']
- `16:50:30` header ['STRUCTURE', 'STRUCTURE_ID', 'ACTION', 'FREQ:Frequency', 'EER_TYPE:Type', 'EER_BASKET:Basket', 'REF_AREA:Reference area', 'TIME_PERIOD:Time period or range', 'OBS_VALUE:Observation Value', 'TIME_FORMAT:Time Format', 'COLLECTION:Collection Indicator', 'TITLE_TS:Title (tseries level)', 'UNIT_MEASURE:Unit of measure', 'OBS_STATUS:Observation Status', 'OBS_CONF:Observation confidentiality', 'OBS_PRE_BREAK:Pre-Break Observation']
**Status:** failure  
**Duration:** 43.9s  
**Finished:** 2026-12-31T16:50:45+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_15147_fx_value_probe.py", line 54, in <module>
    rows = [x for x in wb[1] if x.get("value") is not None]
                       ~~^^^
IndexError: list index out of range

```

## Log
- `16:50:44` combo ('D: Daily', 'N: Nominal', 'B: Broad (64 economies)') rows 717568
- `16:50:44` combo ('D: Daily', 'N: Nominal', 'N: Narrow (27 economies)') rows 410436
- `16:50:44` combo ('M: Monthly', 'R: Real', 'B: Broad (64 economies)') rows 25280
- `16:50:44` combo ('M: Monthly', 'N: Nominal', 'B: Broad (64 economies)') rows 25280
- `16:50:44` combo ('M: Monthly', 'R: Real', 'N: Narrow (27 economies)') rows 20385
- `16:50:44` combo ('M: Monthly', 'N: Nominal', 'N: Narrow (27 economies)') rows 19630
- `16:50:44` combo ('', 'N: Nominal', 'B: Broad (64 economies)') rows 128
- `16:50:44` combo ('', 'R: Real', 'B: Broad (64 economies)') rows 64
- `16:50:44` combo ('', 'N: Nominal', 'N: Narrow (27 economies)') rows 52
- `16:50:44` combo ('', 'R: Real', 'N: Narrow (27 economies)') rows 27
- `16:50:44` sample [{"STRUCTURE": "dataflow", "STRUCTURE_ID": "BIS:WS_EER(1.0): Effective exchange rates", "ACTION": "I", "FREQ:Frequency": "", "EER_TYPE:Type": "N: Nominal", "EER_BASKET:Basket": "N: Narrow (27 economies)", "REF_AREA:Reference area": "DK: Denmark", "TIME_PERIOD:Time period or range": "", "OBS_VALUE:Observation Value": "", "TIME_FORMAT:Time Format": "", "COLLECTION:Collection Indicator": "", "TITLE_TS:Title (tseries level)": "", "UNIT_MEASURE:Unit of measure": "882: Index, 2020 = 100", "OBS_STATUS:Observation Status": "", "OBS_CONF:Observation confidentiality": "", "OBS_PRE_BREAK:Pre-Break Observation": ""}, {"STRUCTURE": "dataflow", "STRUCTURE_ID": "BIS:WS_EER(1.0): Effective exchange rates", "ACTION": "I", "FREQ:Frequency": "", "EER_TYPE:Type": "N: Nominal", "EER_BASKET:Basket": "B: Broad (64 economies)", "REF_AREA:Reference area": "PE: Peru", "TIME_PERIOD:Time period or range": "", "OBS_VALUE:Observation Value": "", "TIME_FORMAT:Time Format": "", "COLLECTION:Collection Indicator": "", "TITLE_TS:Title (tseries level)": "", "UNIT_MEASURE:Unit of measure": "882: Index, 2020 = 100", "OBS_STATUS:Observation Status": "", "OBS_CONF:Observation confidentiality": "", "OBS_PRE_BREAK:Pre-Break Observation": ""}, {"STRUCTURE": "dataflow", "STRUCTURE_ID": "BIS:WS_EER(1.0): Effective exchange rates", "ACTION": "I", "FREQ:Frequency": "", "EER_TYPE:Type": "N: Nominal", "EER_BASKET:Basket": "B: Broad (64 economies)", "REF_AREA:Reference area": "XM: Euro area", "TIME_PERIOD:Time period or rang
- `16:50:44` span ('', 'R: Real', 'B: Broad (64 economies)', 'JP: Japan') ('', '')
- `16:50:44` span ('', 'N: Nominal', 'N: Narrow (27 economies)', 'US: United States') ('', '')
- `16:50:44` span ('', 'R: Real', 'N: Narrow (27 economies)', 'US: United States') ('', '')
- `16:50:44` span ('', 'N: Nominal', 'B: Broad (64 economies)', 'JP: Japan') ('', '')
- `16:50:44` span ('', 'N: Nominal', 'B: Broad (64 economies)', 'US: United States') ('', '')
- `16:50:44` span ('', 'R: Real', 'N: Narrow (27 economies)', 'JP: Japan') ('', '')
- `16:50:44` span ('', 'N: Nominal', 'N: Narrow (27 economies)', 'JP: Japan') ('', '')
- `16:50:44` span ('', 'R: Real', 'B: Broad (64 economies)', 'US: United States') ('', '')
- `16:50:44` span ('M: Monthly', 'N: Nominal', 'N: Narrow (27 economies)', 'JP: Japan') ('1964-01', '2026-11')
- `16:50:44` span ('M: Monthly', 'R: Real', 'N: Narrow (27 economies)', 'JP: Japan') ('1964-01', '2026-11')
- `16:50:44` span ('M: Monthly', 'N: Nominal', 'B: Broad (64 economies)', 'JP: Japan') ('1994-01', '2026-11')
- `16:50:44` span ('M: Monthly', 'N: Nominal', 'N: Narrow (27 economies)', 'US: United States') ('1964-01', '2026-11')
- `16:50:44` areas 64
- `16:50:45` world bank meta {"message": [{"id": "175", "key": "Invalid format", "value": "The indicator was not found. It may have been deleted or archived."}]}
