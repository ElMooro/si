- `01:09:31` justhodl-futures-curves env names: ['EIA_API_KEY', 'S3_BUCKET']; EIA_API_KEY set: True, length 40
- `01:09:31` justhodl-real-economy-collector env names: ['EIA_API_KEY', 'FRED_API_KEY', 'S3_BUCKET']; EIA_API_KEY set: True, length 40
**Status:** success  
**Duration:** 1.9s  
**Finished:** 2026-12-25T01:09:33+00:00  

## Log
- `01:09:31` justhodl-eia-bank env names: ['EIA_API_KEY', 'EIA_BANK_BUDGET_S', 'EIA_BANK_RPS', 'EIA_BANK_WORKERS', 'S3_BUCKET']; EIA_API_KEY set: True, length 40
- `01:09:31` futures-curves has the same key as the collector: True
- `01:09:31` route daily ua=True: HTTP 403 <HTML><HEAD>
<TITLE>Access Denied</TITLE>
</HEAD><BODY>
<H1>Access Denied</H1>
 
You don't have permission to access "http&#58;&#47;&#47;api&#45;a&#46;eia&#46;gov&#47;v2&#47;petroleum&#47;pri&#47;fut&#47;data&#47;&#63;" on this server.<P>
Reference&#32;&#35;18&#46;e672cd17&#46;1798160971&#46;c357df2
- `01:09:32` route daily ua=False: 200, 3 rows, sample [{"period": "2024-02-22", "duoarea": "YCUOK", "area-name": "NA", "product": "EPC0", "product-name": "Crude Oil", "process": "PE1", "process-name": "Future Contract 1", "series": "RCLC1", "series-description": "Cushing, OK Crude Oil Future Contract 1 (Dollars per Barrel)", "value": "78.61", "units": 
- `01:09:32` route weekly ua=True: HTTP 403 <HTML><HEAD>
<TITLE>Access Denied</TITLE>
</HEAD><BODY>
<H1>Access Denied</H1>
 
You don't have permission to access "http&#58;&#47;&#47;api&#45;a&#46;eia&#46;gov&#47;v2&#47;petroleum&#47;pri&#47;fut&#47;data&#47;&#63;" on this server.<P>
Reference&#32;&#35;18&#46;e672cd17&#46;1798160972&#46;c357e35
- `01:09:32` route weekly ua=False: 200, 3 rows, sample [{"period": "2024-02-23", "duoarea": "YCUOK", "area-name": "NA", "product": "EPC0", "product-name": "Crude Oil", "process": "PE1", "process-name": "Future Contract 1", "series": "RCLC1", "series-description": "Cushing, OK Crude Oil Future Contract 1 (Dollars per Barrel)", "value": "77.8", "units": "
- `01:09:32` seriesid ua=True: HTTP 403 <HTML><HEAD>
<TITLE>Access Denied</TITLE>
</HEAD><BODY>
<H1>Access Denied</H1>
 
You don't have permission to access "http&#58;&#47;&#47;api&#45;a&#46;eia&#46;gov&#47;v2&#47;seriesid&#47;PET&#46;RCLC1&#46;D&#63;" on this server.<P>
Reference&#32;&#35;18&#46;e372cd17&#46;1798160972&#46;b39308c2
<P>ht
- `01:09:33` seriesid ua=False: 200, 3 rows, sample [{"period": "2024-04-05", "duoarea": "YCUOK", "area-name": "NA", "product": "EPC0", "product-name": "Crude Oil", "process": "PE1", "process-name": "Future Contract 1", "series": "RCLC1", "series-description": "Cushing, OK Crude Oil Future Contract 1 (Dollars per Barrel)", "value": 86.91, "units": "$
- `01:09:33` ✅ probe done
