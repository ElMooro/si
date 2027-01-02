- `03:24:18` "Item 1.03" -> 2001:0 2002:err HTTP Error 500: Internal Server Error 2003:1 2004:232 2005:731 2006:1031 2007:807 2008:316 2009:361 2010:209 2011:183 2012:276 2013:292 2014:461 2015:481 2016:647 2017:561 2018:481 2019:540 2020:495 2021:265 2022:219 2023:386 2024:406 2025:360 2026:344
- `03:24:44` "Item 1.03" "Bankruptcy or Receivership" -> 2001:0 2002:0 2003:err HTTP Error 500: Internal Server Error 2004:221 2005:690 2006:918 2007:634 2008:254 2009:346 2010:200 2011:155 2012:192 2013:215 2014:326 2015:341 2016:566 2017:516 2018:431 2019:489 2020:467 2021:243 2022:211 2023:err HTTP Error 500: Internal Server Error 2024:387 2025:347 2026:311
**Status:** failure  
**Duration:** 55.8s  
**Finished:** 2026-12-31T03:24:48+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_15136_bankruptcy_probe.py", line 49, in <module>
    d = fts('"Item 1.03" "Bankruptcy or Receivership"', "2009-%02d-01" % k, e)
        ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_15136_bankruptcy_probe.py", line 22, in fts
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"}), timeout=60) as r:
         ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/urllib/request.py", line 215, in urlopen
    return opener.open(url, data, timeout)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/shared/jh_pass.py", line 97, in opened
    return plain(self, fullurl, data, *args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/urllib/request.py", line 521, in open
    response = meth(req, response)
               ^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/urllib/request.py", line 630, in http_response
    response = self.parent.error(
               ^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/urllib/request.py", line 559, in error
    return self._call_chain(*args)
           ^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/urllib/request.py", line 492, in _call_chain
    result = func(*args)
             ^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/urllib/request.py", line 639, in http_error_default
    raise HTTPError(req.full_url, code, msg, hdrs, fp)
urllib.error.HTTPError: HTTP Error 500: Internal Server Error

```

## Log
- `03:24:45` recent total {'value': 69, 'relation': 'eq'}, first page 69
- `03:24:45` hit 2026-11-25 8-K/A AMERICAS CARMART INC  (CRMT)  (CIK 0000799850) items=['1.03', '3.01', '5.02', '9.01'] 0001171843-26-007728
- `03:24:45` hit 2026-12-10 8-K LiveWire Group, Inc.  (LVWR, LVWRW)  (CIK 0001898795) items=['1.01', '1.03', '2.04', '7.01', '9.01'] 0001898795-26-000141
- `03:24:45` hit 2026-12-15 8-K LIPELLA PHARMACEUTICALS INC.  (CIK 0001347242) items=['1.03', '3.03', '5.02', '9.01'] 0001753926-26-002420
- `03:24:45` hit 2026-12-11 8-K Kartoon Studios, Inc.  (TOON)  (CIK 0001355848) items=['1.03', '8.01'] 0001683168-26-009450
- `03:24:45` hit 2026-12-08 8-K Dermata Therapeutics, Inc.  (DRMA)  (CIK 0001853816) items=['1.03', '5.02'] 0001493152-26-055796
- `03:24:45` hit 2026-12-23 8-K AMAZE HOLDINGS, INC.  (AMZE, AMZED)  (CIK 0001880343) items=['1.03'] 0001493152-26-057943
- `03:24:45` hit 2026-11-13 8-K ESS Tech, Inc.  (GWHT)  (CIK 0001819438) items=['1.03', '2.04', '5.02', '8.01'] 0001819438-26-000091
- `03:24:45` hit 2026-11-24 8-K KAVILCO INC/WA/  (CIK 0000859765) items=['5.03', '5.07'] 0000859765-26-000011
- `03:24:45` hit 2026-12-18 8-K BX Liquidation, Inc.  (BTAIQ)  (CIK 0001720893) items=['1.03', '3.03', '5.01', '5.02', '5.03', '8.01'] 0001104659-26-139112
- `03:24:45` hit 2026-11-09 8-K Childrens Place, Inc.  (PLCE)  (CIK 0001041859) items=['1.01', '1.03', '2.04', '5.02', '7.01', '9.01'] 0001104659-26-124175
- `03:24:45` hit 2026-11-24 8-K AMERICAS CARMART INC  (CRMT)  (CIK 0000799850) items=['1.01', '1.03', '2.04', '5.02', '7.01', '8.01', '9.01'] 0001171843-26-007671
- `03:24:45` hit 2026-12-28 8-K CID Holdco, Inc.  (DAIC, DAICW)  (CIK 0002033770) items=['1.03', '5.02', '7.01', '9.01'] 0001213900-26-132781
- `03:24:45` hit 2026-12-03 8-K Innventure, Inc.  (INV, INVLW)  (CIK 0002001557) items=['1.03', '2.04', '7.01', '8.01'] 0002001557-26-000209
- `03:24:45` hit 2026-12-17 8-K MERCER INTERNATIONAL INC.  (MERCQ)  (CIK 0001333274) items=['1.03', '8.01', '9.01'] 0001193125-26-501356
- `03:24:45` hit 2026-12-28 8-K Leslie's, Inc.  (LESLQ)  (CIK 0001821806) items=['1.03', '9.01'] 0001193125-26-510744
- `03:24:45` hit 2026-11-10 8-K MERCER INTERNATIONAL INC.  (MERC)  (CIK 0001333274) items=['1.01', '1.03', '7.01', '9.01'] 0001193125-26-454094
- `03:24:45` hit 2026-11-03 8-K Karyopharm Therapeutics Inc.  (KPTI)  (CIK 0001503802) items=['1.01', '1.03', '2.03', '2.04', '7.01', '8.01', '9.01'] 0001193125-26-444164
- `03:24:45` hit 2026-12-17 8-K Optimum Communications, Inc.  (OPTU)  (CIK 0001702780) items=['1.01', '1.03', '2.04', '5.02', '7.01', '8.01', '9.01'] 0001213900-26-130300
- `03:24:45` hit 2026-12-14 8-K nmr 2026-nv1 commercial mortgage trust  (CIK 0002167696) items=['8.01', '9.01'] 0001539497-26-003329
- `03:24:45` hit 2026-12-23 8-K/A nmr 2026-nv1 commercial mortgage trust  (CIK 0002167696) items=['9.01'] 0001539497-26-003412
- `03:24:45` hit 2026-12-15 8-K BANK 2026-BNK53  (CIK 0002167004) items=['8.01', '9.01'] 0001539497-26-003334
- `03:24:45` hit 2026-11-10 8-K Benchmark 2026-B44 Mortgage Trust  (CIK 0002160315) items=['8.01', '9.01'] 0001539497-26-002914
- `03:24:45` hit 2026-11-02 8-K Benchmark 2026-V24 Mortgage Trust  (CIK 0002153060) items=['8.01', '9.01'] 0001539497-26-002823
- `03:24:45` hit 2026-12-29 8-K BANK5 2026-5YR23  (CIK 0002140978) items=['8.01', '9.01'] 0001539497-26-003428
- `03:24:45` hit 2026-12-14 8-K nmr 2026-nv1 commercial mortgage trust  (CIK 0002167696) items=['8.01', '9.01'] 0001539497-26-003329
- `03:24:45` hit 2026-12-21 8-K Morgan Stanley Capital I Trust 2026-MLTI1  (CIK 0002168252) items=['8.01', '9.01'] 0001539497-26-003391
- `03:24:45` hit 2026-12-15 8-K BBCMS Mortgage Trust 2026-5C44  (CIK 0002168148) items=['8.01', '9.01'] 0001539497-26-003342
- `03:24:45` hit 2026-12-15 8-K BBCMS Mortgage Trust 2026-5C44  (CIK 0002168148) items=['8.01', '9.01'] 0001539497-26-003342
- `03:24:45` hit 2026-12-30 8-K/A AXDB 2026-MULT1 Mortgage Trust  (CIK 0002158812) items=['9.01'] 0001539497-26-003438
- `03:24:45` hit 2026-11-16 8-K BBCMS Mortgage Trust 2026-5C43  (CIK 0002153909) items=['1.01', '9.01'] 0001539497-26-002999
- `03:24:45` hit 2026-11-02 8-K Benchmark 2026-V24 Mortgage Trust  (CIK 0002153060) items=['8.01', '9.01'] 0001539497-26-002823
- `03:24:45` hit 2026-11-13 8-K/A Benchmark 2026-V24 Mortgage Trust  (CIK 0002153060) items=['9.01'] 0001539497-26-002963
- `03:24:45` hit 2026-11-02 8-K Benchmark 2026-V24 Mortgage Trust  (CIK 0002153060) items=['8.01', '9.01'] 0001539497-26-002823
- `03:24:45` hit 2026-11-24 8-K BANK5 2026-5YR25  (CIK 0002159643) items=['8.01', '9.01'] 0001539497-26-003096
- `03:24:45` hit 2026-11-19 8-K Benchmark 2026-V23 Mortgage Trust  (CIK 0002148615) items=['1.01', '9.01'] 0001539497-26-003043
- `03:24:45` hit 2026-11-25 8-K BMO 2026-5C16 Mortgage Trust  (CIK 0002136643) items=['1.01', '9.01'] 0001539497-26-003100
- `03:24:45` hit 2026-11-24 8-K BANK5 2026-5YR25  (CIK 0002159643) items=['8.01', '9.01'] 0001539497-26-003096
- `03:24:45` hit 2026-12-18 8-K BMO 2026-5C17 Mortgage Trust  (CIK 0002155223) items=['8.01', '9.01'] 0001539497-26-003383
- `03:24:45` hit 2026-11-17 8-K/A AXDB 2026-MULT1 Mortgage Trust  (CIK 0002158812) items=['9.01'] 0001539497-26-003030
- `03:24:45` hit 2026-11-18 8-K Benchmark 2026-V25 Mortgage Trust  (CIK 0002155221) items=['8.01', '9.01'] 0001539497-26-003041
- `03:24:45` source keys ['adsh', 'biz_locations', 'biz_states', 'ciks', 'display_names', 'file_date', 'file_description', 'file_num', 'file_type', 'film_num', 'form', 'inc_states', 'items', 'ma_i_individual', 'period_ending', 'root_forms', 'sequence', 'sics', 'xsl']
