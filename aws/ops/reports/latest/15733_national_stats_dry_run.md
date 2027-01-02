# ops 15733 national stats dry run

**Status:** success  
**Duration:** 673.7s  
**Finished:** 2026-12-23T03:30:14+00:00  

## Log
- `03:19:16` ns-qatar: 64 series, 0 since 1996, 5596 dates, last 2026-05-01, gz 35 KB, 16s, 8 calls, 0 of 8 tables bad
- `03:19:23` ns-imf-gdp: 6198 series, 3844 since 1996, 458232 dates, last 2026-09-01, gz 3629 KB, 22s, 0 calls, 0 of 6 tables bad
- `03:19:25` ns-bahrain: 244 series, 0 since 1996, 15455 dates, last 2026-10-01, gz 87 KB, 24s, 12 calls, 0 of 12 tables bad
- `03:19:53` ns-morocco: 222 series, 0 since 1996, 8606 dates, last 2026-08-01, gz 38 KB, 31s, 12 calls, 0 of 12 tables bad
- `03:19:55` ns-imf-money: 3462 series, 1255 since 1996, 1333949 dates, last 2026-11-01, gz 10548 KB, 54s, 0 calls, 0 of 8 tables bad
- `03:20:05` ns-hong-kong-hkma: 81 series, 17 since 1996, 17741 dates, last 2026-11-01, gz 127 KB, 40s, 15 calls, 0 of 15 tables bad
- `03:20:05` ns-macau: 0 series, 0 since 1996, 0 dates, last None, gz 0 KB, 0s, 0 calls, 2 of 2 tables bad
- `03:20:05`     M: ERR NameError name 'date' is not defined
- `03:20:05`     Q: ERR NameError name 'date' is not defined
- `03:20:06` ns-saudi: 182 series, 9 since 1996, 17541 dates, last 2026-11-01, gz 137 KB, 66s, 25 calls, 0 of 25 tables bad
- `03:20:10` ns-indonesia: 406 series, 0 since 1996, 30455 dates, last 2026-11-01, gz 184 KB, 54s, 16 calls, 0 of 16 tables bad
- `03:20:36` ns-ilo: 1954 series, 1029 since 1996, 145336 dates, last 2026-11-01, gz 758 KB, 95s, 30 calls, 0 of 10 tables bad
- `03:21:03` ns-germany-bundesbank: 1335 series, 655 since 1996, 283529 dates, last 2026-12-01, gz 1187 KB, 59s, 12 calls, 1 of 12 tables bad
- `03:21:03`     BBWCAF1: 0
- `03:21:04` ns-new-zealand: 1059 series, 560 since 1996, 178060 dates, last 2026-11-01, gz 938 KB, 123s, 36 calls, 1 of 18 tables bad
- `03:21:04`     BCI: ERR RuntimeError no series fits in b'Series_reference,Period,Data_value,Suppressed,Status,Units,Magnitude,Subject,Group,Series_title_1,Series_title_2,Series_'; files [
- `03:21:49` ns-africa: 3152 series, 169 since 1996, 233951 dates, last 2026-11-01, gz 1487 KB, 169s, 102 calls, 0 of 91 tables bad
- `03:23:08` ns-kazakhstan: 6 series, 0 since 1996, 465 dates, last 2026-10-01, gz 3 KB, 193s, 39 calls, 11 of 17 tables bad
- `03:23:08`     701625: ERR RuntimeError HTTP 500 
- `03:23:08`     702041: ERR RuntimeError HTTP 500 
- `03:23:08`     702038: ERR RuntimeError HTTP 500 
- `03:23:08`     703076: ERR RuntimeError HTTP 500 
- `03:23:08`     703039: ERR RuntimeError HTTP 500 
- `03:23:08`     702943: ERR RuntimeError HTTP 500 
- `03:30:11` ns-uzbekistan: 112 series, 0 since 1996, 9316 dates, last 2026-11-01, gz 35 KB, 617s, 36 calls, 5 of 27 tables bad
- `03:30:11`     1152: ERR RuntimeError URLError <urlopen error [Errno 111] Connection refused>
- `03:30:11`     2415: ERR RuntimeError URLError <urlopen error [Errno 111] Connection refused>
- `03:30:11`     1561: ERR RuntimeError URLError <urlopen error [Errno 111] Connection refused>
- `03:30:11`     3695: ERR RuntimeError URLError <urlopen error [Errno 111] Connection refused>
- `03:30:11`     3696: ERR TimeoutError out of time
- `03:30:14` ns-latin-america: 1735 series, 1108 since 1996, 129728 dates, last 2026-12-01, gz 927 KB, 674s, 57 calls, 4 of 23 tables bad
- `03:30:14`     547: ERR RuntimeError URLError <urlopen error [Errno 111] Connection refused>
- `03:30:14`     883: ERR RuntimeError URLError <urlopen error [Errno 111] Connection refused>
- `03:30:14`     2179: ERR RuntimeError URLError <urlopen error [Errno 111] Connection refused>
- `03:30:14`     1240: ERR TimeoutError out of time
- `03:30:14` ✅ dry run finished
