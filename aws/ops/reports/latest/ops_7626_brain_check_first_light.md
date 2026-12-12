# ops 7626 - brain check: deployed, its first reading, and the sealed copy removed

**Status:** success  
**Duration:** 338.1s  
**Finished:** 2026-12-12T21:07:12+00:00  

## Data

| counts | firing | listed | series | spx_month | status |
|---|---|---|---|---|---|
| {"held": 2, "held_thin": 3, "partly": 10, "failed": 15, "too_few": 6} | credit_first,dollar_oil_em | 34 | 34 | 2026-12 |  |
|  |  |  |  |  | GREEN |

## Log
## A. what is deployed

- `21:07:07` justhodl-brain-check: code of 2026-12-12T21:06:56; 1024 MB, 600 s
- `21:07:07` ✅ deployed code is the repository's
- `21:07:07` ✅ schedule justhodl-brain-check-daily: cron(30 17 * * ? *) ENABLED
## B. one run by hand

- `21:07:12` ran in 4 s
- `21:07:12`   log: START RequestId: abd41bb5-4e1f-4747-932c-1087b5c6b781 Version: $LATEST
- `21:07:12`   log: [fetch] 34 of 34 series
- `21:07:12`   log: [build] {"held": 2, "held_thin": 3, "partly": 10, "failed": 15, "too_few": 6}
- `21:07:12`   log: [brain-check] wrote data/brain-check.json (292703 bytes)
- `21:07:12`   log: END RequestId: abd41bb5-4e1f-4747-932c-1087b5c6b781
- `21:07:12`   log: REPORT RequestId: abd41bb5-4e1f-4747-932c-1087b5c6b781	Duration: 4086.63 ms	Billed Duration: 4243 ms	Memory Size: 1024 MB	Max Memory Used: 148 MB	Init Duration: 155.72 ms	
- `21:07:12`   log: XRAY TraceId: 1-6b1db77b-34ba7b21594e0b8142588788	SegmentId: 2705b0ad46a41578	Sampled: true	
- `21:07:12` answer: {"ok": true, "counts": {"held": 2, "held_thin": 3, "partly": 10, "failed": 15, "too_few": 6}, "firing": ["credit_first", "dollar_oil_em"], "intake": {"ok": true, "new_since_review": 0, "notes_now": 13075}, "missing": [], "signals": 0}
- `21:07:12` ✅ data/brain-check.json is public
- `21:07:12` ✅ rules tested: 36
- `21:07:12` ✅ series read: 34 of 34
- `21:07:12` ✅ every rule had its data
- `21:07:12` ✅ the S&P 500 line starts January 1996
- `21:07:12` oil_spike_stocks       held      events 5/3  diff -16.91 / -13.38  robust True  on False
- `21:07:12` credit_first           held      events 4/3  diff -11.43 / -2.17  robust False  on True
- `21:07:12` resteepen              held_thin events 2/3  diff 88.06 / 31.71  robust None  on False
- `21:07:12` first_cut              held_thin events 2/2  diff -6.63 / -4.19  robust None  on False
- `21:07:12` dollar_oil_em          held_thin events 1/3  diff 1.31 / -3.23  robust None  on True
- `21:07:12` baa_widen              partly    events 5/3  diff -10.95 / 3.96  robust None  on False
- `21:07:12` hy_widen               partly    events 6/8  diff -13.08 / 2.22  robust None  on False
- `21:07:12` sahm                   partly    events 3/2  diff -10.35 / 2.19  robust None  on False
- `21:07:12` curve_inverted         partly    events 2/2  diff 84.8 / 10.18  robust None  on False
- `21:07:12` margin_surge           partly    events 4/3  diff 0.07 / -11.54  robust None  on False
- `21:07:12` bills_below_ff         partly    events 5/0  diff -0.62 / None  robust None  on False
- `21:07:12` hang_seng              partly    events 4/4  diff 2.13 / -4.49  robust None  on False
- `21:07:12` oil_sweet_spot         partly    events 2/2  diff 5.19 / -2.8  robust None  on False
- `21:07:12` orders_to_jobs         partly    events 5/4  diff 0.44 / -0.2  robust None  on False
- `21:07:12` curve_inverted_stocks  partly    events 2/2  diff -13.06 / 3.77  robust None  on False
- `21:07:12` utilities_lead         failed    events 6/8  diff -1.84 / -1.44  robust None  on False
- `21:07:12` milkshake              failed    events 3/6  diff 1.04 / 1.13  robust None  on False
- `21:07:12` net_liquidity_up       failed    events 1/4  diff -4.34 / 1.58  robust None  on False
- `21:07:12` oil_spike              failed    events 5/3  diff -0.27 / -7.27  robust None  on False
- `21:07:12` yen_surge              failed    events 9/6  diff -0.17 / 2.12  robust None  on False
- `21:07:12` vix_high               failed    events 5/5  diff 0.88 / 3.75  robust None  on False
- `21:07:12` btp_bund               failed    events 1/5  diff 2.86 / 0.22  robust None  on False
- `21:07:12` yield_spike            failed    events 4/5  diff 2.82 / 0.25  robust None  on False
- `21:07:12` dollar_surge_em        failed    events 1/6  diff 30.73 / 1.08  robust None  on False
- `21:07:12` rate_gap_dollar        failed    events 1/5  diff -3.73 / -1.08  robust None  on False
- `21:07:12` dollar_surge           failed    events 3/6  diff 14.71 / -1.23  robust None  on False
- `21:07:12` banks_lag              failed    events 2/11  diff 4.21 / 7.14  robust None  on False
- `21:07:12` fed_bs_shrink          failed    events 1/3  diff 10.73 / 3.74  robust None  on False
- `21:07:12` reserves_fall          failed    events 3/4  diff 22.0 / 0.54  robust None  on False
- `21:07:12` breadth_narrow         failed    events 2/5  diff 2.0 / 12.42  robust None  on False
- `21:07:12` halving                too_few   events 0/3  diff None / 105.56  robust None  on False
- `21:07:12` sofr_spike             too_few   events 0/3  diff None / -1.51  robust None  on True
- `21:07:12` gold_spike             too_few   events 0/1  diff None / -5.69  robust None  on False
- `21:07:12` yields_plunge          too_few   events 1/1  diff -17.02 / -6.38  robust None  on False
- `21:07:12` fed_bs_shrink_btc      too_few   events 0/2  diff None / 46.23  robust None  on False
- `21:07:12` fed_hiking_em          too_few   events 1/1  diff 13.66 / 2.91  robust None  on False
- `21:07:12` ✅ the new-note count read the brain store: 13075 notes, 0 new since the review
- `21:07:12` ✅ the new-note count holds counts only
## C. the sealed review copy

- `21:07:12` ✅ sealed copies deleted: 1, left: 0
