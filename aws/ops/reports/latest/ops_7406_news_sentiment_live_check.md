# ops 7406 - news sentiment v3: backup, live run, proof of scored articles

**Status:** success  
**Duration:** 329.2s  
**Finished:** 2026-12-11T06:20:07+00:00  

## Log
## A. Backup

- `06:14:39` before (last_modified 2026-12-11T06:03:38+00:00): generated_at=2026-12-11T06:03:37.898069+00:00 model=finance-headline-lexicon-v1 count=500 stocks_with_news=472 stocks_scored=472 headlines_scored=3776 bullish=178 bearish=25 neutral=297 elapsed=37.1
- `06:14:41` ✅ backed up to s3://justhodl-ops-private-857687956942/backups/news-sentiment-v3-2026-12-11/20261211T061438Z/ (sentiment-data.json, function-configuration.json, deployed-package.zip)
## B. Deployed package is v3

- `06:14:42`   attempt 1: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:15:03`   attempt 2: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:15:24`   attempt 3: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:15:45`   attempt 4: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:16:06`   attempt 5: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:16:26`   attempt 6: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:16:47`   attempt 7: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:17:08`   attempt 8: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:17:29`   attempt 9: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:17:50`   attempt 10: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:18:10`   attempt 11: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:18:31`   attempt 12: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:18:52`   attempt 13: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:19:13`   attempt 14: headline_tone.py not deployed yet (last_modified 2026-12-11T06:03:14.000+0000); waiting 20s
- `06:19:34` ✅ deployed package holds headline_tone.py (last_modified 2026-12-11T06:19:29.000+0000, sha vc/zBHi6i9Y+m4QI+ueQExBhCMZf/XIEVpdr8LMTCpg=)
- `06:19:34` ✅ deployed engine makes no AI call and uses score_headlines
## C. Live run

- `06:20:05` invoke 32s status=200 function_error=None body={"statusCode": 200, "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*"}, "body": "{\"success\": true, \"stocks_with_news\": 472, \"stocks_scored\": 472, \"headlines_scored\": 3776, \"method\": \"finance-headline-lexicon-v1\", \"bullish\": 182, \"bearish\": 23, \"neutral\": 295, \"elapsed_seconds\": 31.0}"}
- `06:20:05`    log: === NEWS SENTIMENT v3 START · 2026-12-11T06:19:34.712733+00:00 ===
- `06:20:05`    log: total: 500 | with news 7d: 472
- `06:20:05`    log: fetched headlines for 472 in 30.2s
- `06:20:05`    log: scored 472 stocks, 3776 headlines in 0.52s (finance-headline-lexicon-v1)
- `06:20:05`    log: === DONE · B:182 Bear:23 N:295 · 31.0s ===
- `06:20:05`    log: wrote 462.7 KB
- `06:20:05`    log: XRAY TraceId: 1-6b1b95f6-2ea0c6b51609ae3b7ee497be	SegmentId: 7ba8deb517912d72	Sampled: true
- `06:20:05` ✅ engine ran without a function error
## D. Output read back

- `06:20:06` after (last_modified 2026-12-11T06:20:06+00:00): generated_at=2026-12-11T06:20:05.746640+00:00 model=finance-headline-lexicon-v1 count=500 stocks_with_news=472 stocks_scored=472 headlines_scored=3776 bullish=182 bearish=23 neutral=295 elapsed=31.0
- `06:20:06` method: {"name": "finance-headline-lexicon-v1", "uses_ai": false, "summary": "Each real FMP headline is scored with a fixed finance word and phrase list (negation flips a match, questions count half); a stock's score is the mean headline tone in [-1, 1].", "signal_threshold": 0.15}
- `06:20:06` ✅ sentiment/data.json was rewritten by this run
- `06:20:06` ✅ output names the word-list method
- `06:20:06` ✅ every stock with headlines was scored: 472 of 472 (before: 472)
- `06:20:06` ✅ headlines scored: 3776
- `06:20:06` ✅ stocks with a non-zero score: 388
- `06:20:06` ✅ all scores within -1..1
- `06:20:06` law-firm notices seen: 56, in 23 stocks
- `06:20:06`    bullish PH     +0.750  6 of 8 headlines positive (growth, grows, upgraded); 0 negative | [2026-12-10] Parker-Hannifin's $12 Billion Bet on Growth Comes With a Big Test: Debt Reduction
- `06:20:06`    bullish OKTA   +0.688  6 of 8 headlines positive (gain, rallied, jumps); 0 negative | [2026-12-09] Okta's Offerings in High Demand, Shares Gain 158% YTD
- `06:20:06`    bullish TTWO   +0.625  5 of 8 headlines positive (win, exceeds, strong); 0 negative | [2026-12-11] 'Grand Theft Auto VI' caps record-breaking run with top Game Awards win
- `06:20:06`    bullish TRGP   +0.571  4 of 7 headlines positive (growth, momentum, boost); 0 negative; 2 law-firm notices counted once | [2026-12-08] 2027 Midstream/MLP Outlook Steady Amid Macro Shifts
- `06:20:06`    bullish SNPS   +0.562  5 of 8 headlines positive (rises, wins, record); 0 negative | [2026-12-10] SNPS Stock Rises 9% Post Q4 Results: Should You Buy, Sell or Hold?
- `06:20:06`    bullish APH    +0.562  6 of 8 headlines positive (momentum, strong, growth); 1 negative (drop) | [2026-12-10] Is Amphenol Corp (APH) a Bargain After 5.2% Drop? GF Value Says Undervalued
- `06:20:06`    bearish LEN    -0.750  0 of 4 headlines positive; 3 negative (class action, sued, fraud); 5 law-firm notices counted once | [2026-12-10] ROSEN, TRUSTED INVESTOR COUNSEL, Encourages Lennar Corporation Investors to Secure Counsel Before Important Deadline in Securit
- `06:20:06`    bearish FOX    -0.667  0 of 3 headlines positive; 2 negative (class action); 6 law-firm notices counted once | [2026-12-10] Kaplan Fox & Kilsheimer LLP is Investigating Once Upon a Farm, PBC (OFRM) for Possible Securities Law Violations
- `06:20:06`    bearish INTC   -0.600  0 of 5 headlines positive; 3 negative (class action, fraud, lawsuit); 4 law-firm notices counted once | [2026-12-10] Kaplan Fox Alerts Investors to a Deadline for a Securities Fraud Class Action Lawsuit Against Intel Corporation (INTC) on Janua
- `06:20:06`    bearish BAC    -0.600  0 of 5 headlines positive; 4 negative (dropping, decline, sued); 4 law-firm notices counted once | [2026-12-10] Kaplan Fox Urges Investors of Bank of America Corporation (BAC) to Seek a Leadership Role Before December 15, 2026
- `06:20:06`    bearish ALB    -0.571  0 of 7 headlines positive; 4 negative (fraud, investigation, weakness); 2 law-firm notices counted once | [2026-12-10] ALB Investors Have Opportunity to Join Albemarle Corporation Fraud Investigation with SBS Law
- `06:20:06`    bearish GOOGL  -0.500  0 of 8 headlines positive; 4 negative (falls, selloff, resigns) | [2026-12-10] Alphabet (GOOGL) Falls More Steeply Than Broader Market: What Investors Need to Know
## E. Page route

- `06:20:07` api.justhodl.ai/agent/sentiment -> 200 {"from_cache": true, "age_hours": 0.0}
- `06:20:07` ✅ page route answers 200
- `06:20:07` result: clean
