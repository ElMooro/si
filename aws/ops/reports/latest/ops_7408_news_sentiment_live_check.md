# ops 7408 - news sentiment v3: backup, live run, proof of scored articles

**Status:** success  
**Duration:** 243.4s  
**Finished:** 2026-12-11T06:50:45+00:00  

## Log
## A. Backup

- `06:46:42` before (last_modified 2026-12-11T06:33:59+00:00): generated_at=2026-12-11T06:33:58.466110+00:00 model=finance-headline-lexicon-v1 count=500 stocks_with_news=472 stocks_scored=472 headlines_scored=3776 bullish=181 bearish=23 neutral=296 elapsed=36.7
- `06:46:42` ✅ backed up to s3://justhodl-ops-private-857687956942/backups/news-sentiment-v3-2026-12-11/20261211T064641Z/ (sentiment-data.json, function-configuration.json, deployed-package.zip)
## B. Deployed package is v3

- `06:46:42`   attempt 1: headline_tone.py not deployed yet (last_modified 2026-12-11T06:33:27.000+0000); waiting 20s
- `06:47:03`   attempt 2: headline_tone.py not deployed yet (last_modified 2026-12-11T06:33:27.000+0000); waiting 20s
- `06:47:23`   attempt 3: headline_tone.py not deployed yet (last_modified 2026-12-11T06:33:27.000+0000); waiting 20s
- `06:47:43`   attempt 4: headline_tone.py not deployed yet (last_modified 2026-12-11T06:33:27.000+0000); waiting 20s
- `06:48:03`   attempt 5: headline_tone.py not deployed yet (last_modified 2026-12-11T06:33:27.000+0000); waiting 20s
- `06:48:23`   attempt 6: headline_tone.py not deployed yet (last_modified 2026-12-11T06:33:27.000+0000); waiting 20s
- `06:48:44`   attempt 7: headline_tone.py not deployed yet (last_modified 2026-12-11T06:33:27.000+0000); waiting 20s
- `06:49:04`   attempt 8: headline_tone.py not deployed yet (last_modified 2026-12-11T06:33:27.000+0000); waiting 20s
- `06:49:24`   attempt 9: headline_tone.py not deployed yet (last_modified 2026-12-11T06:33:27.000+0000); waiting 20s
- `06:49:44`   attempt 10: headline_tone.py not deployed yet (last_modified 2026-12-11T06:33:27.000+0000); waiting 20s
- `06:50:04` ✅ deployed package holds headline_tone.py (last_modified 2026-12-11T06:50:02.000+0000, sha xi8oang2o8j9FPOvB9A8twVFcDKRGfpNBk+EYibP0bU=)
- `06:50:04` ✅ deployed engine makes no AI call and uses score_headlines
## C. Live run

- `06:50:44` invoke 39s status=200 function_error=None body={"statusCode": 200, "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*"}, "body": "{\"success\": true, \"stocks_with_news\": 472, \"stocks_scored\": 472, \"headlines_scored\": 3776, \"method\": \"finance-headline-lexicon-v1\", \"bullish\": 181, \"bearish\": 22, \"neutral\": 297, \"elapsed_seconds\": 38.4}"}
- `06:50:44`    log: === NEWS SENTIMENT v3 START · 2026-12-11T06:50:05.828892+00:00 ===
- `06:50:44`    log: total: 500 | with news 7d: 472
- `06:50:44`    log: fetched headlines for 472 in 37.0s
- `06:50:44`    log: scored 472 stocks, 3776 headlines in 1.07s (finance-headline-lexicon-v1)
- `06:50:44`    log: === DONE · B:181 Bear:22 N:297 · 38.4s ===
- `06:50:44`    log: wrote 462.7 KB
- `06:50:44`    log: XRAY TraceId: 1-6b1b9d1c-284fe3713974f87744e91e1b	SegmentId: 76a9719ee829580d	Sampled: true
- `06:50:44` ✅ engine ran without a function error
## D. Output read back

- `06:50:44` after (last_modified 2026-12-11T06:50:45+00:00): generated_at=2026-12-11T06:50:44.224044+00:00 model=finance-headline-lexicon-v1 count=500 stocks_with_news=472 stocks_scored=472 headlines_scored=3776 bullish=181 bearish=22 neutral=297 elapsed=38.4
- `06:50:44` method: {"name": "finance-headline-lexicon-v1", "uses_ai": false, "summary": "Each real FMP headline is scored with a fixed finance word and phrase list (negation flips a match, questions count half); a stock's score is the mean headline tone in [-1, 1].", "signal_threshold": 0.15}
- `06:50:44` ✅ sentiment/data.json was rewritten by this run
- `06:50:44` ✅ output names the word-list method
- `06:50:44` ✅ every stock with headlines was scored: 472 of 472 (before: 472)
- `06:50:44` ✅ headlines scored: 3776
- `06:50:44` ✅ stocks with a non-zero score: 387
- `06:50:44` ✅ all scores within -1..1
- `06:50:44` law-firm notices seen: 50, in 21 stocks
- `06:50:44`    FOX +0.000 neutral no headline about this stock
- `06:50:44`    FOXA +0.250 bullish 2 of 8 headlines positive (strong, growth, momentum); 0 negative
- `06:50:44`    bullish PH     +0.750  6 of 8 headlines positive (growth, grows, upgraded); 0 negative | [2026-12-10] Parker-Hannifin's $12 Billion Bet on Growth Comes With a Big Test: Debt Reduction
- `06:50:44`    bullish OKTA   +0.688  6 of 8 headlines positive (gain, rallied, jumps); 0 negative | [2026-12-09] Okta's Offerings in High Demand, Shares Gain 158% YTD
- `06:50:44`    bullish TRGP   +0.667  4 of 6 headlines positive (growth, momentum, boost); 0 negative | [2026-12-08] 2027 Midstream/MLP Outlook Steady Amid Macro Shifts
- `06:50:44`    bullish TTWO   +0.625  5 of 8 headlines positive (win, exceeds, strong); 0 negative | [2026-12-11] 'Grand Theft Auto VI' caps record-breaking run with top Game Awards win
- `06:50:44`    bullish SNPS   +0.562  5 of 8 headlines positive (rises, wins, record); 0 negative | [2026-12-10] SNPS Stock Rises 9% Post Q4 Results: Should You Buy, Sell or Hold?
- `06:50:44`    bullish APH    +0.562  6 of 8 headlines positive (momentum, strong, growth); 1 negative (drop) | [2026-12-10] Is Amphenol Corp (APH) a Bargain After 5.2% Drop? GF Value Says Undervalued
- `06:50:44`    bearish LEN    -0.667  0 of 3 headlines positive; 2 negative (class action, fraud, lawsuit); 6 law-firm notices counted once | [2026-12-10] ROSEN, TRUSTED INVESTOR COUNSEL, Encourages Lennar Corporation Investors to Secure Counsel Before Important Deadline in Securit
- `06:50:44`    bearish INTC   -0.600  0 of 5 headlines positive; 3 negative (class action, fraud, lawsuit); 4 law-firm notices counted once | [2026-12-10] Kaplan Fox Alerts Investors to a Deadline for a Securities Fraud Class Action Lawsuit Against Intel Corporation (INTC) on Janua
- `06:50:44`    bearish ALB    -0.571  0 of 7 headlines positive; 4 negative (fraud, investigation, weakness); 2 law-firm notices counted once | [2026-12-10] ALB Investors Have Opportunity to Join Albemarle Corporation Fraud Investigation with SBS Law
- `06:50:44`    bearish GOOGL  -0.500  0 of 8 headlines positive; 4 negative (falls, selloff, resigns) | [2026-12-10] Alphabet (GOOGL) Falls More Steeply Than Broader Market: What Investors Need to Know
- `06:50:44`    bearish GOOG   -0.500  0 of 8 headlines positive; 4 negative (falls, selloff, resigns) | [2026-12-10] Alphabet (GOOGL) Falls More Steeply Than Broader Market: What Investors Need to Know
- `06:50:44`    bearish BA     -0.500  0 of 6 headlines positive; 3 negative (class action, losses, lawsuit); 3 law-firm notices counted once | [2026-12-10] Boeing Shareholder Alert: ClaimsFiler Reminds Investors With Losses In Excess Of $100,000 Of Lead Plaintiff Deadline In Class A
## E. Page route

- `06:50:45` api.justhodl.ai/agent/sentiment -> 200 {"from_cache": true, "age_hours": 0.0}
- `06:50:45` ✅ page route answers 200
- `06:50:45` result: clean
