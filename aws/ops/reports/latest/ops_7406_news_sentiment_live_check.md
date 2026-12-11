# ops 7406 - news sentiment v3: backup, live run, proof of scored articles

**Status:** failure  
**Duration:** 180.3s  
**Finished:** 2026-12-11T06:03:38+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7406_news_sentiment_live_check.py", line 139, in main
    r.kv("result", "clean" if not fails else "%d failed" % len(fails))
TypeError: Report.kv() takes 1 positional argument but 3 were given

```

## Log
## A. Backup

- `06:00:38` before (last_modified 2026-12-11T04:44:10+00:00): generated_at=2026-12-11T04:44:09.043073+00:00 model=claude-haiku-4-5-20251001 count=500 stocks_with_news=472 stocks_scored=0 headlines_scored=None bullish=0 bearish=0 neutral=500 elapsed=37.5
- `06:00:38` ✅ backed up to s3://justhodl-ops-private-857687956942/backups/news-sentiment-v3-2026-12-11/20261211T060037Z/ (sentiment-data.json, function-configuration.json, deployed-package.zip)
## B. Deployed package is v3

- `06:00:38`   attempt 1: headline_tone.py not deployed yet (last_modified 2026-12-07T21:57:43.000+0000); waiting 20s
- `06:00:59`   attempt 2: headline_tone.py not deployed yet (last_modified 2026-12-07T21:57:43.000+0000); waiting 20s
- `06:01:19`   attempt 3: headline_tone.py not deployed yet (last_modified 2026-12-07T21:57:43.000+0000); waiting 20s
- `06:01:39`   attempt 4: headline_tone.py not deployed yet (last_modified 2026-12-07T21:57:43.000+0000); waiting 20s
- `06:01:59`   attempt 5: headline_tone.py not deployed yet (last_modified 2026-12-07T21:57:43.000+0000); waiting 20s
- `06:02:19`   attempt 6: headline_tone.py not deployed yet (last_modified 2026-12-07T21:57:43.000+0000); waiting 20s
- `06:02:39`   attempt 7: headline_tone.py not deployed yet (last_modified 2026-12-07T21:57:43.000+0000); waiting 20s
- `06:03:00` ✅ deployed package holds headline_tone.py (last_modified 2026-12-11T06:02:57.000+0000, sha g2+carsWqcxaCWiZXd+eDxoBhL5D5AKgVFJhsOKfvbg=)
- `06:03:00` ✅ deployed engine makes no AI call and uses score_headlines
## C. Live run

- `06:03:38` invoke 38s status=200 function_error=None body={"statusCode": 200, "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*"}, "body": "{\"success\": true, \"stocks_with_news\": 472, \"stocks_scored\": 472, \"headlines_scored\": 3776, \"method\": \"finance-headline-lexicon-v1\", \"bullish\": 178, \"bearish\": 25, \"neutral\": 297, \"elapsed_seconds\": 37.1}"}
- `06:03:38`    log: === NEWS SENTIMENT v3 START · 2026-12-11T06:03:00.754821+00:00 ===
- `06:03:38`    log: total: 500 | with news 7d: 472
- `06:03:38`    log: fetched headlines for 472 in 36.4s
- `06:03:38`    log: scored 472 stocks, 3776 headlines in 0.39s (finance-headline-lexicon-v1)
- `06:03:38`    log: === DONE · B:178 Bear:25 N:297 · 37.1s ===
- `06:03:38`    log: wrote 451.8 KB
- `06:03:38`    log: XRAY TraceId: 1-6b1b9214-28b4a701442bbf1e27f7a987	SegmentId: c48746f036d676af	Sampled: true
- `06:03:38` ✅ engine ran without a function error
## D. Output read back

- `06:03:38` after (last_modified 2026-12-11T06:03:38+00:00): generated_at=2026-12-11T06:03:37.898069+00:00 model=finance-headline-lexicon-v1 count=500 stocks_with_news=472 stocks_scored=472 headlines_scored=3776 bullish=178 bearish=25 neutral=297 elapsed=37.1
- `06:03:38` method: {"name": "finance-headline-lexicon-v1", "uses_ai": false, "summary": "Each real FMP headline is scored with a fixed finance word and phrase list (negation flips a match, questions count half); a stock's score is the mean headline tone in [-1, 1].", "signal_threshold": 0.15}
- `06:03:38` ✅ sentiment/data.json was rewritten by this run
- `06:03:38` ✅ output names the word-list method
- `06:03:38` ✅ every stock with headlines was scored: 472 of 472 (before: 0)
- `06:03:38` ✅ headlines scored: 3776
- `06:03:38` ✅ stocks with a non-zero score: 388
- `06:03:38` ✅ all scores within -1..1
- `06:03:38`    bullish EXE    +0.750  7 of 8 headlines positive (expand, momentum, expansion); 0 negative | [2026-12-09] How Should Investors Play Expand Energy After a 24.6% YTD Decline?
- `06:03:38`    bullish PH     +0.750  6 of 8 headlines positive (growth, grows, upgraded); 0 negative | [2026-12-10] Parker-Hannifin's $12 Billion Bet on Growth Comes With a Big Test: Debt Reduction
- `06:03:38`    bullish OKTA   +0.688  6 of 8 headlines positive (gain, rallied, jumps); 0 negative | [2026-12-09] Okta's Offerings in High Demand, Shares Gain 158% YTD
- `06:03:38`    bullish TTWO   +0.625  5 of 8 headlines positive (win, exceeds, strong); 0 negative | [2026-12-11] 'Grand Theft Auto VI' caps record-breaking run with top Game Awards win
- `06:03:38`    bearish LEN    -0.875  0 of 8 headlines positive; 7 negative (class action, fraud, losses) | [2026-12-10] ROSEN, TRUSTED INVESTOR COUNSEL, Encourages Lennar Corporation Investors to Secure Counsel Before Important Deadline in Securit
- `06:03:38`    bearish LULU   -0.750  1 of 8 headlines positive (beat); 7 negative (class action, losses, lawsuit) | [2026-12-10] ROSEN, A RANKED AND LEADING LAW FIRM, Encourages lululemon athletica inc. Investors to Secure Counsel Before Important Deadline
- `06:03:38`    bearish INTC   -0.750  0 of 8 headlines positive; 6 negative (class action, fraud, lawsuit) | [2026-12-10] Kaplan Fox Alerts Investors to a Deadline for a Securities Fraud Class Action Lawsuit Against Intel Corporation (INTC) on Janua
- `06:03:38`    bearish BAC    -0.750  0 of 8 headlines positive; 7 negative (class action, dropping, fraud) | [2026-12-10] Kaplan Fox Urges Investors of Bank of America Corporation (BAC) to Seek a Leadership Role Before December 15, 2026
## E. Page route

- `06:03:38` ✗ page route error: HTTP Error 403: Forbidden
