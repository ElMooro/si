# 7176 - stand-in 1.3.0: the news answer and the secretary's door (read-only), 2026-12-02T20:21+00:00

**Status:** success  
**Duration:** 19.5s  
**Finished:** 2026-12-02T20:21:26+00:00  

## Log
- `20:21:07` ✅ the module on the runner is stand-in 1.3.0
## 1. the newest news, ours beside Massive's

- `20:21:11` ✅ both answered (ours in 2.1 s; Massive: 200)
- `20:21:11`    ours: 1000 articles 2026-11-30T21:05:00Z .. 2026-12-01T23:15:21Z (the bank's newest day: 2026-12-01, days read 8); Massive: 1000 articles 2026-12-01T11:00:00Z .. 2026-12-02T20:00:02Z
- `20:21:11`    a day, ours / Massive's: {'2026-11-30': '83/0', '2026-12-01': '917/466', '2026-12-02': '0/534'}
- `20:21:11`    publishers, ours: {'The Motley Fool': 235, 'GlobeNewswire Inc.': 430, 'Zacks Investment Research': 335} | Massive's: {'Zacks Investment Research': 578, 'The Motley Fool': 229, 'GlobeNewswire Inc.': 193}
- `20:21:11`    in 2026-12-01T11:00:00Z .. 2026-12-01T23:15:21Z: Massive's 188 articles, the same title in ours 161 (86% of Massive's)
- `20:21:11`    tickers an article, ours: median 1, none on 0 of 1000; Massive's median 2
- `20:21:11`    our newest article is 20.7 hours older than Massive's newest (the bank writes a day's file once, late in the evening UTC)
- `20:21:11` ✅ the stand-in gives Massive's three publishers, every article with a ticker, at least four in ten of Massive's own articles in the stretch both cover, no more than two days behind
- `20:21:11` ✅ an article carries the fields the four engines read: ['article_url', 'description', 'id', 'image_url', 'insights', 'keywords', 'published_utc', 'publisher', 'tickers', 'title']
## 2. the narrative tracker's own walk on the stand-in (30 days, 200 a page, up to 30 pages)

- `20:21:20`    30 pages, 6000 articles in 8.8 s; 2026-11-22T00:41:00Z .. 2026-12-01T23:15:21Z; days with news 10; a day: median 783; more pages left: True
- `20:21:20`    days of the last 30 with no article: ['2026-11-21', '2026-11-20', '2026-11-19', '2026-11-18', '2026-11-17', '2026-11-16', '2026-11-15', '2026-11-14', '2026-11-13', '2026-11-12', '2026-11-11', '2026-11-10', '2026-11-09', '2026-11-08']
- `20:21:20` ✅ the walk pages through without a repeat, newest first, in 9 s
## 3. one ticker's news

- `20:21:21`    AAPL  ours: 8 articles, newest 2026-12-01T22:57:01Z (0.0 s) | Massive: 8, newest 2026-12-02T18:00:01Z
- `20:21:21` ✅ AAPL: every article names the ticker
- `20:21:21`    NVDA  ours: 8 articles, newest 2026-12-01T22:25:00Z (0.0 s) | Massive: not asked
- `20:21:21` ✅ NVDA: every article names the ticker
- `20:21:23`    KO    ours: 8 articles, newest 2026-12-01T16:01:17Z (0.0 s) | Massive: 8, newest 2026-12-02T18:43:01Z
- `20:21:23` ✅ KO: every article names the ticker
- `20:21:23`    PLTR  ours: 8 articles, newest 2026-12-01T18:49:02Z (0.0 s) | Massive: not asked
- `20:21:23` ✅ PLTR: every article names the ticker
- `20:21:24`    HIMS  ours: 3 articles, newest 2026-11-24T15:01:18Z (0.0 s) | Massive: 8, newest 2026-11-24T13:00:03Z
- `20:21:24` ✅ HIMS: every article names the ticker
- `20:21:26`    ZZZZ  ours: 0 articles, newest None (0.0 s) | Massive: 0, newest None
- `20:21:26` ✅ a ticker with no news is an empty answer, not a refusal
## 4. the secretary engine's door, with Massive switched off for this process only

- `20:21:26`    handler massive_door.lambda_handler | the newest 15 news: 15, AAPL's news: 15, snapshots of three: 3, one snapshot: yes, sixty days of bars: 42 | Massive asked 0 times
- `20:21:26` ✅ the door puts the stand-in in place, the warehouse answers all five without Massive, the event reaches the engine
- `20:21:26` Massive was asked 5 small questions; no function was invoked; nothing was written
- `20:21:26` ✅ clean
