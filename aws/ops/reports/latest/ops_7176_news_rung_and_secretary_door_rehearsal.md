# 7176 - stand-in 1.3.0: the news answer and the secretary's door (read-only), 2026-12-02T20:18+00:00

**Status:** failure  
**Duration:** 19.8s  
**Finished:** 2026-12-02T20:19:02+00:00  

## Log
- `20:18:43` ✅ the module on the runner is stand-in 1.3.0
## 1. the newest news, ours beside Massive's

- `20:18:47` ✅ both answered (ours in 2.2 s; Massive: 200)
- `20:18:47`    ours: 1000 articles 2026-12-01T01:54:12Z .. 2026-12-01T23:15:21Z (the bank's newest day: 2026-12-01, days read 8); Massive: 1000 articles 2026-12-01T11:00:00Z .. 2026-12-02T20:00:02Z
- `20:18:47`    a day, ours / Massive's: {'2026-12-01': '1000/466', '2026-12-02': '0/534'}
- `20:18:47`    publishers, ours: {'The Motley Fool': 217, 'GlobeNewswire Inc.': 469, 'Zacks Investment Research': 314} | Massive's: {'Zacks Investment Research': 578, 'The Motley Fool': 229, 'GlobeNewswire Inc.': 193}
- `20:18:47`    on []: Massive's 0 articles, ours 0, the same title 0 (0% of Massive's)
- `20:18:47`    tickers an article, ours: median 1, none on 110 of 1000; Massive's median 2
- `20:18:47`    our newest article is 20.7 hours older than Massive's newest (the bank writes a day's file once, late in the evening UTC)
- `20:18:47` ✗ the stand-in gives Massive's three publishers, at least four in ten of Massive's own articles on full days, no more than two days behind
- `20:18:47` ✅ an article carries the fields the four engines read: ['article_url', 'description', 'id', 'image_url', 'insights', 'keywords', 'published_utc', 'publisher', 'tickers', 'title']
## 2. the narrative tracker's own walk on the stand-in (30 days, 200 a page, up to 30 pages)

- `20:18:56`    30 pages, 6000 articles in 8.8 s; 2026-11-23T15:27:02Z .. 2026-12-01T23:15:21Z; days with news 9; a day: median 657; more pages left: True
- `20:18:56`    days of the last 30 with no article: ['2026-11-22', '2026-11-21', '2026-11-20', '2026-11-19', '2026-11-18', '2026-11-17', '2026-11-16', '2026-11-15', '2026-11-14', '2026-11-13', '2026-11-12', '2026-11-11', '2026-11-10', '2026-11-09']
- `20:18:56` ✅ the walk pages through without a repeat, newest first, in 9 s
## 3. one ticker's news

- `20:18:57`    AAPL  ours: 8 articles, newest 2026-12-01T22:57:01Z (0.0 s) | Massive: 8, newest 2026-12-02T18:00:01Z
- `20:18:57` ✅ AAPL: every article names the ticker
- `20:18:57`    NVDA  ours: 8 articles, newest 2026-12-01T22:25:00Z (0.0 s) | Massive: not asked
- `20:18:57` ✅ NVDA: every article names the ticker
- `20:18:59`    KO    ours: 8 articles, newest 2026-12-01T16:01:17Z (0.0 s) | Massive: 8, newest 2026-12-02T18:43:01Z
- `20:18:59` ✅ KO: every article names the ticker
- `20:18:59`    PLTR  ours: 8 articles, newest 2026-12-01T18:49:02Z (0.0 s) | Massive: not asked
- `20:18:59` ✅ PLTR: every article names the ticker
- `20:19:00`    HIMS  ours: 3 articles, newest 2026-11-24T15:01:18Z (0.0 s) | Massive: 8, newest 2026-11-24T13:00:03Z
- `20:19:00` ✅ HIMS: every article names the ticker
- `20:19:02`    ZZZZ  ours: 0 articles, newest None (0.0 s) | Massive: 0, newest None
- `20:19:02` ✅ a ticker with no news is an empty answer, not a refusal
## 4. the secretary engine's door, with Massive switched off for this process only

- `20:19:02`    handler massive_door.lambda_handler | the newest 15 news: 15, AAPL's news: 15, snapshots of three: 3, one snapshot: yes, sixty days of bars: 42 | Massive asked 0 times
- `20:19:02` ✅ the door puts the stand-in in place, the warehouse answers all five without Massive, the event reaches the engine
- `20:19:02` Massive was asked 5 small questions; no function was invoked; nothing was written
- `20:19:02` ✗ 1 checks failed
