# ops 7689 - Bloomberg-style commands inside chart.html, part 1 of 3

**Status:** success  
**Duration:** 1079.2s  
**Finished:** 2026-12-13T06:58:33+00:00  

## Data

| chart_changed | commands | empty_page | page_check | panel_ok |
|---|---|---|---|---|
|  | 39 |  |  |  |
| 15 |  | 2 | 12 | 10 |

## Log
- `06:40:34` installing playwright
## by command

- `06:58:33` DES     Security description               [PANEL OK] bars 11587 | {"text": 575, "head": "LAST 338.65 MKT CAP 4.92T P/E 37.59 FWD P/E \u2014 EPS \u2014 DIV YLD \u2014 Total return 1D 1W 1M 3M YTD 1Y -0.81% -2.09% -4.77% +1.92% +24.96% +21.80% Profile Name AAPL Exch"} | 
- `06:58:33` FA      Financial analysis                 [PANEL OK] bars 11587 | {"text": 944, "head": "Financials \u2014 FMP FILING (annual) \u00b7 as of 2026-12-12 Year Revenue Net income EPS GM % OM % NM % FCF FCF % 2026 478.83B 132.18B 9.01 48.8 33 27.6 136.06B 28.4 202"} | 
- `06:58:33` GP      Price graph (default studies)      [CHART CHANGED] bars 11587 | {"canvases": 5, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` GPC     Candle chart                       [CHART CHANGED] bars 11587 | {"canvases": 5, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` GPO     Bar chart (OHLC)                   [CHART CHANGED] bars 11587 | {"canvases": 5, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` GPL     Line chart                         [CHART CHANGED] bars 11587 | {"canvases": 5, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` GIP     Intraday graph + RTH shade         [CHART CHANGED] bars 11587 | {"canvases": 5, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` HP      Historical prices                  [EMPTY PAGE] bars 11587 | {"src": "", "text": 0, "charts": 0, "rows": 0, "bad": []} | 
- `06:58:33` RV      Relative value / vs S&P 500        [PANEL OK] bars 11587 | {"text": 602, "head": "P/E (TTM) 37.59 PEG 1.85 P/S (TTM) 10.28 P/B (TTM) 44.02 EV/EBITDA 28.8 DIV YIELD % 0.32 Valuation \u2014 FMP EOD/TTM \u00b7 as of 2026-12-12 P/E (TTM) 37.59 P/E 10y low "} | 
- `06:58:33` EE      Earnings & estimates               [PANEL OK] bars 11587 | {"text": 290, "head": "TARGET \u2014 UPSIDE \u2014 REC. \u2014 # ANALYSTS \u2014 No analyst estimates in this feed for this name. OpenFIGI symbology master \u00b7 FMP EOD/TTM (2026-12-12) \u00b7 estimate-revisions"} | 
- `06:58:33` ANR     Analyst ratings                    [PAGE CHECK] bars 11587 | {"src": "/analyst-actions.html", "text": 14910, "charts": 0, "rows": 60, "bad": ["unavailable"], "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 9 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1.1% \u00b7 12-11 22:15Z last close BTC 47,967 | 
- `06:58:33` CN      Company news                       [PANEL OK] bars 11587 | {"text": 2110, "head": "Polygon news When Headline Source 2026-12-13 00:45 Bitcoin's Bear Market Could Bottom Between $18,930 and $31,550 if History Repeats The Motley Fool 2026-12-12 "} | 
- `06:58:33` DVD     Dividend history                   [PANEL OK] bars 11587 | {"text": 750, "head": "Dividend Dividend yield \u2014 Dividend rate \u2014 Payout ratio \u2014 Ex-dividend \u2014 5y avg yield \u2014 Trailing annual \u2014 Polygon dividends Ex Pay Cash Freq 2026-11-12 2026-11-16"} | 
- `06:58:33` HDS     Holders / 13F                      [PANEL OK] bars 11587 | {"text": 536, "head": "SEC 13F is quarterly and lagged. Additions/trims are reported holdings, not live institutional prints. Compact index \u2014 full tape is 20MB off this overlay. No 13"} | 
- `06:58:33` OWN     Ownership (13F book)               [PAGE CHECK] bars 11587 | {"src": "/13f.html", "text": 134423, "charts": 0, "rows": 674, "bad": ["unavailable", "unavailable", "Unavailable", "Unavailable"], "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 9 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1.1% \u00b7 | 
- `06:58:33` 13F     13F institutional book             [PAGE CHECK] bars 11587 | {"src": "/13f.html", "text": 136180, "charts": 0, "rows": 674, "bad": ["unavailable", "unavailable", "Unavailable", "Unavailable"], "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 9 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1.1% \u00b7 | 
- `06:58:33` 13D     Activist 13D / 13G filings         [PAGE CHECK] bars 11587 | {"src": "/activist-filings.html", "text": 35539, "charts": 0, "rows": 100, "bad": ["unavailable", "Unavailable", "Unavailable", "Unavailable"], "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 9 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588  | 
- `06:58:33` SPLC    Supply chain                       [PAGE CHECK] bars 11587 | {"src": "/supply-chain.html", "text": 7978, "charts": 0, "rows": 9, "bad": ["unavailable"], "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 9 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1.1% \u00b7 12-11 22:15Z last close BTC 47,967 +2.2 | 
- `06:58:33` CF      Company filings                    [PAGE CHECK] bars 11587 | {"src": "/sec-filings.html", "text": 211906, "charts": 0, "rows": 982, "bad": ["unavailable", "unavailable", "unavailable", "unavailable"], "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 9 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1.1 | 
- `06:58:33` MA      M&A / merger arb                   [PAGE CHECK] bars 11587 | {"src": "/merger-arb.html", "text": 22839, "charts": 1, "rows": 0, "bad": ["unavailable"], "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 9 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1.1% \u00b7 12-11 22:15Z last close BTC 47,967 +2.2% | 
- `06:58:33` CACS    Corporate actions on chart         [CHART CHANGED] bars 11587 | {"canvases": 13, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` ERN     Earnings desk                      [PAGE CHECK] bars 11587 | {"src": "/earnings.html", "text": 33867, "charts": 0, "rows": 117, "bad": ["unavailable"], "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 9 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1.1% \u00b7 12-11 22:15Z last close BTC 47,967 +2.2% | 
- `06:58:33` PEAD    Post-earnings drift                [PAGE CHECK] bars 11587 | {"src": "/earnings-pead.html", "text": 30620, "charts": 0, "rows": 100, "bad": ["unavailable", "Unavailable", "Unavailable", "Unavailable"], "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 9 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1. | 
- `06:58:33` SPIN    Spin-offs                          [PAGE CHECK] bars 11587 | {"src": "/spinoff-desk.html", "text": 15487, "charts": 1, "rows": 0, "bad": ["unavailable", "unavailable"], "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 9 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1.1% \u00b7 12-11 22:15Z last close | 
- `06:58:33` OMON    Options monitor                    [PANEL OK] bars 11587 | {"text": 252, "head": "No Options Starter snapshot for this underlying. OpenFIGI symbology master \u00b7 FMP EOD/TTM (2026-12-12) \u00b7 estimate-revisions \u00b7 earnings-quality \u00b7 earnings-pead \u00b7 "} | 
- `06:58:33` OVME    Options valuation                  [PAGE CHECK] bars 11587 | {"src": "/options.html", "text": 14238, "charts": 0, "rows": 11, "bad": ["unavailable"], "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 9 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1.1% \u00b7 12-11 22:15Z last close BTC 47,967 +2.2% \ | 
- `06:58:33` IVOL    Implied vol / options              [PAGE CHECK] bars 11587 | {"src": "/options.html", "text": 14238, "charts": 0, "rows": 11, "bad": ["unavailable"], "head": "JUSTHODL\u00b7AI As of 12-12 21:51Z \u00b7 9 h old SPX 7,066.2 +0.3% \u00b7 12-11 21:39Z stale COMP 23,588 +1.1% \u00b7 12-11 22:15Z last close BTC 47,967 +2.2% \ | 
- `06:58:33` QR      Quote recap / tape                 [CHART CHANGED] bars 11587 | {"canvases": 13, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` BQ      Quote panel (DES)                  [PANEL OK] bars 11587 | {"text": 575, "head": "LAST 338.65 MKT CAP 4.92T P/E 37.59 FWD P/E \u2014 EPS \u2014 DIV YLD \u2014 Total return 1D 1W 1M 3M YTD 1Y -0.81% -2.09% -4.77% +1.92% +24.96% +21.80% Profile Name AAPL Exch"} | 
- `06:58:33` ALLQ    All quotes / tape                  [CHART CHANGED] bars 11587 | {"canvases": 13, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` TSM     Trade summary / tape               [CHART CHANGED] bars 11587 | {"canvases": 13, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` EVT     Events on chart                    [CHART CHANGED] bars 11587 | {"canvases": 13, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` GPEX    GP with events + news + DVD        [CHART CHANGED] bars 11587 | {"canvases": 13, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` GPV     GP with volume                     [CHART CHANGED] bars 11587 | {"canvases": 13, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` GPF     Fundamentals overlay (FA)          [PANEL OK] bars 11587 | {"text": 542, "head": "P/E (TTM) 37.59 PEG 1.85 P/S (TTM) 10.28 P/B (TTM) 44.02 EV/EBITDA 28.8 DIV YIELD % 0.32 Valuation \u2014 FMP EOD/TTM \u00b7 as of 2026-12-12 P/E (TTM) 37.59 P/E 10y low "} | 
- `06:58:33` TRA     Total return (indexed 100)         [CHART CHANGED] bars 11587 | {"canvases": 17, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` BETA    Beta vs S&P 500                    [CHART CHANGED] bars 11587 | {"canvases": 17, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
- `06:58:33` CORR    Correlation                        [EMPTY PAGE] bars 11587 | {"src": "", "text": 0, "charts": 0, "rows": 0, "bad": []} | 
- `06:58:33` CMP     Compare (add overlay)              [CHART CHANGED] bars 11587 | {"canvases": 17, "legend": "\u25c6\nAAPL \u00b7 D\n\u00d7\nSMA 50\n345.97\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nSMA 200\n308.96\n\u2605\n?\n\u25c9\n\u2699\n\u00d7\nEarnings / Events\n"} | 
## summary

- `06:58:33` ✅ ran 39 commands; 2 need a look: ['HP', 'CORR']
