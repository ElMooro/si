- `00:51:46`   Lambda missing — creating
- `00:51:52` ✅   ✓ created justhodl-flow-dates
**Status:** success  
**Duration:** 100.4s  
**Finished:** 2026-12-24T00:53:26+00:00  

## Data

| problems |
|---|
| 0 |

## Log
- `00:51:54` ✅ justhodl-flow-dates 1.0.0 is deployed
- `00:51:54` scheduler {"phase": "scheduler_configuration", "status": "VERIFIED", "function": "justhodl-flow-dates"}
- `00:51:56` schedule added to the bucket's manifest
- `00:51:57` ✅ schedule ENABLED cron(40 22 * * ? *)
- `00:52:46` START RequestId: 494d5d04-a57c-456b-a365-99edf56aa847 Version: $LATEST
{"ok": true, "as_of": "2026-12-23", "title": "Year-end, Dec 31: no strong push from funds that go back to their mix", "reading": {"date": "2026-12-31", "kind": "year", "from": "2026-11-30", "read_on": "2026-12-23", "final": true, "through": "2026-12-23", "stocks": 0.56, "bonds": -0.53, "gap": 1.09, "side": "middle", "cuts": [-0.86, 2.92], "expected": -0.14, "typical_miss": 2.7, "sessions_left": 5, "quarter": {"from": "2026-09-30", "stocks": -3.3, "bonds": 3.14, "gap": -6.45}}, "events": 27, "expiries": [["2026-12-31", 1633.0, 170.0, 0.0, 11.0], ["2027-01-15", 2213.0, 263.0, 690.0, 6.0], ["2027-01-29", 323.0, 38.0, 0.0, 0.0], ["2027-02-19", 732.0, 170.0, 0.0, 2.0], ["2027-03-19", 1655.0, 417.0, 40.0, 26.0], ["2027-04-16", 404.0, 79.0, 0.0, 3.0], ["2027-05-21", 323.0, 68.0, 0.0, 3.0], ["2027-07-16", 168.0, 42.0, 0.0, 0.0], ["2027-08-20", 140.0, 39.0, 0.0, 0.0], ["2027-09-17", 619.0, 117.0, 178.0, 1.0], ["2027-10-15", 115.0, 35.0, 0.0, 1.0], ["2027-11-19", 115.0, 41.0, 0.0, 1.0], ["2027-12-17", 1517.0, 246.0, 562.0, 2.0]], "collar": null, "share": {"since": "2011-03-31", "n": 63, "share": 0.16649803650559228, "t": 4.43079452585462, "usual": -0.005733994768508013, "miss": 0.006089107546135073, "corr": 0.49343284613791216}, "strict": "after_costs", "signal": null, "notes": {}, "bytes": 24889, "seconds": 49.3}
END RequestId: 494d5d04-a57c-456b-a365-99edf56aa847
REPORT RequestId: 494d5d04-a57c-456b-a365-99edf56aa847	Duration: 49300.81 ms	Billed Duration: 49476 ms	Memory Size: 2048 MB	Max Memory Used: 227 MB	Init Duration: 174.67 ms	

- `00:52:46` ✅ the run finished: {"ok": true, "as_of": "2026-12-23", "title": "Year-end, Dec 31: no strong push from funds that go back to their mix", "reading": {"date": "2026-12-31", "kind": "year", "from": "2026-11-30", "read_on":
- `00:52:47` {
 "title": "Year-end, Dec 31: no strong push from funds that go back to their mix",
 "says": "Stocks are 1.1 points ahead of Treasuries this month, too little for a push either way.",
 "history": "After months like this one the S&P 500 returned +0.2% on average in the last five sessions since 2011 (up 59% of the time, 78 months), against +0.4% in all months.",
 "action": "Nothing here is a reason to buy, trim or wait. Go by your own plan and the market rules.",
 "reading": {
  "date": "2026-12-31",
  "kind": "year",
  "from": "2026-11-30",
  "read_on": "2026-12-23",
  "final": true,
  "through": "2026-12-23",
  "stocks": 0.56,
  "bonds": -0.53,
  "gap": 1.09,
  "side": "middle",
  "cuts": [
   -0.86,
   2.92
  ],
  "expected": -0.14,
  "typical_miss": 2.7,
  "sessions_left": 5,
  "quarter": {
   "from": "2026-09-30",
   "stocks": -3.3,
   "bonds": 3.14,
   "gap": -6.45
  }
 },
 "holders": [
  {
   "who": "US pension plans",
   "low": 23.0,
   "high": 136.0,
   "usual": 23.0,
   "basis": "Fed books",
   "how": "Plans hold $10.0 trillion, 60% of it in stocks. Going all the way back to that mix takes the larger figure; since 2011 they traded about 17% of it within the quarter. They also sell about $57 billion a quarter to pay pensions.",
   "books": {
    "money_bn": 10019.0,
    "stocks_bn": 6028.0,
    "stock_share_pct": 60.2,
    "books_of": "2026-09-30",
    "full_bn": 136.0,
    "usual_bn": 23.0,
    "share_pct": 17.0,
    "every_quarter_bn": -57.0,
    "miss_bn": 61.0
   }
  },
  {
   "who": "Balanced mutual funds",
   "low": -5.0,
   "high": 0,
   "usual": -5.0,
   "basis": "industry total",
   "how": "$1.8 trillion in funds that hold both, taken as 60% stocks (Investment Company Institute, 2026-10). On the month's moves, all the way back.",
   "url": "https://www.ici.org/research/stats/trends_10_26"
  },
  {
   "who": "Target-date retirement funds",
   "low": -13.0,
   "high": 0,
   "usual": null,
   "basis": "industry total",
   "how": "$5.3 trillion, taken as 65% stocks (Sway Research, via 401k Specialist, 2026-06). Most of them trade back within days of a move and steer new savings the same way, so little is left for the date itself.",
   "url": "https://401kspecialistmag.com/mutual-fund-and-cit-assets-grow-11-to-reach-5-3t/"
  },
  {
   "who": "Norway's, Japan's and Switzerland's state funds",
   "low": null,
   "high": null,
   "usual": null,
   "basis": "not published",
   "how": "They trade back too, but publish neither the dates nor the sizes in time. JPMorgan's outside figure includes them."
  }
 ],
 "outside": [
  {
   "for": "2026-12-31",
   "kind": "size",
   "who": "Goldman Sachs model",
   "bn": 63,
   "what": "US pension plans buying US stocks",
   "said": "2026-12-18",
   "via": "Cardano Capital",
   "url": "https://cardanocapital.substack.com/p/pension-fund-rebalancing-how-why"
  },
  {
   "for": "2026-12-31",
   "kind": "size",
   "who": "JPMorgan strategists",
   "bn": 140,
   "what": "all large mixed holders, stocks worldwide",
   "said": "2026-12-17",
   "via": "24/7 Wall St.",
   "url": "https://247wallst.com/investing/2026/12/18/140-billion-of-stock-buying-could-be-coming-before-year-end-jpmorgan-says/"
  }
 ]
}
- `00:52:47` {"date": "2026-12-31", "kind": "quarter_end", "sessions": 4, "total_bn": 1633.0, "delta_bn": 170.0, "financing_bn": 0.0, "spx": {"calls": 916.0, "puts": 580.0, "total": 1496.0, "delta": 150.0, "gamma": 5.3, "financing": 0.0}, "gamma_share": 11.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 847.0, "puts_bn": 505.0, "total_bn": 1352.0, "delta_bn": 134.0}, {"id": "SPY", "name": "S&P 500 fund (SPY)", "calls_bn": 69.0, "puts_bn": 75.0, "total_bn": 144.0, "delta_bn": 16.0}, {"id": "NDX", "name": "Nasdaq 100", "calls_bn": 15.0, "puts_bn": 36.0, "total_bn": 51.0, "delta_bn": 8.0}, {"id": "QQQ", "name": "Nasdaq 100 fund (QQQ)", "calls_bn": 34.0, "puts_bn": 41.0, "total_bn": 75.0, "delta_bn": 10.0}, {"id": "IWM", "name": "Russell 2000 fund (IWM)", "calls_bn": 5.0, "puts_bn": 7.0, "total_bn": 11.0, "delta_bn": 1.0}], "boxes": [], "words": "$1.6 trillion of options end, $170 billion of it mo
- `00:52:47` {"date": "2027-01-15", "kind": "opex_m", "sessions": 14, "total_bn": 2213.0, "delta_bn": 263.0, "financing_bn": 690.0, "spx": {"calls": 741.0, "puts": 1181.0, "total": 1923.0, "delta": 202.0, "gamma": -3.0, "financing": 690.0}, "gamma_share": 6.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 672.0, "puts_bn": 1034.0, "total_bn": 1706.0, "delta_bn": 173.0}, {"id": "SPY", "name": "S&P 500 fund (SPY)", "calls_bn": 70.0, "puts_bn": 147.0, "total_bn": 216.0, "delta_bn": 29.0}, {"id": "NDX", "name": "Nasdaq 100", "calls_bn": 47.0, "puts_bn": 28.0, "total_bn": 75.0, "delta_bn": 18.0}, {"id": "QQQ", "name": "Nasdaq 100 fund (QQQ)", "calls_bn": 79.0, "puts_bn": 84.0, "total_bn": 163.0, "delta_bn": 34.0}, {"id": "IWM", "name": "Russell 2000 fund (IWM)", "calls_bn": 17.0, "puts_bn": 35.0, "total_bn": 52.0, "delta_bn": 9.0}], "boxes": [7000.0, 8000.0], "words": "$2.2 trillion of options end, 
- `00:52:47` {"date": "2027-01-29", "kind": "month_end", "sessions": 23, "total_bn": 323.0, "delta_bn": 38.0, "financing_bn": 0.0, "spx": {"calls": 98.0, "puts": 203.0, "total": 301.0, "delta": 32.0, "gamma": 0.1, "financing": 0.0}, "gamma_share": 0.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 83.0, "puts_bn": 186.0, "total_bn": 269.0, "delta_bn": 25.0}, {"id": "SPY", "name": "S&P 500 fund (SPY)", "calls_bn": 15.0, "puts_bn": 18.0, "total_bn": 33.0, "delta_bn": 7.0}, {"id": "NDX", "name": "Nasdaq 100", "calls_bn": 4.0, "puts_bn": 3.0, "total_bn": 7.0, "delta_bn": 1.0}, {"id": "QQQ", "name": "Nasdaq 100 fund (QQQ)", "calls_bn": 8.0, "puts_bn": 4.0, "total_bn": 13.0, "delta_bn": 4.0}, {"id": "IWM", "name": "Russell 2000 fund (IWM)", "calls_bn": 0.0, "puts_bn": 1.0, "total_bn": 1.0, "delta_bn": 0.0}], "boxes": [], "words": "$323 billion of options end, $38 billion of it moving with the market 
- `00:52:47` {"date": "2027-02-19", "kind": "opex_m", "sessions": 37, "total_bn": 732.0, "delta_bn": 170.0, "financing_bn": 0.0, "spx": {"calls": 229.0, "puts": 411.0, "total": 640.0, "delta": 152.0, "gamma": -1.0, "financing": 0.0}, "gamma_share": 2.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 215.0, "puts_bn": 342.0, "total_bn": 557.0, "delta_bn": 142.0}, {"id": "SPY", "name": "S&P 500 fund (SPY)", "calls_bn": 13.0, "puts_bn": 70.0, "total_bn": 83.0, "delta_bn": 10.0}, {"id": "NDX", "name": "Nasdaq 100", "calls_bn": 10.0, "puts_bn": 17.0, "total_bn": 27.0, "delta_bn": 5.0}, {"id": "QQQ", "name": "Nasdaq 100 fund (QQQ)", "calls_bn": 22.0, "puts_bn": 31.0, "total_bn": 52.0, "delta_bn": 11.0}, {"id": "IWM", "name": "Russell 2000 fund (IWM)", "calls_bn": 4.0, "puts_bn": 7.0, "total_bn": 12.0, "delta_bn": 3.0}], "boxes": [], "words": "$732 billion of options end, $170 billion of it moving with
- `00:52:47` {"date": "2027-03-19", "kind": "opex_q", "sessions": 57, "total_bn": 1655.0, "delta_bn": 417.0, "financing_bn": 40.0, "spx": {"calls": 768.0, "puts": 675.0, "total": 1443.0, "delta": 365.0, "gamma": 10.8, "financing": 40.0}, "gamma_share": 26.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 727.0, "puts_bn": 584.0, "total_bn": 1311.0, "delta_bn": 342.0}, {"id": "SPY", "name": "S&P 500 fund (SPY)", "calls_bn": 41.0, "puts_bn": 91.0, "total_bn": 132.0, "delta_bn": 23.0}, {"id": "NDX", "name": "Nasdaq 100", "calls_bn": 25.0, "puts_bn": 26.0, "total_bn": 52.0, "delta_bn": 13.0}, {"id": "QQQ", "name": "Nasdaq 100 fund (QQQ)", "calls_bn": 51.0, "puts_bn": 81.0, "total_bn": 132.0, "delta_bn": 31.0}, {"id": "IWM", "name": "Russell 2000 fund (IWM)", "calls_bn": 10.0, "puts_bn": 19.0, "total_bn": 29.0, "delta_bn": 8.0}], "boxes": [7050.0], "words": "$1.7 trillion of options end, $417 billion
- `00:52:47` {"date": "2027-04-16", "kind": "opex_m", "sessions": 76, "total_bn": 404.0, "delta_bn": 79.0, "financing_bn": 0.0, "spx": {"calls": 105.0, "puts": 257.0, "total": 362.0, "delta": 73.0, "gamma": -1.5, "financing": 0.0}, "gamma_share": 3.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 97.0, "puts_bn": 225.0, "total_bn": 322.0, "delta_bn": 68.0}, {"id": "SPY", "name": "S&P 500 fund (SPY)", "calls_bn": 8.0, "puts_bn": 32.0, "total_bn": 40.0, "delta_bn": 5.0}, {"id": "NDX", "name": "Nasdaq 100", "calls_bn": 6.0, "puts_bn": 26.0, "total_bn": 31.0, "delta_bn": 2.0}, {"id": "QQQ", "name": "Nasdaq 100 fund (QQQ)", "calls_bn": 2.0, "puts_bn": 3.0, "total_bn": 5.0, "delta_bn": 1.0}, {"id": "IWM", "name": "Russell 2000 fund (IWM)", "calls_bn": 1.0, "puts_bn": 4.0, "total_bn": 6.0, "delta_bn": 2.0}], "boxes": [], "words": "$404 billion of options end, $79 billion of it moving with the market t
- `00:52:47` {"date": "2027-05-21", "kind": "opex_m", "sessions": 101, "total_bn": 323.0, "delta_bn": 68.0, "financing_bn": 0.0, "spx": {"calls": 94.0, "puts": 216.0, "total": 310.0, "delta": 65.0, "gamma": -1.2, "financing": 0.0}, "gamma_share": 3.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 93.0, "puts_bn": 215.0, "total_bn": 308.0, "delta_bn": 65.0}, {"id": "SPY", "name": "S&P 500 fund (SPY)", "calls_bn": 1.0, "puts_bn": 1.0, "total_bn": 2.0, "delta_bn": 1.0}, {"id": "NDX", "name": "Nasdaq 100", "calls_bn": 2.0, "puts_bn": 1.0, "total_bn": 3.0, "delta_bn": 0.0}, {"id": "QQQ", "name": "Nasdaq 100 fund (QQQ)", "calls_bn": 1.0, "puts_bn": 7.0, "total_bn": 8.0, "delta_bn": 2.0}, {"id": "IWM", "name": "Russell 2000 fund (IWM)", "calls_bn": 1.0, "puts_bn": 1.0, "total_bn": 2.0, "delta_bn": 0.0}], "boxes": [], "words": "$323 billion of options end, $68 billion of it moving with the market today
- `00:52:47` {"date": "2027-07-16", "kind": "opex_m", "sessions": 138, "total_bn": 168.0, "delta_bn": 42.0, "financing_bn": 0.0, "spx": {"calls": 71.0, "puts": 96.0, "total": 167.0, "delta": 42.0, "gamma": -0.1, "financing": 0.0}, "gamma_share": 0.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 71.0, "puts_bn": 96.0, "total_bn": 167.0, "delta_bn": 42.0}, {"id": "NDX", "name": "Nasdaq 100", "calls_bn": 0.0, "puts_bn": 0.0, "total_bn": 1.0, "delta_bn": 0.0}], "boxes": [], "words": "$168 billion of options end, $42 billion of it moving with the market today. In S&P 500 options there are more puts than calls."}
- `00:52:47` {"date": "2027-08-20", "kind": "opex_m", "sessions": 163, "total_bn": 140.0, "delta_bn": 39.0, "financing_bn": 0.0, "spx": {"calls": 69.0, "puts": 70.0, "total": 140.0, "delta": 39.0, "gamma": 0.1, "financing": 0.0}, "gamma_share": 0.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 69.0, "puts_bn": 70.0, "total_bn": 140.0, "delta_bn": 39.0}, {"id": "NDX", "name": "Nasdaq 100", "calls_bn": 0.0, "puts_bn": 0.0, "total_bn": 0.0, "delta_bn": 0.0}, {"id": "IWM", "name": "Russell 2000 fund (IWM)", "calls_bn": 0.0, "puts_bn": 0.0, "total_bn": 0.0, "delta_bn": 0.0}], "boxes": [], "words": "$140 billion of options end, $39 billion of it moving with the market today. In S&P 500 options there are calls and puts about equal."}
- `00:52:47` {"date": "2027-09-17", "kind": "opex_q", "sessions": 182, "total_bn": 619.0, "delta_bn": 117.0, "financing_bn": 178.0, "spx": {"calls": 267.0, "puts": 293.0, "total": 560.0, "delta": 101.0, "gamma": -0.3, "financing": 178.0}, "gamma_share": 1.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 250.0, "puts_bn": 277.0, "total_bn": 527.0, "delta_bn": 95.0}, {"id": "SPY", "name": "S&P 500 fund (SPY)", "calls_bn": 17.0, "puts_bn": 16.0, "total_bn": 33.0, "delta_bn": 7.0}, {"id": "NDX", "name": "Nasdaq 100", "calls_bn": 6.0, "puts_bn": 3.0, "total_bn": 9.0, "delta_bn": 2.0}, {"id": "QQQ", "name": "Nasdaq 100 fund (QQQ)", "calls_bn": 22.0, "puts_bn": 17.0, "total_bn": 39.0, "delta_bn": 10.0}, {"id": "IWM", "name": "Russell 2000 fund (IWM)", "calls_bn": 3.0, "puts_bn": 8.0, "total_bn": 11.0, "delta_bn": 3.0}], "boxes": [7000.0, 8000.0], "words": "$619 billion of options end, $117 billion of 
- `00:52:47` {"date": "2027-10-15", "kind": "opex_m", "sessions": 202, "total_bn": 115.0, "delta_bn": 35.0, "financing_bn": 0.0, "spx": {"calls": 65.0, "puts": 49.0, "total": 113.0, "delta": 35.0, "gamma": 0.4, "financing": 0.0}, "gamma_share": 1.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 65.0, "puts_bn": 49.0, "total_bn": 113.0, "delta_bn": 35.0}, {"id": "IWM", "name": "Russell 2000 fund (IWM)", "calls_bn": 0.0, "puts_bn": 2.0, "total_bn": 2.0, "delta_bn": 1.0}], "boxes": [], "words": "$115 billion of options end, $35 billion of it moving with the market today. In S&P 500 options there are more calls than puts."}
- `00:52:47` {"date": "2027-11-19", "kind": "opex_m", "sessions": 227, "total_bn": 115.0, "delta_bn": 41.0, "financing_bn": 0.0, "spx": {"calls": 68.0, "puts": 47.0, "total": 115.0, "delta": 41.0, "gamma": 0.5, "financing": 0.0}, "gamma_share": 1.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 68.0, "puts_bn": 47.0, "total_bn": 115.0, "delta_bn": 41.0}], "boxes": [], "words": "$115 billion of options end, $41 billion of it moving with the market today. In S&P 500 options there are more calls than puts."}
- `00:52:47` {"date": "2027-12-17", "kind": "opex_q", "sessions": 246, "total_bn": 1517.0, "delta_bn": 246.0, "financing_bn": 562.0, "spx": {"calls": 622.0, "puts": 797.0, "total": 1419.0, "delta": 221.0, "gamma": -1.1, "financing": 562.0}, "gamma_share": 2.0, "by": [{"id": "SPX", "name": "S&P 500", "calls_bn": 591.0, "puts_bn": 769.0, "total_bn": 1359.0, "delta_bn": 209.0}, {"id": "SPY", "name": "S&P 500 fund (SPY)", "calls_bn": 31.0, "puts_bn": 28.0, "total_bn": 59.0, "delta_bn": 11.0}, {"id": "NDX", "name": "Nasdaq 100", "calls_bn": 7.0, "puts_bn": 14.0, "total_bn": 20.0, "delta_bn": 5.0}, {"id": "QQQ", "name": "Nasdaq 100 fund (QQQ)", "calls_bn": 24.0, "puts_bn": 30.0, "total_bn": 54.0, "delta_bn": 14.0}, {"id": "IWM", "name": "Russell 2000 fund (IWM)", "calls_bn": 5.0, "puts_bn": 19.0, "total_bn": 24.0, "delta_bn": 6.0}], "boxes": [6000.0, 7000.0, 8000.0], "words": "$1.5 trillion of options end,
- `00:52:47` dealers {'net_bn': 25.4, 'flip': 7259.08, 'call_wall': 8000.0, 'put_wall': 7000.0, 'of': '2026-12-23'} | hedge None | near put {'n': 5, 'above': 5, 'end_from': 0.2, 'end_to': 1.9, 'move_last5': 1.03, 'move_before': 1.01} | near call {'n': 14, 'above': 8, 'end_from': -3.0, 'end_to': 5.1, 'move_last5': 0.58, 'move_before': 0.67}
- `00:52:47` funding [{'d': '2024-12-31', 'rate': 'SOFR', 'bp': 18.0, 'q': True, 'y': True}, {'d': '2025-03-31', 'rate': 'SOFR', 'bp': 10.0, 'q': True, 'y': False}, {'d': '2025-06-30', 'rate': 'SOFR', 'bp': 16.0, 'q': True, 'y': False}, {'d': '2025-09-30', 'rate': 'SOFR', 'bp': 10.0, 'q': True, 'y': False}, {'d': '2025-12-31', 'rate': 'SOFR', 'bp': 21.0, 'q': True, 'y': True}, {'d': '2026-03-31', 'rate': 'SOFR', 'bp': 5.0, 'q': True, 'y': False}, {'d': '2026-06-30', 'rate': 'SOFR', 'bp': 6.0, 'q': True, 'y': False}, {'d': '2026-09-30', 'rate': 'SOFR', 'bp': 3.0, 'q': True, 'y': False}] ['2026-12-22', 4.17] ['2026-12-28', 4.15]
- `00:52:47` last 5 sessions of other months | 10-year Treasuries | {'n': 120, 'mean': 0.2, 'median': 0.19, 'up': 57.0, 'base': 0.12, 'base_up': 56.0, 'worst': -2.2, 'best': 2.6, 't': 0.79} | {'n': 128, 'mean': 0.38, 'median': 0.4, 'up': 66.0, 'base': 0.04, 'base_up': 53.0, 'worst': -1.7, 'best': 3.2, 't': 4.7} | one_period
- `00:52:47` a monthly expiry day | Nasdaq 100 | {'n': 120, 'mean': -0.34, 'median': -0.07, 'up': 47.0, 'base': 0.06, 'base_up': 54.0, 'worst': -6.7, 'best': 4.7, 't': -2.53} | {'n': 128, 'mean': -0.16, 'median': -0.06, 'up': 47.0, 'base': 0.07, 'base_up': 55.0, 'worst': -5.6, 'best': 2.9, 't': -2.14} | holds
- `00:52:47` a quarterly expiry day | S&P 500 | {'n': 60, 'mean': 0.08, 'median': 0.15, 'up': 65.0, 'base': 0.03, 'base_up': 53.0, 'worst': -2.1, 'best': 4.0, 't': 0.36} | {'n': 64, 'mean': -0.19, 'median': -0.08, 'up': 42.0, 'base': 0.05, 'base_up': 54.0, 'worst': -4.3, 'best': 1.5, 't': -2.13} | one_period
- `00:52:47` the week after a monthly expiry | Nasdaq 100 | {'n': 120, 'mean': 0.06, 'median': 0.45, 'up': 59.0, 'base': 0.27, 'base_up': 56.0, 'worst': -11.0, 'best': 8.0, 't': -0.65} | {'n': 128, 'mean': 0.84, 'median': 0.97, 'up': 63.0, 'base': 0.35, 'base_up': 59.0, 'worst': -10.4, 'best': 8.1, 't': 2.14} | one_period
- `00:52:47` the week after the January expiry | 10-year Treasuries | {'n': 15, 'mean': -0.42, 'median': -0.53, 'up': 40.0, 'base': 0.12, 'base_up': 56.0, 'worst': -2.9, 'best': 1.1, 't': -2.18} | {'n': 16, 'mean': 0.32, 'median': 0.18, 'up': 69.0, 'base': 0.04, 'base_up': 53.0, 'worst': -1.1, 'best': 2.2, 't': 1.53} | one_period
- `00:52:47` last 5 sessions of a year | Last year's biggest losers | {'n': 15, 'mean': 1.47, 'median': 1.07, 'up': 93.0, 'base': -0.07, 'base_up': 45.0, 'worst': -0.0, 'best': 5.1, 't': 3.88} | {'n': 15, 'mean': -0.02, 'median': 0.4, 'up': 67.0, 'base': -0.08, 'base_up': 46.0, 'worst': -2.8, 'best': 1.8, 't': 0.13} | one_period
- `00:52:47` first 5 sessions of a year | Last year's biggest losers | {'n': 15, 'mean': 3.43, 'median': 2.39, 'up': 87.0, 'base': -0.07, 'base_up': 45.0, 'worst': -8.7, 'best': 15.8, 't': 2.44} | {'n': 15, 'mean': 1.61, 'median': 0.74, 'up': 60.0, 'base': -0.08, 'base_up': 46.0, 'worst': -3.9, 'best': 7.6, 't': 1.83} | one_period
- `00:52:47` first 10 sessions of a year | Stocks that fell most over five years | {'n': 15, 'mean': 2.26, 'median': 2.31, 'up': 80.0, 'base': 0.34, 'base_up': 51.0, 'worst': -1.7, 'best': 8.3, 't': 2.88} | {'n': 15, 'mean': 2.24, 'median': 1.68, 'up': 73.0, 'base': -0.06, 'base_up': 47.0, 'worst': -9.1, 'best': 11.4, 't': 1.48} | one_period
- `00:52:47` last day of a quarter | Smallest tenth of companies | {'n': 60, 'mean': 0.75, 'median': 0.63, 'up': 78.0, 'base': 0.02, 'base_up': 53.0, 'worst': -3.5, 'best': 3.0, 't': 5.15} | {'n': 63, 'mean': 0.19, 'median': 0.11, 'up': 54.0, 'base': -0.02, 'base_up': 48.0, 'worst': -2.1, 'best': 2.0, 't': 2.07} | holds
- `00:52:47` first 10 sessions of a year | Smallest tenth of companies | {'n': 15, 'mean': 2.56, 'median': 1.93, 'up': 80.0, 'base': 0.21, 'base_up': 54.0, 'worst': -1.7, 'best': 10.5, 't': 2.8} | {'n': 15, 'mean': 1.38, 'median': -0.65, 'up': 47.0, 'base': -0.16, 'base_up': 47.0, 'worst': -4.1, 'best': 13.2, 't': 1.29} | one_period
- `00:52:47` last day of a year | Last year's biggest winners | {'n': 15, 'mean': -0.84, 'median': -0.4, 'up': 7.0, 'base': 0.04, 'base_up': 54.0, 'worst': -3.4, 'best': 0.6, 't': -3.27} | {'n': 15, 'mean': -0.47, 'median': -0.29, 'up': 27.0, 'base': 0.03, 'base_up': 53.0, 'worst': -2.1, 'best': 1.1, 't': -2.07} | holds
- `00:52:47` ✅ every source answered: {}
- `00:52:47` call strike 8060: 0.4 times the busiest strike within 20 points
- `00:52:47` put strike 7245: 0.1 times the busiest strike within 20 points
- `00:52:47` put strike 6110: 0.6 times the busiest strike within 20 points
- `00:53:10` ✅ justhodl-systematic-flows ran: {"ok": true, "dry_run": false, "as_of": "2026-12-23", "markets": 30, "spx_pos": 3.1, "spx_bn": 1.3, "vc_exposure_pct": 45.2, "rp_leverage": 1.73, "events": 18, 
- `00:53:10` ✅ data/systematic-flows.json written, version 1.2.0
- `00:53:10` {"traded_share_pct": 17.0, "assets_bn": 10019.0, "eq_share_pct": 60.2, "coming_month": {"date": "2026-12-31", "kind": "month", "flow_bn": -1.6, "stocks_pct": -0.36, "bonds_pct": -0.43, "through": "2026-12-22", "usual_bn": -0.3}, "coming_quarter": {"date": "2026-12-31", "kind": "quarter", "flow_bn": 186.7, "stocks_pct": -4.36, "bonds_pct": 3.42, "through": "2026-12-22", "usual_bn": 31.1}, "source": {"source": "Fed Z.1 (private and state and local plans, without what employers still owe them)", "as_of": "2026-07-01", "assumed": false}}
- `00:53:18` ✅ justhodl-opex-calendar ran: {"statusCode": 200, "body": "{\"state\": \"POST_OPEX\", \"prev\": \"POST_OPEX\", \"intensity\": 0, \"next_opex\": \"2027-01-15\"}"}
- `00:53:18` ✅ data/opex-calendar.json written, version 1.3
- `00:53:18` {"state": "POST_OPEX", "calendar": {"state": "POST_OPEX", "today": "2026-12-24", "next_opex": "2027-01-15", "prior_opex": "2026-12-18", "days_to_next_opex_trading": 14, "days_since_prior_opex_trading": 4, "is_next_quad_witching": false}, "recommended_trade": {"primary": {"size_guidance": "n/a", "max_loss": "n/a", "expected_horizon": "n/a", "instrument": "No trade. Days around an expiry have been like any other.", "thesis": "In the week after a quarterly expiry the S&P 500 moved +0.10% on average since 2011 (63 cases, ordinary days +0.24%) and -0.23% in 1996-2010 (ordinary days +0.13%).", "expected_return_basis": "In the week after a quarterly expiry the S&P 500 moved +0.10% on average since 2011 (63 cases, ordinary days +0.24%) and -0.23% in 1996-2010 (ordinary days +0.13%)."}, "exit_rules": []}, "long_record": {"words": "In the week after a monthly expiry the S&P 500 moved +0.50% on average since 2011 (128 cases, ordinary days +0.24%) and -0.06% in 1996-2010 (ordinary days +0.13%).", "page": "/flow-dates.html", "tests": 59}, "current_readings": {"next_opex": "2027-01-15", "days_to_next_opex_trading": 14, "days_since_prior_opex_trading": 4, "is_quad_witching": false, "max_pain": 722.0, "spy_current": 731.12, "pin_distance_pct": 1.26, "max_pain_expiry": "2026-12-24", "n_contracts_analyzed": 4231, "top_strikes_by_oi": [{"strike": 700.0}, {"strike": 734.0}, {"strike": 735.0}, {"strike": 745.0}, {"strike": 750.0}, {"strike": 755.0}]}, "dealer_gex_note": null}
- `00:53:26` ✅ justhodl-rebalance-radar ran: {"ok": true, "in_window": true, "rotation_risk": null, "severity": "NO_READING"}
- `00:53:26` ✅ data/rebalance-radar.json written, version 1.1.0
- `00:53:26` {"calendar": {"today": "2026-12-24", "quarter_end": "2026-12-31", "prev_quarter_end": "2026-09-30", "bdays_to_qtr_end": 4, "bdays_since_prev_qtr_end": 60, "in_rebalance_window": true, "window_anchor": "2026-12-31", "window_def": "T-5..T+3 business days around quarter-end"}, "qtd_proxies": {"SPY": {"qtd_pct": -3.7, "d5_pct": 5.5}, "QQQ": {"qtd_pct": -8.4, "d5_pct": 6.0}, "SMH": {"qtd_pct": -25.8, "d5_pct": 4.5}, "IWM": {"qtd_pct": -4.0, "d5_pct": 3.2}, "TLT": {"qtd_pct": 2.7, "d5_pct": -2.1}, "AGG": {"qtd_pct": 0.9, "d5_pct": -0.8}, "GLD": {"qtd_pct": -13.0, "d5_pct": -1.1}, "BTCUSD": {"qtd_pct": -43.8, "d5_pct": 2.9}, "XLE": {"qtd_pct": 0.1, "d5_pct": 7.6}, "XLF": {"qtd_pct": 4.0, "d5_pct": 4.4}}}
