# 7135 - the warehouse answering in Massive's place: rehearsal (read-only), 2026-12-01T23:09+00:00

**Status:** success  
**Duration:** 100.6s  
**Finished:** 2026-12-01T23:11:23+00:00  

## Data

| errors | failed_checks | no_answer | stood_in |
|---|---|---|---|
| 0 | 0 | 9 | 55 |

## Log
## 1. daily bars of stocks and funds

- `23:10:04` 30 names measured (0 not measured: Massive answered too many requests): every bar Massive gave has a stand-in bar on the SAME stamp for 30 names; close within 0.1% on a median 100.0% of bars (worst 98.4%)
- `23:10:04` bars only the stand-in has (the day still forming, or a day Massive has not written yet): 0 names; a stand-in answer took a median 146 ms (slowest 661 ms)
- `23:10:04` ✅ nearly every name has a stand-in bar on each of Massive's stamps
- `23:10:04` ✅ closes agree within 0.1% on 99% of bars or more (median over names)
- `23:10:04` no stand-in answer: []
- `23:10:05` AAPL previous close: Massive [(1796029200000, 354)] | the stand-in [(1796101200000, 351.19)]   (differs - see the note on the day still forming)
- `23:10:06` AAPL newest 5 first: Massive [(1796101200000, 351.19), (1796014800000, 354), (1795755600000, 358.54), (1795582800000, 355.58), (1795496400000, 354.07)] | the stand-in [(1796101200000, 351.19), (1796014800000, 354), (1795755600000, 358.54), (1795582800000, 355.58), (1795496400000, 354.07)]   (differs - see the note on the day still forming)
- `23:10:06` SPY previous close: Massive [(1796029200000, 732.92)] | the stand-in [(1796101200000, 738.95)]   (differs - see the note on the day still forming)
- `23:10:07` SPY newest 5 first: Massive [(1796101200000, 739.05), (1796014800000, 732.92), (1795755600000, 728.32), (1795582800000, 716.7), (1795496400000, 718.78)] | the stand-in [(1796101200000, 738.95), (1796014800000, 732.92), (1795755600000, 728.32), (1795582800000, 716.7), (1795496400000, 718.78)]   (differs - see the note on the day still forming)
## 2. currencies, indexes, coins

- `23:10:08` C:EURUSD: Massive 77 bars, the stand-in 78, the same stamp on 77; close within 0.5% on 76
- `23:10:08` C:USDJPY: Massive 77 bars, the stand-in 80, the same stamp on 77; close within 0.5% on 77
- `23:10:09` C:GBPUSD: Massive 77 bars, the stand-in 78, the same stamp on 77; close within 0.5% on 77
- `23:10:10` C:USDMXN: Massive 77 bars, the stand-in 80, the same stamp on 77; close within 0.5% on 77
- `23:10:11` C:USDBRL: Massive 77 bars, the stand-in 79, the same stamp on 77; close within 0.5% on 76
- `23:10:26` C:USDCNH: the stand-in 78 bars to 2026-12-01; Massive HTTP 429
- `23:10:42` C:AUDUSD: the stand-in 79 bars to 2026-12-01; Massive HTTP 429
- `23:10:58` C:USDCHF: the stand-in 79 bars to 2026-12-01; Massive HTTP 429
- `23:11:14` C:AUDJPY: the stand-in has NO answer (the price bank does not keep it); Massive 77 bars
- `23:11:15` C:EURJPY: the stand-in has NO answer (the price bank does not keep it); Massive 77 bars
- `23:11:16` I:NDX: Massive 64 bars, the stand-in 63, the same stamp on 0; close within 0.5% on 0
- `23:11:16` I:COMP: Massive 64 bars, the stand-in 63, the same stamp on 0; close within 0.5% on 0
- `23:11:17` I:SPX: the stand-in 63 bars to 2026-12-01; Massive HTTP 403
- `23:11:18` I:VIX: the stand-in 63 bars to 2026-12-01; Massive HTTP 403
- `23:11:18` X:BTCUSD: the stand-in has NO answer (the price bank does not keep it); Massive 90 bars
- `23:11:19` X:ETHUSD: the stand-in has NO answer (the price bank does not keep it); Massive 90 bars
- `23:11:20` X:SOLUSD: the stand-in has NO answer (the price bank does not keep it); Massive 90 bars
## 3. the whole-market file and the stock snapshot

- `23:11:20` the session of 2026-12-01: no file in the warehouse yet
- `23:11:20` the session of 2026-11-30: the warehouse's file answers with 12653 names in 104 ms
- `23:11:20` ✅ it is a whole market
- `23:11:20` AAPL snapshot - the stand-in: {"ticker": "AAPL", "day": {"o": 350.985, "h": 351.72, "l": 348.45, "c": 351.19, "v": 37036909.0}, "updated": 1796161200000000000, "prevDay": {"o": 359.045, "h": 359.44, "l": 352.11, "c": 354, "v": 62214921.05225}, "todaysChange": -2.81, "todaysChangePerc": -0.7938}
- `23:11:20` AAPL snapshot - Massive: day {"dv": "39214426.929796", "o": 350.985, "h": 351.72, "l": 348.45, "c": 351.19, "v": 39214426.0, "vw": 350.9069} prevDay close 354 change -0.42655367231638164% (fields ['day', 'min', 'prevDay', 'ticker', 'todaysChange', 'todaysChangePerc', 'updated'])
- `23:11:20` ✅ the stand-in snapshot carries the day's bar and the session before
- `23:11:20` every ticker: 12650 names in 91 ms
- `23:11:21` gainers: [('HXHX', 2175.8621), ('VIVK', 1271.3714), ('CRIS', 1038.673), ('JEM', 658.3784), ('TRUG', 588.716), ('OMH', 162.1495)]
- `23:11:21` an option chain: no answer - no chain is kept (the options bank has no permitted source yet)
## 4. the door itself

- `23:11:21` the switch object today: b'' (none = auto)
- `23:11:21` ✅ the shim's install() puts both doors in place
- `23:11:22` ✅ auto: Massive answered and its own answer came through untouched (63 bars)
- `23:11:22` ✅ off: the same request is answered by the warehouse (fmp-price-bank), the key is not in the answer's address
- `23:11:23` off, through urlopen: 63 bars from fmp-price-bank
- `23:11:23` ✅ off: a request the warehouse cannot answer is refused as a closed account refuses (HTTP 403), without the key
- `23:11:23` ✅ another host is untouched
- `23:11:23` stand-in answers in this section: 2
## 5. engines' own fetching code with Massive switched off

- `23:11:23` ✅ the implied-move engine's own get_spot_price('SPY') -> 739.05 (from the stand-in snapshot)
- `23:11:23` ✅ the regime engine's own collector took the stand-in's previous close of SPY and it passes that engine's rules (one row, adjusted, fresh): [{'T': 'SPY', 'v': 39699874, 'o': 735.52, 'c': 738.95, 'h': 740.24, 'l': 733.44, 't': 1796101200000}]
- `23:11:23` the same collector: C:AUDJPY unavailable (a cross the price bank does not keep - the coins-and-crosses bank is next); C:EURUSD 57 bars
- `23:11:23` the expiry calendar's own option fetch with Massive off: None (no chain kept -> it reports none, as with a closed account)
- `23:11:23` ✅ the doors are taken down again
- `23:11:23` counts: {"asked": 8, "refused": 0, "stood_in": 55, "no_answer": 9, "errors": 0, "bars": 50, "grouped": 1, "snapshot": 4, "options": 0}
- `23:11:23` ✅ the rehearsal is clean
