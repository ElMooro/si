## 1. deploy (bridge, the deploy queue is long) and schedule

**Status:** success  
**Duration:** 200.3s  
**Finished:** 2026-12-17T07:58:17+00:00  

## Data

| as_of | breadth | generated | members | pick_docs | problems | rows | survivorship | trades | window |
|---|---|---|---|---|---|---|---|---|---|
|  |  | 2026-12-17T07:56:34+00:00 |  |  |  |  |  | {'trades': 93864, 'first_year': 1996, 'last_year': 2026, 'hold_mean': 0.1377} | {'sessions': 252, 'crypto_days': 365, 'from': '1996-01-01', 'split_year': 2011} |
|  |  |  |  |  |  |  | {'members_1996': 489, 'removed_since_1996': 685, 'removed_with_prices': 304, 'reused_tickers_left_out': 152, 'member_quarters': 61810, 'member_quarters_with_prices': 49093, 'coverage': 0.7943, 'changes_from': '1957-03-04', 'pick_months': 371} |  |  |
| 2026-12-16 | {'Sell': 0, 'Watch': 386, 'Hold': 111} |  | 497 | {'data/portfolio-builder.json': 6} |  | 579 |  |  |  |
|  |  |  |  |  | 0 |  |  |  |  |

## Log
- `07:54:57` ✅ role matches config.json
- `07:54:57` zip 1326784 bytes
- `07:54:57`   Lambda missing — creating
- `07:55:02` ✅   ✓ created justhodl-sell-rules
- `07:55:02` ✅ justhodl-sell-rules Active, 3008 MB, 900 s, modified 2026-12-17T07:54:57.973+0000
- `07:55:02` scheduler {"phase": "scheduler_configuration", "status": "VERIFIED", "function": "justhodl-sell-rules"}
- `07:55:02` ✅ schedule justhodl-sell-rules-daily cron(25 0 * * ? *) ENABLED
- `07:55:03` ✅ bucket schedule manifest: added justhodl-sell-rules-daily (backup in the private bucket)
## 2. runs

- `07:58:17` run 1, 194 s: symbols 1270, series 885, behind 0, signals 579, tested True, note None, notes 224
- `07:58:17` notes (first 60): {"BAMLH0A0HYM2": "not served", "DCOILWTICO": "not served", "DGS10": "not served", "DTWEXBGS": "not served", "ABS": "not served", "ACAS": "not served", "ACKH": "not served", "AFS-A": "not served", "AHM": "not served", "ANDW": "not served", "ANR": "not served", "APCC": "not served", "ASN": "not served", "AW": "not served", "AWE": "not served", "AYE": "not served", "AZA-A": "not served", "BCR": "not served", "BDK": "not served", "BEV": "not served", "BGEN": "not served", "BJS": "not served", "BKB": "not served", "BLS": "not served", "BLY": "not served", "BMC": "not served", "BMET": "not served", "BMGCA": "not served", "BRL": "not served", "BS": "not served", "BSC": "not served", "BXLT": "not served", "CBE": "not served", "CBSS": "not served", "CEPH": "not served", "CFC": "not served", "CFL": "not served", "CFN": "not served", "CGP": "not served", "CIN": "not served", "CMB": "not served", "CMCSK": "not served", "CMVT": "not served", "CMX": "not served", "CNG": "not served", "CNW": "not served", "COC-B": "not served", "COV": "not served", "CPQ": "not served", "CSE": "not served", "CVH": "not served", "CYM": "not served", "CYR": "not served", "DF": "not served", "DGN": "not served", "DJ": "not served", "DPH": "not served", "DPS": "not served", "DWD": "not served", "DWDP": "not served"}
## 3. what it says

- `07:58:17` hold 12 months (picks): {"picks": {"n": 26795, "mean_hold": 0.1468, "median_hold": 0.07858, "sd_hold": 1.26143, "cvar5_hold": -0.51963, "win_hold": 0.657, "pain_hold": -0.23948, "rr_hold": 0.2825}, "all": {"n": 67069, "mean_hold": 0.13406, "median_hold": 0.08407, "sd_hold": 0.86287, "cvar5_hold": -0.50028, "win_hold": 0.6567, "pain_hold": -0.23671, "rr_hold": 0.268}}
- `07:58:17` stop8       picks n 26795 mean 0.09019 vs hold 0.1468 | worst5% -0.16051 vs -0.51963 | saved 0.28759 given up -0.287 | verdict {"all": "mixed", "all_every": "mixed", "stock": "mixed", "fund": "mixed", "index": "mixed", "bond": "hurts", "commodity": "works", "currency": "mixed", "crypto": "mixed"}
- `07:58:17` stop15      picks n 26795 mean 0.11014 vs hold 0.1468 | worst5% -0.22774 vs -0.51963 | saved 0.21597 given up -0.16815 | verdict {"all": "mixed", "all_every": "mixed", "stock": "mixed", "fund": "mixed", "index": "mixed", "bond": "hurts", "commodity": "works", "currency": "mixed", "crypto": "mixed"}
- `07:58:17` dist        picks n 26795 mean 0.03885 vs hold 0.1468 | worst5% -0.10432 vs -0.51963 | saved 0.37486 given up -0.64594 | verdict {"all": "mixed", "all_every": "mixed", "stock": "mixed", "fund": "mixed", "index": "mixed", "bond": "hurts", "commodity": "works", "currency": "works", "crypto": "mixed"}
- `07:58:17` sma10m      picks n 26795 mean 0.09777 vs hold 0.1468 | worst5% -0.27496 vs -0.51963 | saved 0.25883 given up -0.25035 | verdict {"all": "mixed", "all_every": "mixed", "stock": "mixed", "fund": "mixed", "index": "mixed", "bond": "hurts", "commodity": "works", "currency": "works", "crypto": "mixed"}
- `07:58:17` trail20     picks n 26795 mean 0.08009 vs hold 0.1468 | worst5% -0.23417 vs -0.51963 | saved 0.25403 given up -0.37785 | verdict {"all": "mixed", "all_every": "mixed", "stock": "mixed", "fund": "mixed", "index": "mixed", "bond": "hurts", "commodity": "works", "currency": "works", "crypto": "hurts"}
- `07:58:17` death       picks n 26795 mean 0.10464 vs hold 0.1468 | worst5% -0.33228 vs -0.51963 | saved 0.21872 given up -0.1859 | verdict {"all": "mixed", "all_every": "mixed", "stock": "mixed", "fund": "mixed", "index": "mixed", "bond": "hurts", "commodity": "works", "currency": "works", "crypto": "mixed"}
- `07:58:17` ma200       picks n 26795 mean 0.06996 vs hold 0.1468 | worst5% -0.22415 vs -0.51963 | saved 0.29479 given up -0.39869 | verdict {"all": "mixed", "all_every": "mixed", "stock": "mixed", "fund": "mixed", "index": "mixed", "bond": "mixed", "commodity": "works", "currency": "works", "crypto": "mixed"}
- `07:58:17` tsmom       picks n 26795 mean 0.12117 vs hold 0.1468 | worst5% -0.39355 vs -0.51963 | saved 0.14567 given up -0.10144 | verdict {"all": "mixed", "all_every": "mixed", "stock": "mixed", "fund": "mixed", "index": "mixed", "bond": "hurts", "commodity": "hurts", "currency": "works", "crypto": "mixed"}
- `07:58:17` rs3m        picks n 26795 mean 0.0987 vs hold 0.1468 | worst5% -0.32472 vs -0.51963 | saved 0.22865 given up -0.2961 | verdict {"all": "mixed", "all_every": "mixed", "stock": "mixed", "fund": "mixed", "index": "mixed", "bond": "mixed", "commodity": "works", "currency": "mixed", "crypto": "mixed"}
- `07:58:17` regime      picks n 26795 mean 0.108 vs hold 0.1468 | worst5% -0.3586 vs -0.51963 | saved 0.21425 given up -0.23085 | verdict {"all": "mixed", "all_every": "mixed", "stock": "hurts", "fund": "mixed", "index": "mixed", "bond": "hurts", "commodity": "works", "currency": "works", "crypto": "works"}
- `07:58:17` time3m      picks n 26795 mean 0.11836 vs hold 0.1468 | worst5% -0.39759 vs -0.51963 | saved 0.15684 given up -0.13029 | verdict {"all": "mixed", "all_every": "mixed", "stock": "hurts", "fund": "mixed", "index": "mixed", "bond": "mixed", "commodity": "mixed", "currency": "mixed", "crypto": "mixed"}
- `07:58:17` ma50        picks n 26795 mean 0.02919 vs hold 0.1468 | worst5% -0.11115 vs -0.51963 | saved 0.37168 given up -0.68471 | verdict {"all": "mixed", "all_every": "mixed", "stock": "mixed", "fund": "mixed", "index": "mixed", "bond": "mixed", "commodity": "works", "currency": "works", "crypto": "hurts"}
- `07:58:17` stack_full  picks n 26795 mean 0.02351 vs hold 0.1468 | worst5% -0.10684 vs -0.51963 | saved 0.3757 given up -0.72203 | verdict {"all": "mixed", "all_every": "mixed", "stock": "hurts", "fund": "mixed", "index": "mixed", "bond": "mixed", "commodity": "works", "currency": "works", "crypto": "hurts"}
- `07:58:17` chand3      picks n 26795 mean 0.02353 vs hold 0.1468 | worst5% -0.10694 vs -0.51963 | saved 0.37555 given up -0.7217 | verdict {"all": "mixed", "all_every": "mixed", "stock": "hurts", "fund": "mixed", "index": "mixed", "bond": "mixed", "commodity": "works", "currency": "works", "crypto": "hurts"}
- `07:58:17` stack_trend picks n 26795 mean 0.02351 vs hold 0.1468 | worst5% -0.10688 vs -0.51963 | saved 0.37563 given up -0.72184 | verdict {"all": "mixed", "all_every": "mixed", "stock": "hurts", "fund": "mixed", "index": "mixed", "bond": "mixed", "commodity": "works", "currency": "works", "crypto": "hurts"}
- `07:58:17` ext50       picks n 26795 mean 0.10197 vs hold 0.1468 | worst5% -0.48721 vs -0.51963 | saved 0.06513 given up -0.29355 | verdict {"all": "hurts", "all_every": "hurts", "stock": "hurts", "fund": "mixed", "index": "mixed", "bond": "hurts", "commodity": "mixed", "currency": "hurts", "crypto": "hurts"}
- `07:58:17` volshock    picks n 26795 mean 0.09198 vs hold 0.1468 | worst5% -0.44644 vs -0.51963 | saved 0.10113 given up -0.27353 | verdict {"all": "mixed", "all_every": "mixed", "stock": "mixed", "fund": "mixed", "index": "mixed", "bond": "hurts", "commodity": "mixed", "currency": "mixed", "crypto": "mixed"}
- `07:58:17` tp25trail   picks n 26795 mean 0.09283 vs hold 0.1468 | worst5% -0.49081 vs -0.51963 | saved 0.08724 given up -0.39022 | verdict {"all": "hurts", "all_every": "hurts", "stock": "hurts", "fund": "hurts", "index": "hurts", "bond": "mixed", "commodity": "mixed", "currency": "mixed", "crypto": "hurts"}
- `07:58:17` tp25        picks n 26795 mean 0.08352 vs hold 0.1468 | worst5% -0.49057 vs -0.51963 | saved 0.09417 given up -0.48833 | verdict {"all": "hurts", "all_every": "hurts", "stock": "hurts", "fund": "hurts", "index": "hurts", "bond": "mixed", "commodity": "mixed", "currency": "mixed", "crypto": "hurts"}
- `07:58:17` ✅ more than a thousand buys tested
- `07:58:17` ✅ test starts in 1996: 1996-01-01
- `07:58:17` ✅ S&P 500 fund first in the signals (SPY)
- `07:58:17` SPY fund Watch | Cut | fires ['ma50', 'ma200', 'dist', 'chand3']
- `07:58:17` AAPL stock Watch | Cut | fires ['ma50', 'dist', 'chand3']
- `07:58:17` GOOGL stock Watch | Cut | fires ['ma50', 'ma200', 'sma10m', 'tsmom', 'dist', 'chand3', 'trail20', 'stack_trend']
- `07:58:17` MSFT stock Watch | Cut | fires ['ma50', 'ma200', 'tsmom', 'dist', 'chand3', 'trail20']
- `07:58:17` NVDA stock Watch | Cut | fires ['ma50', 'ma200', 'sma10m', 'tsmom', 'rs3m', 'volshock', 'dist', 'chand3', 'trail20', 'stack_trend']
- `07:58:17` AMZN stock Watch | Cut | fires ['ma50', 'dist', 'chand3']
- `07:58:17` META stock Hold |  | fires ['tsmom', 'chand3']
- `07:58:17` AVGO stock Watch | Cut | fires ['ma200', 'sma10m', 'tsmom', 'trail20']
- `07:58:17` TSLA stock Watch | Cut | fires ['ma50', 'ma200', 'tsmom', 'dist', 'chand3', 'trail20']
- `07:58:17` LLY stock Hold |  | fires ['dist', 'chand3']
- `07:58:17` BRK-B stock Watch | Cut | fires ['ma50', 'dist', 'chand3']
- `07:58:17` WMT stock Watch | Cut | fires ['ma50', 'dist', 'chand3']
- `07:58:17` Sell examples: ['SLV', 'USO', 'PPLT', 'DBC', 'DBA', 'CPER', 'UNG', 'FXF', 'FXY', 'FXE', 'FXB', 'FXA', 'AUDUSD', 'EURUSD', 'GBPUSD']
- `07:58:17` Watch examples: ['SPY', 'AAPL', 'GOOGL', 'MSFT', 'NVDA', 'AMZN', 'AVGO', 'TSLA', 'BRK-B', 'WMT', 'MU', 'JPM', 'AMD', 'JNJ', 'XOM', 'ABBV', 'COST', 'QQQ', 'KO', 'CVX', 'ORCL', 'MRK', 'HD', 'BAC', 'UNH']
