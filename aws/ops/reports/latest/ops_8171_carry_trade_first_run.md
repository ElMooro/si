- `05:33:42` deployed 2026-12-16T05:33:20.000+0000, 1536 MB, 900 s
- `05:33:43` schedule cron(25 22 * * ? *) ENABLED
**Status:** success  
**Duration:** 267.1s  
**Finished:** 2026-12-16T05:35:08+00:00  

## Log
- `05:33:44` ✅ bucket schedule manifest: added justhodl-carry-trade-daily (backup backups/carry-trade-20261216T053343Z/ in the private bucket)
- `05:35:07` log: INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
# today

- `05:35:07` {"date": "2026-12-16", "gauge": 69.0, "threshold": 60, "warning": true, "level": "HIGH", "gauge_1w": 49.0, "gauge_1m": 70.0, "gauge_1y": 47.0, "liquidity": 2.2, "liquidity_state": "NEUTRAL", "liquidity_1m": -20.0, "liquidity_3m": -40.4, "liquidity_1y": 58.5, "yen_basket": {"members": ["AUD", "NOK", "GBP"], "gap_pct": 2.66, "r1m_pct": -2.36, "r3m_pct": -3.19, "r1y_pct": 2.99, "dd63_pct": -4.64}}
# unwind gauge record

- `05:35:07` threshold 60, weights {"crowd": 0.0, "calm": 0.0, "stretch": 0.0664, "gap_shrink": 0.0954, "boj": 0.0041, "yen_up": 0.1452, "vol_up": 0.0747, "vix_up": 0.195, "credit": 0.278, "break": 0.1411}
- `05:35:07` train: {"days": 3654, "on_days": 901, "on_share_pct": 24.7, "fall_odds_when_on_pct": 32.4, "fall_odds_any_day_pct": 23.3, "lift": 1.39, "unwinds": 20, "caught": 19, "missed": 1, "caught_list": ["1997-04-29", "1998-08-11", "1999-05-19", "2000-02-22", "2000-07-26", "2001-01-11", "2001-05-18", "2002-06-12", "2003-07-01", "2004-03-08", "2005-12-06", "2007-02-23", "2007-07-23", "2007-10-11", "2008-07-22", "2009-04-13", "2009-10-23", "2010-01-07", "2010-05-03"], "missed_list": ["2009-06-12"], "median_lead_days": 49, "warnings": 55, "warnings_followed": 31, "false_alarms": 24, "years": "1996-2010", "base": 21.8}
- `05:35:07` test: {"days": 4125, "on_days": 1038, "on_share_pct": 25.2, "fall_odds_when_on_pct": 17.7, "fall_odds_any_day_pct": 18.9, "lift": 0.94, "unwinds": 19, "caught": 19, "missed": 0, "caught_list": ["2011-02-21", "2011-07-07", "2012-03-19", "2013-04-11", "2014-11-24", "2015-05-15", "2015-12-04", "2016-03-31", "2017-01-27", "2018-01-05", "2018-12-03", "2019-07-16", "2020-01-16", "2021-05-27", "2021-10-20", "2022-04-21", "2022-10-31", "2024-07-04", "2025-03-27"], "missed_list": [], "median_lead_days": 55, "warnings": 68, "warnings_followed": 35, "false_alarms": 33, "years": "2011-2026", "base": 18.9}
- `05:35:07` all: {"days": 7779, "on_days": 1939, "on_share_pct": 24.9, "fall_odds_when_on_pct": 24.5, "fall_odds_any_day_pct": 21.0, "lift": 1.17, "unwinds": 39, "caught": 38, "missed": 1, "caught_list": ["1997-04-29", "1998-08-11", "1999-05-19", "2000-02-22", "2000-07-26", "2001-01-11", "2001-05-18", "2002-06-12", "2003-07-01", "2004-03-08", "2005-12-06", "2007-02-23", "2007-07-23", "2007-10-11", "2008-07-22", "2009-04-13", "2009-10-23", "2010-01-07", "2010-05-03", "2011-02-21", "2011-07-07", "2012-03-19", "2013-04-11", "2014-11-24", "2015-05-15", "2015-12-04", "2016-03-31", "2017-01-27", "2018-01-05", "2018-12-03", "2019-07-16", "2020-01-16", "2021-05-27", "2021-10-20", "2022-04-21", "2022-10-31", "2024-07-04", "2025-03-27"], "missed_list": ["2009-06-12"], "median_lead_days": 51, "warnings": 123, "warnings_followed": 66, "false_alarms": 57}
# triggers now

- `05:35:07` calm rank 95.0 (carry basket volatility 6.3% a year) weight 0.0 train {'days_high': 883, 'fall_odds_pct': 5.8, 'lift': 0.27} test {'days_high': 1309, 'fall_odds_pct': 20.2, 'lift': 1.07}
- `05:35:07` vix_up rank 95.0 (VIX +6.4 points in 2 weeks) weight 0.195 train {'days_high': 782, 'fall_odds_pct': 32.1, 'lift': 1.47} test {'days_high': 811, 'fall_odds_pct': 18.4, 'lift': 0.97}
- `05:35:07` break rank 89.0 (carry basket -2.4% in a month) weight 0.1411 train {'days_high': 831, 'fall_odds_pct': 29.2, 'lift': 1.34} test {'days_high': 715, 'fall_odds_pct': 13.7, 'lift': 0.72}
- `05:35:07` boj rank 81.0 (Japan 2-year yield +0.36 points in 6 months) weight 0.0041 train {'days_high': 574, 'fall_odds_pct': 22.0, 'lift': 1.01} test {'days_high': 1371, 'fall_odds_pct': 15.8, 'lift': 0.84}
- `05:35:07` credit rank 81.0 (spread +0.09 points in a month) weight 0.278 train {'days_high': 839, 'fall_odds_pct': 36.4, 'lift': 1.67} test {'days_high': 670, 'fall_odds_pct': 23.3, 'lift': 1.23}
- `05:35:07` vol_up rank 65.0 (1-month volatility 1.03x the 6-month) weight 0.0747 train {'days_high': 696, 'fall_odds_pct': 25.7, 'lift': 1.18} test {'days_high': 896, 'fall_odds_pct': 17.7, 'lift': 0.94}
- `05:35:07` gap_shrink rank 45.0 (rate gap narrowed 0.03 points in 3 months) weight 0.0954 train {'days_high': 679, 'fall_odds_pct': 26.8, 'lift': 1.23} test {'days_high': 827, 'fall_odds_pct': 14.8, 'lift': 0.78}
- `05:35:07` yen_up rank 35.0 (yen -1.7% vs the dollar in a month) weight 0.1452 train {'days_high': 810, 'fall_odds_pct': 29.4, 'lift': 1.35} test {'days_high': 717, 'fall_odds_pct': 16.6, 'lift': 0.88}
- `05:35:07` crowd rank 18.0 (speculators net short funders / long high yielders, 0.7% of open interest) weight 0.0 train {'days_high': 840, 'fall_odds_pct': 19.3, 'lift': 0.89} test {'days_high': 915, 'fall_odds_pct': 21.5, 'lift': 1.14}
- `05:35:07` stretch rank 15.0 (+3.0%) weight 0.0664 train {'days_high': 708, 'fall_odds_pct': 25.1, 'lift': 1.16} test {'days_high': 950, 'fall_odds_pct': 16.1, 'lift': 0.85}
# episodes

- `05:35:07` {"peak": "1997-04-29", "cross": "1997-05-12", "trough": "1997-08-08", "loss_pct": -13.14, "days_to_trough": 73, "name": null, "gauge_max_before": 70.0, "warned": true, "warned_on": "1997-02-28", "warned_days_before_drop": 51}
- `05:35:07` {"peak": "1998-08-11", "cross": "1998-08-27", "trough": "1999-01-11", "loss_pct": -22.35, "days_to_trough": 109, "name": "Russia default", "gauge_max_before": 84.0, "warned": true, "warned_on": "1998-06-19", "warned_days_before_drop": 49}
- `05:35:07` {"peak": "1999-05-19", "cross": "1999-07-21", "trough": "1999-11-30", "loss_pct": -18.93, "days_to_trough": 139, "name": null, "gauge_max_before": 70.0, "warned": true, "warned_on": "1999-03-23", "warned_days_before_drop": 86}
- `05:35:07` {"peak": "2000-02-22", "cross": "2000-03-07", "trough": "2000-05-23", "loss_pct": -11.36, "days_to_trough": 65, "name": null, "gauge_max_before": 66.0, "warned": true, "warned_on": "2000-02-18", "warned_days_before_drop": 12}
- `05:35:07` {"peak": "2000-07-26", "cross": "2000-08-23", "trough": "2000-10-18", "loss_pct": -12.01, "days_to_trough": 60, "name": null, "gauge_max_before": 66.0, "warned": true, "warned_on": "2000-05-29", "warned_days_before_drop": 62}
- `05:35:07` {"peak": "2001-01-11", "cross": "2001-02-15", "trough": "2001-02-15", "loss_pct": -6.56, "days_to_trough": 25, "name": null, "gauge_max_before": 66.0, "warned": true, "warned_on": "2000-12-20", "warned_days_before_drop": 41}
- `05:35:07` {"peak": "2001-05-18", "cross": "2001-05-31", "trough": "2001-05-31", "loss_pct": -6.56, "days_to_trough": 9, "name": null, "gauge_max_before": 63.0, "warned": true, "warned_on": "2001-03-21", "warned_days_before_drop": 51}
- `05:35:07` {"peak": "2002-06-12", "cross": "2002-07-12", "trough": "2002-07-24", "loss_pct": -9.48, "days_to_trough": 30, "name": null, "gauge_max_before": 83.0, "warned": true, "warned_on": "2002-04-23", "warned_days_before_drop": 58}
- `05:35:07` {"peak": "2003-07-01", "cross": "2003-09-02", "trough": "2003-09-02", "loss_pct": -6.59, "days_to_trough": 45, "name": null, "gauge_max_before": 63.0, "warned": true, "warned_on": "2003-05-29", "warned_days_before_drop": 68}
- `05:35:07` {"peak": "2004-03-08", "cross": "2004-03-24", "trough": "2004-06-24", "loss_pct": -7.79, "days_to_trough": 78, "name": null, "gauge_max_before": 78.0, "warned": true, "warned_on": "2004-03-10", "warned_days_before_drop": 10}
- `05:35:07` {"peak": "2005-12-06", "cross": "2005-12-22", "trough": "2006-03-27", "loss_pct": -9.14, "days_to_trough": 79, "name": null, "gauge_max_before": 62.0, "warned": true, "warned_on": "2005-12-15", "warned_days_before_drop": 5}
- `05:35:07` {"peak": "2007-02-23", "cross": "2007-03-05", "trough": "2007-03-05", "loss_pct": -6.85, "days_to_trough": 6, "name": "China and subprime scare (Feb 2007)", "gauge_max_before": 88.0, "warned": true, "warned_on": "2007-02-15", "warned_days_before_drop": 12}
- `05:35:07` {"peak": "2007-07-23", "cross": "2007-08-10", "trough": "2007-08-16", "loss_pct": -15.5, "days_to_trough": 18, "name": "Subprime crisis, quant funds and the August 2007 unwind", "gauge_max_before": 91.0, "warned": true, "warned_on": "2007-07-20", "warned_days_before_drop": 15}
- `05:35:07` {"peak": "2007-10-11", "cross": "2007-11-13", "trough": "2008-01-23", "loss_pct": -12.17, "days_to_trough": 74, "name": "Bear Stearns run-up", "gauge_max_before": 90.0, "warned": true, "warned_on": "2007-08-14", "warned_days_before_drop": 65}
- `05:35:07` {"peak": "2008-07-22", "cross": "2008-08-13", "trough": "2009-01-21", "loss_pct": -43.79, "days_to_trough": 131, "name": null, "gauge_max_before": 75.0, "warned": true, "warned_on": "2008-06-02", "warned_days_before_drop": 52}
- `05:35:07` {"peak": "2009-04-13", "cross": "2009-04-20", "trough": "2009-04-28", "loss_pct": -6.95, "days_to_trough": 11, "name": null, "gauge_max_before": 61.0, "warned": true, "warned_on": "2009-03-30", "warned_days_before_drop": 15}
- `05:35:07` {"peak": "2009-06-12", "cross": "2009-07-08", "trough": "2009-07-10", "loss_pct": -9.25, "days_to_trough": 20, "name": null, "gauge_max_before": 60.0, "warned": false, "warned_on": null, "warned_days_before_drop": null}
- `05:35:07` {"peak": "2009-10-23", "cross": "2009-11-27", "trough": "2009-11-30", "loss_pct": -9.1, "days_to_trough": 26, "name": null, "gauge_max_before": 76.0, "warned": true, "warned_on": "2009-09-01", "warned_days_before_drop": 63}
- `05:35:07` {"peak": "2010-01-07", "cross": "2010-01-26", "trough": "2010-02-05", "loss_pct": -9.94, "days_to_trough": 21, "name": null, "gauge_max_before": 76.0, "warned": true, "warned_on": "2009-11-23", "warned_days_before_drop": 46}
- `05:35:07` {"peak": "2010-05-03", "cross": "2010-05-07", "trough": "2010-08-25", "loss_pct": -14.98, "days_to_trough": 82, "name": "Euro crisis and the flash crash", "gauge_max_before": 74.0, "warned": true, "warned_on": "2010-05-06", "warned_days_before_drop": 1}
- `05:35:07` {"peak": "2011-02-21", "cross": "2011-03-17", "trough": "2011-03-17", "loss_pct": -7.94, "days_to_trough": 18, "name": null, "gauge_max_before": 82.0, "warned": true, "warned_on": "2011-03-10", "warned_days_before_drop": 5}
- `05:35:07` {"peak": "2011-07-07", "cross": "2011-08-09", "trough": "2011-10-04", "loss_pct": -14.34, "days_to_trough": 63, "name": "US downgrade and euro crisis", "gauge_max_before": 80.0, "warned": true, "warned_on": "2011-05-10", "warned_days_before_drop": 65}
- `05:35:07` {"peak": "2012-03-19", "cross": "2012-05-04", "trough": "2012-06-01", "loss_pct": -13.29, "days_to_trough": 54, "name": null, "gauge_max_before": 74.0, "warned": true, "warned_on": "2012-04-06", "warned_days_before_drop": 20}
- `05:35:07` {"peak": "2013-04-11", "cross": "2013-06-05", "trough": "2013-08-30", "loss_pct": -11.79, "days_to_trough": 101, "name": null, "gauge_max_before": 68.0, "warned": true, "warned_on": "2013-02-25", "warned_days_before_drop": 72}
- `05:35:07` {"peak": "2014-11-24", "cross": "2015-01-06", "trough": "2015-01-30", "loss_pct": -10.42, "days_to_trough": 49, "name": "Swiss franc shock", "gauge_max_before": 83.0, "warned": true, "warned_on": "2014-09-30", "warned_days_before_drop": 70}
- `05:35:07` {"peak": "2015-05-15", "cross": "2015-07-06", "trough": "2015-09-04", "loss_pct": -13.92, "days_to_trough": 80, "name": null, "gauge_max_before": 82.0, "warned": true, "warned_on": "2015-03-26", "warned_days_before_drop": 72}
- `05:35:07` {"peak": "2015-12-04", "cross": "2016-01-06", "trough": "2016-02-24", "loss_pct": -11.15, "days_to_trough": 58, "name": "Oil and China, early 2016", "gauge_max_before": 71.0, "warned": true, "warned_on": "2015-12-11", "warned_days_before_drop": 18}
- `05:35:07` {"peak": "2016-03-31", "cross": "2016-05-06", "trough": "2016-08-02", "loss_pct": -9.59, "days_to_trough": 88, "name": null, "gauge_max_before": 82.0, "warned": true, "warned_on": "2016-02-05", "warned_days_before_drop": 65}
- `05:35:07` {"peak": "2017-01-27", "cross": "2017-04-07", "trough": "2017-04-21", "loss_pct": -7.34, "days_to_trough": 60, "name": null, "gauge_max_before": 73.0, "warned": true, "warned_on": "2017-02-06", "warned_days_before_drop": 44}
- `05:35:07` {"peak": "2018-01-05", "cross": "2018-02-28", "trough": "2018-08-15", "loss_pct": -8.78, "days_to_trough": 158, "name": null, "gauge_max_before": 71.0, "warned": true, "warned_on": "2017-11-17", "warned_days_before_drop": 73}
- `05:35:07` {"peak": "2018-12-03", "cross": "2018-12-27", "trough": "2019-01-03", "loss_pct": -8.02, "days_to_trough": 23, "name": "Fed tightening sell-off (Q4 2018)", "gauge_max_before": 80.0, "warned": true, "warned_on": "2018-10-18", "warned_days_before_drop": 50}
- `05:35:07` {"peak": "2019-07-16", "cross": "2019-08-23", "trough": "2019-09-03", "loss_pct": -6.68, "days_to_trough": 35, "name": null, "gauge_max_before": 83.0, "warned": true, "warned_on": "2019-05-17", "warned_days_before_drop": 70}
- `05:35:07` {"peak": "2020-01-16", "cross": "2020-02-28", "trough": "2020-03-18", "loss_pct": -15.69, "days_to_trough": 44, "name": "Covid crash", "gauge_max_before": 81.0, "warned": true, "warned_on": "2020-01-27", "warned_days_before_drop": 24}
- `05:35:07` {"peak": "2021-05-27", "cross": "2021-08-19", "trough": "2021-08-20", "loss_pct": -6.62, "days_to_trough": 61, "name": null, "gauge_max_before": 83.0, "warned": true, "warned_on": "2021-05-04", "warned_days_before_drop": 77}
- `05:35:07` {"peak": "2021-10-20", "cross": "2021-11-26", "trough": "2021-12-03", "loss_pct": -7.51, "days_to_trough": 32, "name": null, "gauge_max_before": 76.0, "warned": true, "warned_on": "2021-08-23", "warned_days_before_drop": 69}
- `05:35:07` {"peak": "2022-04-21", "cross": "2022-05-12", "trough": "2022-05-12", "loss_pct": -8.49, "days_to_trough": 15, "name": null, "gauge_max_before": 73.0, "warned": true, "warned_on": "2022-02-24", "warned_days_before_drop": 55}
- `05:35:07` {"peak": "2022-10-31", "cross": "2022-12-20", "trough": "2023-01-13", "loss_pct": -8.74, "days_to_trough": 54, "name": null, "gauge_max_before": 61.0, "warned": true, "warned_on": "2022-10-12", "warned_days_before_drop": 49}
- `05:35:07` {"peak": "2024-07-04", "cross": "2024-07-24", "trough": "2024-08-05", "loss_pct": -12.92, "days_to_trough": 22, "name": "Yen carry unwind (BOJ hike, August 2024)", "gauge_max_before": 88.0, "warned": true, "warned_on": "2024-05-27", "warned_days_before_drop": 42}
- `05:35:07` {"peak": "2025-03-27", "cross": "2025-04-09", "trough": "2025-04-09", "loss_pct": -7.29, "days_to_trough": 9, "name": "US tariff shock (April 2025)", "gauge_max_before": 89.0, "warned": true, "warned_on": "2025-01-28", "warned_days_before_drop": 51}
# baskets

- `05:35:07` yen: ['AUD', 'NOK', 'GBP'] carry 2.66 vol 6.28 1m -2.36 3m -3.19 1y 2.99 first 1995-01-03
- `05:35:07` franc: ['AUD', 'NOK', 'GBP'] carry 4.56 vol 6.2 1m -0.22 3m -0.59 1y 11.09 first 1995-01-03
- `05:35:07` g10: ['AUD', 'NOK', 'USD'] carry 3.28 vol 4.61 1m 0.26 3m 0.25 1y 9.01 first 1995-01-03
- `05:35:07` em: ['TRY', 'BRL', 'ZAR', 'MXN'] carry 11.33 vol 8.54 1m -2.33 3m -6.4 1y 3.23 first 1995-01-03
- `05:35:07` usdjpy: ['USD'] carry 2.34 vol 4.83 1m 1.91 3m 3.81 1y 5.71 first 1995-01-03
# sources

- `05:35:07` fx JPY: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx CHF: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx EUR: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1999-01-04", "last": "2026-12-16"}
- `05:35:07` fx GBP: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx SEK: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx NOK: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx AUD: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx NZD: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx CAD: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx MXN: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx BRL: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1995-01-02", "last": "2026-12-16"}
- `05:35:07` fx CLP: {"source": "Yahoo Finance", "first": "2003-12-01", "last": "2026-12-15"}
- `05:35:07` fx COP: {"source": "Yahoo Finance", "first": "2003-01-02", "last": "2026-12-16"}
- `05:35:07` fx ZAR: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx TRY: {"source": "Yahoo Finance", "first": "2005-01-03", "last": "2026-12-16"}
- `05:35:07` fx PLN: {"source": "Yahoo Finance", "first": "2003-12-01", "last": "2026-12-16"}
- `05:35:07` fx HUF: {"source": "Yahoo Finance", "first": "2003-12-01", "last": "2026-12-16"}
- `05:35:07` fx CZK: {"source": "Yahoo Finance", "first": "2003-12-01", "last": "2026-12-16"}
- `05:35:07` fx ILS: {"source": "Yahoo Finance", "first": "2003-12-01", "last": "2026-12-16"}
- `05:35:07` fx INR: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx IDR: {"source": "Yahoo Finance", "first": "2001-06-27", "last": "2026-12-16"}
- `05:35:07` fx KRW: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx CNY: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` fx DKK: {"source": "FRED H.10, Yahoo Finance after 2026-12-11", "first": "1994-01-03", "last": "2026-12-16"}
- `05:35:07` rates USD: {"source": "OECD via FRED (3-month interbank, overnight call rate)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates JPY: {"source": "OECD via FRED (3-month interbank, overnight call rate)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates CHF: {"source": "OECD via FRED (3-month interbank, overnight call rate)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates EUR: {"source": "OECD via FRED (3-month interbank)", "first": "1994-01-01", "last": "2026-01-01"}
- `05:35:07` rates GBP: {"source": "OECD via FRED (3-month interbank, overnight call rate)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates SEK: {"source": "OECD via FRED (3-month interbank)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates NOK: {"source": "OECD via FRED (3-month interbank)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates AUD: {"source": "OECD via FRED (3-month interbank)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates NZD: {"source": "OECD via FRED (3-month interbank)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates CAD: {"source": "OECD via FRED (3-month interbank)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates MXN: {"source": "OECD via FRED (3-month interbank, overnight call rate)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates BRL: {"source": "OECD via FRED (overnight call rate)", "first": "1996-10-01", "last": "2026-11-01"}
- `05:35:07` rates CLP: {"source": "OECD via FRED (3-month interbank, overnight call rate)", "first": "1996-01-01", "last": "2026-11-01"}
- `05:35:07` rates ZAR: {"source": "OECD via FRED (3-month interbank)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates TRY: {"source": "OECD via FRED (3-month interbank, overnight call rate)", "first": "1994-01-01", "last": "2026-10-01"}
- `05:35:07` rates PLN: {"source": "OECD via FRED (3-month interbank)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates HUF: {"source": "OECD via FRED (3-month interbank, overnight call rate)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates CZK: {"source": "OECD via FRED (3-month interbank)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates ILS: {"source": "OECD via FRED (3-month interbank)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates INR: {"source": "OECD via FRED (overnight call rate)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates IDR: {"source": "OECD via FRED (3-month interbank, overnight call rate)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates KRW: {"source": "OECD via FRED (3-month interbank)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` rates CNY: {"source": "OECD via FRED (3-month interbank, overnight call rate)", "first": "1994-01-01", "last": "2026-10-01"}
- `05:35:07` rates DKK: {"source": "OECD via FRED (3-month interbank)", "first": "1994-01-01", "last": "2026-11-01"}
- `05:35:07` stress vix: {"source": "fred VIXCLS", "first": "1994-01-03", "last": "2026-12-14", "points": 8326}
- `05:35:07` stress credit: {"source": "fred BAA10Y", "first": "1994-01-03", "last": "2026-12-14", "points": 8236}
- `05:35:07` stress us2y: {"source": "fred DGS2", "first": "1994-01-03", "last": "2026-12-14", "points": 8242}
- `05:35:07` stress ffr: {"source": "fred DFF", "first": "1994-01-01", "last": "2026-12-14", "points": 12036}
- `05:35:07` stress jp2y: {"source": "proxy official-yields:jp-2y-mof", "first": "1974-09-24", "last": "2026-12-14", "points": 12998}
- `05:35:07` markets S&P 500: {"source": "yahoo ^GSPC", "first": "1970-01-02", "last": "2026-12-14", "points": 14360}
- `05:35:07` markets Nikkei 225: {"source": "yahoo ^N225", "first": "1970-01-05", "last": "2026-12-16", "points": 14002}
- `05:35:07` markets Emerging markets (EEM): {"source": "yahoo EEM", "first": "2003-04-14", "last": "2026-12-14", "points": 5956}
- `05:35:07` markets Nasdaq: {"source": "yahoo ^IXIC", "first": "1971-02-05", "last": "2026-12-14", "points": 14082}
- `05:35:07` markets High yield bonds (HYG): {"source": "yahoo HYG", "first": "2007-04-11", "last": "2026-12-14", "points": 4952}
- `05:35:07` markets Gold: {"source": "yahoo GC=F", "first": "2000-08-30", "last": "2026-12-16", "points": 6600}
- `05:35:07` cftc CAD: {"first": "1986-01-15", "last": "2026-12-08"}
- `05:35:07` cftc CHF: {"first": "1986-01-15", "last": "2026-12-08"}
- `05:35:07` cftc JPY: {"first": "1986-01-15", "last": "2026-12-08"}
- `05:35:07` cftc EUR: {"first": "1986-01-15", "last": "2026-12-08"}
- `05:35:07` cftc AUD: {"first": "1987-01-30", "last": "2026-12-08"}
- `05:35:07` cftc GBP: {"first": "1988-04-29", "last": "2026-12-08"}
- `05:35:07` cftc MXN: {"first": "1995-05-23", "last": "2026-12-08"}
- `05:35:07` cftc BRL: {"first": "1995-11-21", "last": "2026-12-08"}
- `05:35:07` cftc ZAR: {"first": "1998-06-02", "last": "2026-12-08"}
- `05:35:07` cftc NZD: {"first": "1999-01-05", "last": "2026-12-08"}
# market test

- `05:35:07` {"market": "S&P 500", "by_state": {"ADDING": {"21": {"n": 2831, "avg_pct": 0.75, "median_pct": 1.3, "up_pct": 64.6, "worst_pct": -32.97, "fall5_pct": 7.4}, "63": {"n": 2831, "avg_pct": 2.09, "median_pct": 3.05, "up_pct": 70.4, "worst_pct": -30.59, "fall5_pct": 11.4}}, "NEUTRAL": {"21": {"n": 2582, "avg_pct": 0.66, "median_pct": 1.22, "up_pct": 62.3, "worst_pct": -24.13, "fall5_pct": 10.9}, "63": {"n": 2576, "avg_pct": 1.58, "median_pct": 2.77, "up_pct": 64.7, "worst_pct": -40.6, "fall5_pct": 18.3}}, "DRAINING": {"21": {"n": 2341, "avg_pct": 0.72, "median_pct": 1.26, "up_pct": 62.7, "worst_pct": -30.03, "fall5_pct": 11.3}, "63": {"n": 2305, "avg_pct": 2.87, "median_pct": 3.77, "up_pct": 69.4,
- `05:35:07` {"market": "Nikkei 225", "by_state": {"ADDING": {"21": {"n": 2829, "avg_pct": 1.09, "median_pct": 1.21, "up_pct": 58.6, "worst_pct": -29.5, "fall5_pct": 13.1}, "63": {"n": 2830, "avg_pct": 3.39, "median_pct": 2.82, "up_pct": 59.9, "worst_pct": -41.87, "fall5_pct": 20.0}}, "NEUTRAL": {"21": {"n": 2582, "avg_pct": 0.39, "median_pct": 0.52, "up_pct": 54.3, "worst_pct": -22.64, "fall5_pct": 16.8}, "63": {"n": 2576, "avg_pct": 0.13, "median_pct": 0.26, "up_pct": 50.9, "worst_pct": -46.42, "fall5_pct": 29.6}}, "DRAINING": {"21": {"n": 2341, "avg_pct": -0.09, "median_pct": 0.47, "up_pct": 53.1, "worst_pct": -39.77, "fall5_pct": 20.9}, "63": {"n": 2304, "avg_pct": 0.81, "median_pct": 1.27, "up_pct":
- `05:35:07` {"market": "Emerging markets (EEM)", "by_state": {"ADDING": {"21": {"n": 2456, "avg_pct": 0.86, "median_pct": 1.09, "up_pct": 56.6, "worst_pct": -29.65, "fall5_pct": 12.6}, "63": {"n": 2456, "avg_pct": 3.01, "median_pct": 3.61, "up_pct": 64.2, "worst_pct": -55.15, "fall5_pct": 19.3}}, "NEUTRAL": {"21": {"n": 1928, "avg_pct": 0.78, "median_pct": 0.99, "up_pct": 58.0, "worst_pct": -21.07, "fall5_pct": 14.5}, "63": {"n": 1922, "avg_pct": 2.01, "median_pct": 3.55, "up_pct": 62.0, "worst_pct": -55.87, "fall5_pct": 23.2}}, "DRAINING": {"21": {"n": 1773, "avg_pct": 1.08, "median_pct": 1.6, "up_pct": 60.1, "worst_pct": -46.5, "fall5_pct": 16.5}, "63": {"n": 1737, "avg_pct": 3.18, "median_pct": 3.68,
- `05:35:07` {"market": "Nasdaq", "by_state": {"ADDING": {"21": {"n": 2831, "avg_pct": 1.12, "median_pct": 1.76, "up_pct": 63.4, "worst_pct": -29.45, "fall5_pct": 11.4}, "63": {"n": 2831, "avg_pct": 2.63, "median_pct": 3.78, "up_pct": 67.8, "worst_pct": -34.82, "fall5_pct": 17.5}}, "NEUTRAL": {"21": {"n": 2582, "avg_pct": 0.48, "median_pct": 1.37, "up_pct": 60.2, "worst_pct": -29.83, "fall5_pct": 18.3}, "63": {"n": 2576, "avg_pct": 1.05, "median_pct": 2.87, "up_pct": 61.8, "worst_pct": -44.36, "fall5_pct": 24.9}}, "DRAINING": {"21": {"n": 2341, "avg_pct": 1.45, "median_pct": 1.91, "up_pct": 63.6, "worst_pct": -31.03, "fall5_pct": 15.8}, "63": {"n": 2305, "avg_pct": 6.06, "median_pct": 6.08, "up_pct": 73.
- `05:35:07` {"market": "High yield bonds (HYG)", "by_state": {"ADDING": {"21": {"n": 1892, "avg_pct": 0.27, "median_pct": 0.51, "up_pct": 64.7, "worst_pct": -21.96, "fall5_pct": 1.4}, "63": {"n": 1892, "avg_pct": 1.14, "median_pct": 1.48, "up_pct": 76.0, "worst_pct": -23.82, "fall5_pct": 5.2}}, "NEUTRAL": {"21": {"n": 1649, "avg_pct": 0.49, "median_pct": 0.51, "up_pct": 63.9, "worst_pct": -17.86, "fall5_pct": 1.7}, "63": {"n": 1643, "avg_pct": 0.99, "median_pct": 1.43, "up_pct": 68.5, "worst_pct": -29.74, "fall5_pct": 6.0}}, "DRAINING": {"21": {"n": 1574, "avg_pct": 0.51, "median_pct": 0.68, "up_pct": 62.5, "worst_pct": -25.31, "fall5_pct": 5.1}, "63": {"n": 1538, "avg_pct": 1.65, "median_pct": 1.91, "u
- `05:35:07` {"market": "Gold", "by_state": {"ADDING": {"21": {"n": 2704, "avg_pct": 0.91, "median_pct": 0.93, "up_pct": 57.4, "worst_pct": -16.91, "fall5_pct": 8.9}, "63": {"n": 2704, "avg_pct": 2.83, "median_pct": 3.01, "up_pct": 65.6, "worst_pct": -24.29, "fall5_pct": 15.7}}, "NEUTRAL": {"21": {"n": 2236, "avg_pct": 0.44, "median_pct": 0.11, "up_pct": 50.8, "worst_pct": -18.97, "fall5_pct": 9.0}, "63": {"n": 2230, "avg_pct": 1.87, "median_pct": 1.39, "up_pct": 59.4, "worst_pct": -23.1, "fall5_pct": 15.0}}, "DRAINING": {"21": {"n": 1900, "avg_pct": 1.49, "median_pct": 1.4, "up_pct": 61.5, "worst_pct": -19.76, "fall5_pct": 9.6}, "63": {"n": 1864, "avg_pct": 3.93, "median_pct": 3.36, "up_pct": 64.4, "wor
- `05:35:07` public data/carry-trade.json: 200, 96810 bytes
- `05:35:07` public data/carry-trade/history.json: 200, 134202 bytes
- `05:35:08` public data/carry-trade/_cache.json.gz: 200, 2765928 bytes
- `05:35:08` ✅ ran in 84 s
