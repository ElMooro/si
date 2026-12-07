# Two new free banks: borrow cost, and Taiwan's monthly company revenue (2026-12-07)

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order 1. Borrow cost and shares available, every
stock, daily ... 2. Taiwan monthly company sales ..." (five items; these are the first two).

## 1. justhodl-borrow-bank

- **Source**: Interactive Brokers' public file of shortable stocks - FTP `ftp2.interactivebrokers.com`, user
  `shortstock`, no password (its own help page gives the login and states no terms for the file). Eighteen country
  files; `usa.txt` is 1.8 MB, about 20,250 rows: symbol, currency, name, three identifiers, rebate rate, fee rate, shares
  available. Rewritten about every fifteen minutes round the clock; its stamp is New York time.
- **What it is**: one broker's indicative borrow fee (percent a year) and shares on offer. A snapshot with no history.
- **Kept** under `borrow-bank/`, outside the published folder, no key ending .json or .html - a stranger is refused
  (403, checked): the files whole (`original/<country>/<year>/<day>.txt.gz`), and the United States table cut from
  them with tickers only - `us/day/`, `us/panel/<month>` (one column a session), `us/latest` (fee, rebate, shares,
  capped, change over one and five sessions, days held). No ISIN, FIGI, contract number or name in any table.
- **Rules**: dollar lines whose symbol has a ticker's shape ("BRK B" becomes BRK.B; a bond's identifier is not a
  ticker); the file must end with its own row count; fewer than 8,000 tickers, or under 70% of what is held, is
  refused; a weekend snapshot is filed under the Friday before.
- **Schedule**: weekdays 14:40 New York. 512 MB, 300 s; a run takes 6 seconds.
- **First light** (ops 7289, 04:41 UTC, filed under Friday 2026-12-04): 19,212 tickers; median fee 1.22% a year;
  3,564 above 10%, 770 above 50%, 404 above 100%; 769 with more than ten million shares on offer; 3,546 with fewer
  than 10,000.
- **Not done yet**: nothing reads it. It is deliberately not joined into the factor book (that folder is readable by
  name from outside, and the publisher states no terms for showing its file to others).

## 2. justhodl-taiwan-revenue

- **Source**: the Market Observation Post System's monthly revenue file, one CSV a market (listed, over the counter)
  a month, the same fields as the exchanges' open-data feeds (Open Government Data License, version 1.0). History
  from January 2013. The open-data feed itself holds only the last whole month; the monthly files fill in day by day
  while companies file (by the 10th).
- **Kept** under `data/warm/taiwan-revenue/` (open data, published): each month's table, the panel of every company's
  revenue by month (1,990 companies, 167 months), the company list, the files as published.
- **Published**: `data/taiwan-revenue.json` - the whole market, each industry, the hardware chain (54 companies in
  twelve roles, each checked against the name the exchange files it under), the month being filed with who has filed,
  and the largest movers. Arithmetic only: no score, no advice.
- **Rules**: an old month answered without a table is an error and is asked again (the publisher turns a fast asker
  away with a page, not a refusal); four such answers in a row stop the run until the next; a month never shrinks by
  more than a tenth; the table's date is the day the table was produced, so the bank records the day it first saw
  each company in a month being filed.
- **Schedule**: daily 10:30 UTC (18:30 in Taipei). 1,024 MB, 900 s; an ordinary run asks four files.
- **First light** (ops 7289; three runs, 04:42-05:16 UTC, 346 requests): every month from 2013 held.
  October 2026: TSMC NT$586.9bn, +59.7% on the year (a record month); the chain together +65.95% (53 of 54 growing,
  27 at a record); memory +348%, substrates and boards +100%, server makers +64%; the whole market +47.8%.
  November is being filed: 254 of about 1,990 so far, 13 of the chain (Hon Hai +49.3%).

## Ops

7287 probe (read only) - 7288 dry run of both from the checkout (read only, about 14 minutes) - 7289 first light
(APPLIED ONCE, never re-run) - 7290 own-runs check (read only, re-runnable).
Hand runs, disclosed: the borrow bank once (04:41 UTC), the Taiwan bank three times (04:42, 04:56, 05:11 UTC).
