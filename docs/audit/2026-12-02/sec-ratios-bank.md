# The ratios bank: stock ratios from companies' own SEC filings, beside FMP's (2026-12-02)

Khalid, 2026-12-02 09:59 CT: "Yes build the free ratios bank from SEC filings so FMP's ratios can come off the bill ...
for US companies, running beside FMP for a few weeks before anything is switched. Massive will be switched off as soon
as we are done building out system".

Forty-four engines ask FMP for ratios today (Finviz 46, Yahoo 29). None of that is switched by this work: the bank
runs beside FMP and keeps a daily score, so the switch can be decided on evidence.

## What was built: justhodl-sec-ratios 1.0.1 (daily 07:10 UTC; 3,008 MB, 900 s)

| Step | What it does | Source | Cost |
|---|---|---|---|
| 0 | Reads the SEC's daily index (one small file a filing day) for who filed a 10-K or 10-Q since it last looked, and fetches those companies' facts | sec.gov, data.sec.gov - no key | free |
| 1 | Reads the copies of filers' facts the warehouse keeps (`data/xbrl-raw/`), only those changed since it last looked | the warehouse | - |
| 2 | Works out each company's last twelve months and newest balance sheet | its own filings | - |
| 3 | Takes the newest close and the shares outstanding | the whole-market price file; the stand-in's shelf (justhodl-reference-shelf), else the filing's cover page | - |
| 4 | Works out 26 ratios under FMP's own field names | - | - |
| 5 | Lays 150 tickers a day beside FMP's ratios-ttm and key-metrics-ttm (the 30 largest every day, a turning slice of the rest) and keeps a thirty-day score | FMP, already paid: 300 light requests a day | - |

It keeps, under `data/warm/sec-ratios/` (closed to outsiders by ops 7167 before anything was written):
`latest.json.gz` (every ticker's ratios and their basis), `daily/<price day>.json.gz`, `fundamentals.json.gz` (the
twelve months, the balance sheet, the tags used), `_state.json.gz`, `manifest.json`.  No identifier is kept: a copy is
remembered by a ticker of its filer, never by its SEC number.  It also refreshes the copy under `data/xbrl-raw/` of
each company it fetches, exactly as the weekly justhodl-xbrl-fundamentals keeps it (the SEC's bytes, the SEC's ETag).

Rules that came out of the measuring (ops 7164, 7165, 7166, 7168):

- Only what a 10-K or 10-Q says is read. A foreign filer's 20-F is in another currency or per ordinary share; a proxy
  statement repeats a year without the quarters.
- Twelve months = the newest full year + the year so far - the same stretch a year before (or quarter by quarter,
  never across a missing quarter). A company with no full year on file gives no figures.
- Revenue is the largest of the tags reporting the newest period; a bank's is interest income + non-interest income.
- Return on equity is over the average of four quarter-ends: that is FMP's own (AAPL 1.27615, MSFT 0.332059, equal to
  the digit).
- Debt counts the part due within a year and the leases. The quick ratio is current assets less inventory.
- No capital-spending tag: no free cash flow figure.
- Figures whose last period ended over 200 days ago are marked old; over 460 days, not given.

## First light (ops 7169: ONE run by hand, 2026-12-02 16:48:01 UTC, 752 s)

- Ratios for 4,172 tickers (4,054 with a market value) from 4,813 copies read and 1,080 companies' facts fetched fresh.
  1,738 copies gave nothing usable (foreign filers, funds, companies with no full year on file).
- The twelve months end in 2026-09 or later for 2,328 tickers and in 2026-06 for 1,420: those copies were a quarter
  behind. 4,236 of our filers filed in the last fifty days; the run fetched 1,080 (the largest first); the rest follow
  on the next nights.
- Beside FMP on 147 tickers:

| Ratio | Both give it | Within 5% | Within 10% | Median apart |
|---|---|---|---|---|
| Return on equity | 145 | 125 | 130 | 0.0% |
| Return on assets | 145 | 126 | 131 | 0.0% |
| Net margin | 141 | 120 | 126 | 0.0% |
| Current ratio | 112 | 105 | 106 | 0.0% |
| Debt to equity | 112 | 71 | 84 | 1.0% |
| Market value | 147 | 135 | 140 | 1.2% |
| P/S | 143 | 117 | 125 | 1.6% |
| P/E | 147 | 106 | 122 | 1.9% |
| P/B | 147 | 122 | 136 | 1.9% |
| Free cash flow yield | 123 | 86 | 101 | 2.0% |
| EV/EBITDA | 126 | 49 | 67 | 9.3% |

  The price-based ratios carry about 1.2% of noise from the price itself (ours is the last close, FMP's is live).
- No identifier field in any document; a stranger refused (HTTP 403) on four objects; 1,080 copies refreshed.
- Its one failed check: the SEC answered 503 for the index of 2026-11-11 (a federal holiday: there is no file) and the
  reading stopped there. 1.0.1 (deployed the same hour, no second hand run): a federal holiday is not asked; a day is
  asked three times; the days after a failed day are still read; a day failing in three runs while later days are
  read is taken as a day without a file.

## What it does not cover

- Foreign companies (20-F / 40-F filers) and funds: FMP stays the source.
- A company with no full year on file under its current SEC registration (new listings; XOM, re-registered in 2026).
- Banks: P/S and debt to equity are defined differently from FMP's.
- EV/EBITDA and net debt/EBITDA are looser (EBITDA is defined several ways).
- Nothing reads the bank yet. Switching an engine from FMP to it is a later, separate step.

## Requests made of providers for this work today

FMP: about 1,150 light requests (ops 7164: 90, 7165: 402, 7166: 220, 7168: 140, first light: 300).
SEC: 63 index files and 1,135 companies' facts (ops 7166: 5 + 25, ops 7168: 36 + 30, first light: 22 + 1,080), under the
shared SEC client's declared name, a few a second.
One engine run by hand: justhodl-sec-ratios, 16:48:01 UTC (its first light).
