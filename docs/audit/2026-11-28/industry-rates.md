# Chart buttons for EVA and Cost of capital; a rule for unusable betas; GF Value at industry rates (2026-11-28)

Khalid, 2026-11-28 09:53 ET: "1- yes add an eva button on the chart 2- your call just implement what you think is best
3- replace its flat 9% with the industry cost of capital now in the warehouse."

## What was audited first

- ops 7008 (read-only): his company list `indname.xls` (22.3 MB, 48,157 rows on three sheets, last changed 2026-01-08);
  its 94 industries are all rows of the banked US cost of capital table; matching by ticker across every exchange
  mis-places companies (XTRA:COP, ASX:ALL); 110 of the 1,500 companies of the EVA market pass carry a beta outside
  0.2 to 3 (34 negative); GF Value's document keeps what its DCF was built from (`dcf_meta`).
- ops 7009 (dry run, nothing written): the bank's own code narrowed to that one file; the EVA market pass with the
  rule off (reproduces the live document) and on; every GF Value company re-discounted by the engine's arithmetic.

## What changed

| Piece | Before | After |
|---|---|---|
| chart.html bar | Value, then Corp bonds | Value, **EVA**, **Cost of capital**, then Corp bonds (46 desk buttons) |
| justhodl-damodaran | 1.0.0 | 1.1.1: his company list read for main US exchanges into a private map (4,785 companies, 94 industries) |
| justhodl-eva-spread | 1.2.0: whatever beta the book holds | 1.3.0: own beta if 0.2 to 3; else his industry's; else sector peers' median; else 1.0 |
| justhodl-gf-value | 1.0.1: 9% for every company | 1.1.0: the cost of capital of the company's industry; the whole market's (6.96%) when he does not place it; 9% only with no table |
| eva.html | - | a row and a section "Betas taken from the industry" (whole list, sortable both ways, two views) |
| gf-value.html | 9 columns | 11: DCF rate and Industry; the run's rates said above the tabs; the table scrolls in its own box on a phone |

## Figures (EVA: the dry run of ops 7009, equal to the live document; GF Value: the live run of 15:54 UTC, ops 7010)

EVA, 1,500 US companies of $2B or more: 110 betas set aside (85 from his industry table, 25 from sector peers).
Cost of capital ran from -20.08% to 33.79% (five negative, 39 below the risk-free rate); now 4.01% to 17.49% (none
negative, six below). Median 8.22% to 8.33%. Above their cost of capital: 685 to 682 (45.5%); regime MIXED both ways.
On the page's 48 companies one beta changed (XOM 0.175 to 0.299, cost of capital 5.59% to 6.12%); 36 creators both ways.

GF Value, 494 S&P 500 companies, 439 with a DCF: 432 at their industry's rate, 7 at the whole market's, none at 9%.
Rates 4.98% to 10.66%, median 7.27%. In the dry run, on the document of the day before (435 with a DCF): 377 below
the old 9% and 58 above; the DCF per share a median 1.16 times what it was; the composite a median 1.05 times (held
by the five-year price range, or without a DCF, for 114 companies); 70 ratings changed, 69 to a cheaper band. Ratings: deep value
21 to 27, undervalued 86 to 103, fair 88 to 86, modestly overvalued 68 to 67, significantly overvalued 231 to 211.
Median margin of safety -26.6% to -20.9%; the market verdict stays SIGNIFICANTLY OVERVALUED (the line is -20%).

## Found, and what was done

- **The map was readable from outside for 22 minutes** (15:53 to 16:15 UTC). The bucket serves every key ending
  `.json` whatever its prefix (ops 7011). It is now `damodaran/derived/company-industry-us.json.gz`, refused at the
  site, the bucket and the data proxy; its first name holds a note with no map (overwritten once; nothing deleted).
- **Not changed, Khalid's call:** in the eight industries where debt is more than half of capital the industry cost
  of capital is about 5% (Financial Svcs. 5.00% against a cost of equity of 8.27%; 22 S&P 500 companies including
  Visa, Mastercard, Coinbase, Fiserv, Nasdaq; money-center banks 4.98%; brokers 6.08%). Discounted at his cost of
  equity instead: undervalued 103 to 98, median margin -20.9% to -21.6%.
- **Not changed:** eva.html's older tables make the page wider than a phone screen (244 px; before this work too).
- **Not changed:** any other `.json` kept outside the published prefixes is public the same way; not surveyed here.

## One-off runs (disclosed)

justhodl-damodaran twice (15:53 UTC: one file asked of his server, 39 s; 16:14 UTC: nothing asked, the map written
where it is kept, 38 s), justhodl-eva-spread once (15:54 UTC, 11 s), justhodl-gf-value once (15:54 UTC, 36 s, told to
send no message). Their own runs: GF Value 22:02 UTC, the bank 23:17 UTC, EVA 00:45 UTC.

## Proof

ops 7010, twice; second run 16:14 UTC, every check passed: the two chart buttons clicked by a real pointer on
justhodl.ai, each opening its page in the chart's workspace; eva.html's section against the document (twelve largest,
"Show all 110", eight columns each way, the second view); gf-value.html's rate and industry for all 494 companies
against the document; a phone. Seven screenshots, looked at.

## Later the same day: financial companies at the cost of equity (Khalid 10:20 CT: "I trust your call ... Do whats best")

The call above was made the principled way rather than by the "mostly debt" shortcut: his own company list was
asked (ops 7012). Its Primary Sector column calls nine industries Financials - banks (money center and regional),
brokers, financial services, the four insurance industries, asset managers - 889 US-listed companies, with 40
mortgage REITs and three diversified holding companies (Berkshire among them) in mixed industries. Those are the
firms he values on their equity, at the cost of equity. Cable, power, oil and property companies keep the industry
cost of capital asked for: their debt is financing.

- justhodl-damodaran 1.2.0: the private map lists the financial companies by ticker (and each industry's sectors).
- dam_industry 1.1.0: `is_financial(ticker)`. justhodl-gf-value 1.2.0: source `industry equity`.
- Dry run ops 7015 (re-discounting the live document reproduces it for 494 of 494), then live (ops 7010, 17:08 UTC):
  68 companies moved - Financial Svcs. 5.00% to 8.27% (22: Visa, Mastercard, PayPal, Coinbase, Fiserv, S&P Global,
  CME, Nasdaq...), money-center banks 4.98% to 7.34% (5), brokers 6.08% to 9.17% (4), regional banks 4.98% to 5.73% (5),
  life insurers 5.60% to 6.82% (5), property and casualty 5.78% to 6.11% (12), asset managers 6.13% to 6.89% (9),
  insurance brokers 6.34% to 6.95% (4), reinsurance (1), Berkshire 7.30% to 7.88%. The other 371 companies with a DCF
  keep their rate, value and rating.
- Effect: undervalued 103 to 97, fair 86 to 87, modestly overvalued 67 to 70, significantly overvalued 211 to 213,
  deep value 27 both ways; median margin of safety -20.9% to -21.9% (the live runs of 15:54 and 17:08 UTC). In the
  dry run, on one document, twelve ratings changed.
- eva.html keeps to the width of a phone (each table scrolls inside its own card); it was 244 px wider.
- One-off runs (disclosed): the bank 17:07 UTC (nothing asked of his server), GF Value 17:08 UTC (no message).
