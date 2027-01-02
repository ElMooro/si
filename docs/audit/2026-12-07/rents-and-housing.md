# Rents and housing: one reading from sources an engine may read

The owner, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 4. rents and housing.

## The terms came first, and changed the plan

The item named three publishers. Each was read for its terms before any of their sites was asked (2026-12-07):

| Publisher | What its terms say | What follows |
|---|---|---|
| Redfin (data center download hub) | data may be used for non-commercial purposes only, with attribution | not usable on a paid site: not asked, not built on |
| Zillow (research data) | free for public use with clear attribution, consistent with its Terms of Use - and those forbid any robot, scraper or other automated means of access, for any purpose | free to SHOW with credit; an engine may not FETCH it |
| Apartment List (research data) | its research posts call the data sets free to download and use; its Terms of Use forbid any robot, spider or other automatic means of access, for any purpose | the same |

So no op and no engine asks any of the three. Fetching them on a schedule needs each publisher's written permission,
which is the owner's step; he was told the same morning. The gap this leaves is a current monthly market-rent index.

## What an engine may read (ops 7316, read only)

- **The system's own series store** (the resolver the site and the plumbing gauges use) already holds, as FRED serves
  them and current to October 2026: the price index's rent of primary residence, owners' equivalent rent and shelter
  (Bureau of Labor Statistics); rental and homeowner vacancy and months' supply (Census Bureau); Realtor.com's listing
  counts, price-reduced count, days on the market and asking price; Zillow's home value index; the housing agency's
  and Case-Shiller's price indexes; Freddie Mac's mortgage rate. Realtor.com asks for credit to "Realtor.com®
  Economic Research" and a link to its data library; Zillow asks for clear credit. Both travel in the reading.
- **The Bureau of Labor Statistics' research workbook** of new-tenant rent (R-CPI-NTR, from 2005) and all-tenant
  regressed rent (R-CPI-ATR, from 1999): public domain, answers an honest client. Its newest quarter is 2025 Q3 - the
  bureau paused the series in April 2026 - so it is history, and the reading marks it stale.

Before this the system had `justhodl-construction-housing` (24 FRED series, a cycle regime) and no rent series at all.

## justhodl-rents-housing 1.0.0

- `rent_workbook.py`: the .xlsx read with `zipfile` and `ElementTree` (no library). The bureau prints its 4-quarter
  change as a LOG change (12.4 at the 2022 peak where the plain percent change of the same index is 13.2): each printed
  change is held to its own index within 0.2, and the plain percent change stands beside it, comparable with the price
  index's. A workbook of another shape (a missing sheet, another header, a skipped quarter, a change that is not its
  index's) is refused and the figures held stay.
- `rents_housing.py`: the reading, schema `rents-housing.v1`. Rent, owners' equivalent rent, shelter: on the year, the
  three- and six-month pace at an annual rate, the trend word, where the figure stands in its own history. The research
  indexes with the bureau's interval. Vacancy. Listings on the year; price cuts as a share of homes for sale and days on
  the market, each ranked among the same month of other years (both have a season). Home values three ways. The
  mortgage rate. Month-by-month history from 2000 and quarter-by-quarter. Every publisher named beside its series.
  No score, no advice.
- **The month the bureau did not publish.** There is no price index for October 2025. A change measured from that month
  stands on the geometric mean of the months either side of it; every such figure is marked `bridged`, the history rows
  carry a mark, and the headline says "on a bridged base".
- `lambda_function.py`: asks the series store for eighteen series and the bureau for one workbook, as itself
  (`JustHodl-research/1.0`); nothing else (a test walks the syntax tree: `urlopen` appears in two functions). A series
  that comes back short or shrunken is not taken; without the rent series the last good reading is left where it is.
  Once a day, 16:40 UTC. Kept under `data/warm/rents-housing/`: the research indexes as read, the workbook as published
  (public domain), the state.
- 21 engine tests on the bureau's real workbook reduced to rows and cells. Dry run on the real sources (ops 7317):
  eighteen of eighteen series, no problem.

First reading, October 2026: rent +2.9% on the year (three-month pace +2.5%), owners' equivalent rent +3.4%, shelter
+3.4% against all items +4.0%; rental vacancy 7.6% (7.1% a year before); homes for sale +7.6% on the year, new
listings -7.5%, pending -10.7%, 33.3% of listings with a price cut; home values -1.5% (Zillow), +2.32% (housing agency),
+2.15% (Case-Shiller); 30-year mortgage 7.21%, higher than 95% of weeks since 2000.

## The reader and the page

- `aws/shared/rents_read.py`: the one reader (parse / load / brief / headline / rent / credits / source). The brief
  carries `credits`, so an engine that shows the figures names their publishers. A deployment test holds the rule that
  no engine and no shared module names a host of the three publishers an engine may not fetch.
- `rents-housing.html` + `jh-rents-housing.js`: eight tiles (four with a gauge of where the figure stands), eight charts
  drawn at their box's width with every end figure in a margin column (with several series each carries its series'
  dot, so a paused index still reads against the others), the month-by-month table, the credits with their links.
  Three series colours checked together on the page's surface. Looked at in a local browser on the real reading before
  pushing; 9 page tests.

## Ops

7316 the sources an engine may read (read only) · 7317 dry run on the real sources (read only; one request to the
bureau) · **7318 APPLY ONCE** (first reading) · 7319 own runs and the page in a browser (read only, re-runnable).
