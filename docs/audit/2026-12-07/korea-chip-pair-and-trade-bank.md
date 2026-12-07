# The Korea chip pair, and the Korea trade bank (2026-12-07)

Khalid, 2026-12-07 08:57 CT: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no
stage. I have not looked into why. Do this"

## Why the pair was empty (ops 7321, read only)

- Boom stage's `KR-semis` pair had ONE source for its value leg: `asia-leads.korea_flash_tape.latest.yoy_pct` - a
  "first 20 days of the month" export figure that the Asia leads engine picks out of NEWS HEADLINES (Google News
  RSS, NewsAPI, FMP news) with a regular expression, for the current calendar month only.
- On 2026-12-07 that search read 67 headlines and matched none; its kept file `asia/kr-flash-tape.json` held no hit
  at all; two of its three feeds returned no article. The expression wants "first 20 days" plus a percent written
  "%" or "percent" in one headline; the Korean wire writes "pct" and most headlines lead with chips and dollar totals.
- The engine's other route (the customs service's press board through the edge) reported "no item on board"; its
  monthly block (OECD figures via FRED) was three months old; the Asia trade bank's Korea lane has waited for a Bank
  of Korea key since August 2026 (`kr_series 0`).
- Asia leads is a locked research engine of another lane: it was NOT edited.

## First repair: boom stage 1.10.0 (deployed 15:21 UTC, run 47851100137)

When the tape holds no first-20-days figure, the pair's value leg is Korea's whole-month goods exports on the year,
which the Asia leads document already carries (`korea_exports`, FRED series XTEXVA01KRM667N): labelled "whole month,
all goods", with its month, and left out with a reason when it is more than three months back. Dry run on the live
documents (ops 7322): +83.7% for 2026-09 against gateway ports -5.1% -> EARLY_PRICE_LED.

## The proper source: justhodl-korea-trade 1.0.0

Korea's Ministry of Trade, Industry and Resources (산업통상부) publishes each month's exports by product on the 1st
of the next month on its press board, https://www.motir.go.kr/kor/article/ATCL3f49a5a8c . The board states the
licence: 공공누리 1유형 (출처표시) - free use with the source named. It answers an honest client without a key.

- **What a release is.** An article page. Some months the page carries the release's body; every month it carries
  attachments: a Hangul document (`.hwpx`, a zip of XML, or the older binary `.hwp`) and a PDF. Of fifteen months
  sampled, seven had the body on the page, three only a `.hwpx`, five only a `.hwp`.
- **The readers** (`hangul_docs.py`, standard library only): a page as lines by table cell; a `.hwpx` by its
  paragraphs; a binary `.hwp` through its compound-file container (FAT, mini stream, directory tree), raw-deflate
  sections and paragraph-text records. Held against the page on the real board (ops 7326): for 2026-09 (`.hwp`),
  2026-10 and 2026-11 (`.hwpx`) the attachment gives exactly the page's figures. PDFs are not opened.
- **The release reader** (`korea_release.py`): the month's exports, imports and balance; the products table (twenty
  products since September 2026, each with its change on the year; a sentence's decimal is taken over the table's
  whole number); the regions table; the memory contract prices the ministry quotes; and, in the older layout, the
  year's month-by-month lines. A semiconductor figure outside 7-75% of the month's exports is refused: twice in the
  first dry run a part ("system semiconductors") had been taken for the whole.
- **The bank** (`lambda_function.py`): once a day (03:20 UTC) one request to the board's search; a new month costs
  one to three more. A request every two seconds, one retry for a dropped connection, stop after four refusals in a
  row. The first run walks eight pages and reads the newest ten releases; later runs work back through the kept
  list, ten a day. The ministry's site began dropping connections after about a hundred requests in half an hour of
  probing on 2026-12-07 - hence the gentle pace.
- **What is kept where.** The releases as served: `korea-trade-bank/original/` (outside the published folder,
  closed: a release's header names the press office's people). Figures by month: `data/warm/korea-trade/`. The
  reading: `data/korea-trade.json` (schema `korea-trade.v1`). Reader: `aws/shared/korea_trade_read.py`.
- **November 2026 as released on 1 December:** exports $121.64bn, +100.2% on the year; semiconductors $62.98bn,
  +264.9%, 51.8% of the total (28.4% a year earlier); everything but semiconductors +34.9%; DDR5 16Gb contract
  price $51.0.

## Boom stage 1.11.0

The pair is the chip pair, so its value leg is first of all the ministry's semiconductor exports on the year
(`korea_trade_read.chips`), when the reading is current (one or two months behind). The news tape's first-20-days
figure (all goods) and the whole-month figure follow, in that order. This changes the order the engine was built
with (the tape came first); the tape's figure is still noted beside the leg when there is one.

## Page

`korea-trade.html` + `jh-korea-trade.js`: six tiles, semiconductors against everything else (dollars and on the
year), semiconductors' share, memory contract prices, products and regions of the newest month, the months as a
table. A month the bank could not read is drawn as a gap and listed as "not read": nothing is filled in.

## Still open

- Months the reader refuses: 2026-05 and 2026-06 (the semiconductor total is worded another way in that layout),
  2025-12 and most of 2023-2025-05 (older layouts). ops 7327 prints those releases' own wording to mend the reader;
  the site was not answering when it was first run.
- 2026-08's release is not found by the board's search under the usual title.
- Checks: ops 7323 (boom stage's own run 14:07 UTC, the pair's row in a browser), ops 7329 (the bank's own run 03:20
  UTC and the page in a browser). ops 7328 is the apply-once first light.
