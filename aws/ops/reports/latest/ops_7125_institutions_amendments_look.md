# 7125 - amended 13F reports: is a manager's quarter counted twice? (read-only)

**Status:** success  
**Duration:** 260.8s  
**Finished:** 2026-12-01T00:15:07+00:00  

## Data

| quarters | read_only |
|---|---|
| 2 | True |

## Log
## quarter 2026-09-30

- `00:11:41` managers with a report 8875; with more than one filing 111; filings by form and amendment kind: {'13F-HR / -': 8882, '13F-HR/A / RESTATEMENT': 91, '13F-HR/A / NEW HOLDINGS': 17, '13F-HR / NEW HOLDINGS': 1}
- `00:11:41` 1. the managers in question
- `00:11:41`   MML INVESTORS SERVICES, LLC
- `00:11:41`       2026-11-13  13F-HR     -              rows   2910     $32.8bn  STANDS
- `00:11:41`   AMERICAN CENTURY COMPANIES INC
- `00:11:41`       2026-11-12  13F-HR     -              rows   2926    $228.9bn  
- `00:11:41`       2026-11-20  13F-HR/A   NEW HOLDINGS   rows   2933    $229.2bn  STANDS
- `00:11:41`   MORGAN STANLEY
- `00:11:41`       2026-11-13  13F-HR     -              rows  45241   $1955.9bn  
- `00:11:41`       2026-11-25  13F-HR/A   RESTATEMENT    rows  45240   $1946.3bn  STANDS
- `00:11:41`   TUDOR INVESTMENT CORP ET AL
- `00:11:41`       2026-11-16  13F-HR     -              rows   3509     $76.6bn  STANDS
- `00:11:41`   First Eagle Investment Management, LLC
- `00:11:41`       2026-11-10  13F-HR     -              rows    614     $63.7bn  STANDS
- `00:11:41`   Cambridge Investment Research Advisors, Inc.
- `00:11:41`       2026-11-02  13F-HR     -              rows   4033      $0.0bn  STANDS
- `00:11:41`   Mitsubishi UFJ Morgan Stanley Securities Co., Ltd.
- `00:11:41`       2026-11-06  13F-HR     -              rows    176      $0.0bn  STANDS
- `00:11:41`   Assenagon Asset Management S.A.
- `00:11:41`       2026-10-15  13F-HR     -              rows   1096    $103.3bn  STANDS
- `00:11:41`   Corient Private Wealth LP
- `00:11:41`       2026-11-16  13F-HR     -              rows   4790    $112.4bn  STANDS
- `00:11:41`   Morgan Stanley Institutional Investment Advisors LLC
- `00:11:41`       2026-11-12  13F-HR     -              rows      5      $1.0bn  STANDS
- `00:11:41` 2. every amendment marked NEW HOLDINGS, replayed in filing order with the engine's own rule (inst_build.again)
- `00:11:55`    amendments: 17 of 17 managers; read as the report again (restates): 10, $246.3bn as filed; read as additions: 7, $0.3bn as filed
- `00:11:55`       RESTATES  AMERICAN CENTURY COMPANIES INC           the amendment  2933 lines  $229.2bn; already in what stood  2926 (100% of it, 100% of what stood; shares near the same on  2926); what stood  2926 lines
- `00:11:55`       RESTATES  MIZUHO SECURITIES USA LLC                the amendment   716 lines    $6.3bn; already in what stood   714 (100% of it,  99% of what stood; shares near the same on   708); what stood   720 lines
- `00:11:55`       RESTATES  Militia Capital Management LLC           the amendment   314 lines    $4.1bn; already in what stood   313 (100% of it, 100% of what stood; shares near the same on   312); what stood   314 lines
- `00:11:55`       RESTATES  Greenwich Wealth Management LLC          the amendment   308 lines    $3.1bn; already in what stood   301 ( 98% of it,  99% of what stood; shares near the same on   300); what stood   305 lines
- `00:11:55`       RESTATES  CANTOR FITZGERALD INVESTMENT ADVISORS L. the amendment   229 lines    $1.8bn; already in what stood   178 ( 78% of it, 100% of what stood; shares near the same on   172); what stood   178 lines
- `00:11:55`       RESTATES  Euro Pacific Asset Management, LLC       the amendment   110 lines    $1.1bn; already in what stood   106 ( 96% of it,  98% of what stood; shares near the same on   102); what stood   108 lines
- `00:11:55`       RESTATES  Prospera Capital Management, LLC         the amendment    75 lines    $0.4bn; already in what stood    61 ( 81% of it,  97% of what stood; shares near the same on    43); what stood    63 lines
- `00:11:55`       RESTATES  Alpha Wealth Funds, LLC                  the amendment    43 lines    $0.2bn; already in what stood    28 ( 65% of it,  97% of what stood; shares near the same on    24); what stood    29 lines
- `00:11:55`       adds      ADAR1 Capital Management, LLC            the amendment     6 lines    $0.2bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood   266 lines
- `00:11:55`       RESTATES  JCSD Capital, LLC                        the amendment    23 lines    $0.1bn; already in what stood    22 ( 96% of it, 100% of what stood; shares near the same on    22); what stood    22 lines
- `00:11:55`       adds      Mirae Asset Global Investments Co., Ltd. the amendment     1 lines    $0.1bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood  1660 lines
- `00:11:55`       adds      BlueCrest Capital Management Ltd         the amendment     1 lines    $0.0bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood   303 lines
- `00:11:55`       adds      Corient IA LP                            the amendment     1 lines    $0.0bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood    65 lines
- `00:11:55`       adds      NEA Management Company, LLC              the amendment     1 lines    $0.0bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood    25 lines
- `00:11:55`       adds      CANADA LIFE ASSURANCE Co                 the amendment   806 lines    $0.0bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood  1785 lines
- `00:11:55`       adds      Cisco Systems, Inc.                      the amendment     1 lines    $0.0bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood     5 lines
- `00:11:55`       RESTATES  FDx Advisors, Inc.                       the amendment   173 lines    $0.0bn; already in what stood    96 ( 55% of it, 100% of what stood; shares near the same on    96); what stood    96 lines
- `00:11:55` 3. read as additions though a tenth or more of the lines are already there: 0
- `00:11:55` 4. read as the report again with fewer than ten lines on either side: 0 []
- `00:11:55` 5. what the engine's rule returns: managers 8875, with an amendment standing 105, amendments read as the report again 10
## quarter 2026-06-30

- `00:11:59` managers with a report 8961; with more than one filing 207; filings by form and amendment kind: {'13F-HR / -': 8960, '13F-HR/A / RESTATEMENT': 168, '13F-HR/A / NEW HOLDINGS': 63, '13F-HR / NEW HOLDINGS': 1}
- `00:11:59` 1. the managers in question
- `00:11:59`   MML INVESTORS SERVICES, LLC
- `00:11:59`       2026-08-07  13F-HR     -              rows   3254     $49.0bn  STANDS
- `00:11:59`   AMERICAN CENTURY COMPANIES INC
- `00:11:59`       2026-08-12  13F-HR     -              rows   2884    $226.3bn  STANDS
- `00:11:59`   MORGAN STANLEY
- `00:11:59`       2026-08-13  13F-HR     -              rows  45905   $1890.8bn  STANDS
- `00:11:59`   TUDOR INVESTMENT CORP ET AL
- `00:11:59`       2026-08-14  13F-HR     -              rows   3458     $71.9bn  STANDS
- `00:11:59`   First Eagle Investment Management, LLC
- `00:11:59`       2026-08-05  13F-HR     -              rows    614     $59.9bn  
- `00:11:59`       2026-08-24  13F-HR/A   NEW HOLDINGS   rows    616     $60.8bn  STANDS
- `00:11:59`   Cambridge Investment Research Advisors, Inc.
- `00:11:59`       2026-07-27  13F-HR     -              rows   3774      $0.0bn  
- `00:11:59`       2026-07-30  13F-HR/A   NEW HOLDINGS   rows   4043      $0.0bn  STANDS
- `00:11:59`   Mitsubishi UFJ Morgan Stanley Securities Co., Ltd.
- `00:11:59`       2026-07-15  13F-HR     -              rows    158      $0.0bn  STANDS
- `00:11:59`   Assenagon Asset Management S.A.
- `00:11:59`       2026-07-08  13F-HR     -              rows   1158     $80.2bn  
- `00:11:59`       2026-08-21  13F-HR/A   NEW HOLDINGS   rows   1159     $80.2bn  STANDS
- `00:11:59`   Corient Private Wealth LP
- `00:11:59`       2026-08-12  13F-HR     -              rows   3904     $78.6bn  
- `00:11:59`       2026-08-17  13F-HR/A   RESTATEMENT    rows   3198     $77.5bn  
- `00:11:59`       2026-08-27  13F-HR/A   RESTATEMENT    rows   3895     $72.2bn  STANDS
- `00:11:59`   Morgan Stanley Institutional Investment Advisors LLC
- `00:11:59`       2026-08-13  13F-HR     -              rows      5      $1.1bn  STANDS
- `00:11:59` 2. every amendment marked NEW HOLDINGS, replayed in filing order with the engine's own rule (inst_build.again)
- `00:12:53`    amendments: 63 of 55 managers; read as the report again (restates): 32, $852.0bn as filed; read as additions: 31, $47.7bn as filed
- `00:12:53`       RESTATES  ROYAL BANK OF CANADA                     the amendment  7606 lines  $671.6bn; already in what stood  7605 (100% of it, 100% of what stood; shares near the same on  7604); what stood  7605 lines
- `00:12:53`       RESTATES  Assenagon Asset Management S.A.          the amendment  1159 lines   $80.2bn; already in what stood  1158 (100% of it, 100% of what stood; shares near the same on  1158); what stood  1158 lines
- `00:12:53`       RESTATES  First Eagle Investment Management, LLC   the amendment   425 lines   $60.8bn; already in what stood   424 (100% of it, 100% of what stood; shares near the same on   424); what stood   424 lines
- `00:12:53`       adds      Exor N.V.                                the amendment     4 lines   $20.8bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood     3 lines
- `00:12:53`       RESTATES  CANTOR FITZGERALD, L. P.                 the amendment   320 lines    $9.3bn; already in what stood   319 (100% of it, 100% of what stood; shares near the same on   319); what stood   319 lines
- `00:12:53`       RESTATES  MIZUHO SECURITIES USA LLC                the amendment   690 lines    $6.2bn; already in what stood   599 ( 87% of it,  88% of what stood; shares near the same on    64); what stood   684 lines
- `00:12:53`       adds      PERSHING SQUARE INC.                     the amendment     1 lines    $6.1bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood    14 lines
- `00:12:53`       adds      Blackstone Inc.                          the amendment     2 lines    $6.0bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood   518 lines
- `00:12:53`       RESTATES  CHECK CAPITAL MANAGEMENT INC/CA          the amendment    53 lines    $3.8bn; already in what stood    53 (100% of it, 100% of what stood; shares near the same on    52); what stood    53 lines
- `00:12:53`       adds      CHECK CAPITAL MANAGEMENT INC/CA          the amendment    17 lines    $3.7bn; already in what stood    17 (100% of it,  32% of what stood; shares near the same on    17); what stood    53 lines
- `00:12:53`       RESTATES  ANCHOR CAPITAL ADVISORS LLC              the amendment   245 lines    $3.6bn; already in what stood   244 (100% of it, 100% of what stood; shares near the same on   244); what stood   244 lines
- `00:12:53`       adds      Amundi                                   the amendment     1 lines    $3.1bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood  2062 lines
- `00:12:53`       RESTATES  Nantahala Capital Management, LLC        the amendment   155 lines    $3.0bn; already in what stood   152 ( 98% of it, 100% of what stood; shares near the same on   152); what stood   152 lines
- `00:12:53`       adds      Galileo (PTC) Ltd                        the amendment     1 lines    $1.8bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood     3 lines
- `00:12:53`       RESTATES  DEARBORN PARTNERS LLC                    the amendment   285 lines    $1.8bn; already in what stood   264 ( 93% of it,  98% of what stood; shares near the same on   223); what stood   269 lines
- `00:12:53`       RESTATES  Trust Asset Management LLC               the amendment   229 lines    $1.6bn; already in what stood   194 ( 85% of it,  89% of what stood; shares near the same on   194); what stood   217 lines
- `00:12:53`       adds      FARALLON CAPITAL MANAGEMENT, L.L.C.      the amendment     3 lines    $1.4bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood    89 lines
- `00:12:53`       RESTATES  1607 Capital Partners, LLC               the amendment   142 lines    $1.1bn; already in what stood   141 ( 99% of it, 100% of what stood; shares near the same on   141); what stood   141 lines
- `00:12:53`       adds      Davidson Kempner Capital Management LP   the amendment     4 lines    $1.1bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood   241 lines
- `00:12:53`       RESTATES  Arini Capital Management Ltd             the amendment    28 lines    $1.0bn; already in what stood    27 ( 96% of it, 100% of what stood; shares near the same on    27); what stood    27 lines
- `00:12:53`       RESTATES  GFS Advisors, LLC                        the amendment   266 lines    $0.9bn; already in what stood   162 ( 61% of it,  61% of what stood; shares near the same on    14); what stood   266 lines
- `00:12:53`       adds      HighTower Advisors, LLC                  the amendment     1 lines    $0.9bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood  3797 lines
- `00:12:53`       RESTATES  HOWARD FINANCIAL SERVICES, LTD.          the amendment   238 lines    $0.9bn; already in what stood   237 (100% of it,  88% of what stood; shares near the same on   212); what stood   269 lines
- `00:12:53`       RESTATES  Pembroke Management, LTD                 the amendment   100 lines    $0.8bn; already in what stood    78 ( 78% of it, 100% of what stood; shares near the same on    78); what stood    78 lines
- `00:12:53`       RESTATES  KNIGHTSBRIDGE ASSET MANAGEMENT, LLC      the amendment   303 lines    $0.8bn; already in what stood   192 ( 63% of it,  84% of what stood; shares near the same on   130); what stood   228 lines
- `00:12:53`       adds      O'Connor Alternative Investments, LLC    the amendment     9 lines    $0.7bn; already in what stood     0 (  0% of it,   0% of what stood; shares near the same on     0); what stood   156 lines
- `00:12:53` 3. read as additions though a tenth or more of the lines are already there: 7
- `00:12:53`       CHECK CAPITAL MANAGEMENT INC/CA          the amendment    17 lines    $3.7bn; already in what stood    17 (100% of it,  32% of what stood; shares near the same on    17); what stood    53 lines
- `00:12:53`       NORRIS PERNE & FRENCH LLP/MI             the amendment    65 lines    $0.6bn; already in what stood    56 ( 86% of it,  38% of what stood; shares near the same on    16); what stood   147 lines
- `00:12:53`       Blackstone Inc.                          the amendment     5 lines    $0.2bn; already in what stood     4 ( 80% of it,   1% of what stood; shares near the same on     0); what stood   521 lines
- `00:12:53`       McLaughlin Asset Management, Inc.        the amendment    92 lines    $0.1bn; already in what stood    15 ( 16% of it,  79% of what stood; shares near the same on     5); what stood    19 lines
- `00:12:53`       Mountaineer Partners Management, LLC     the amendment     1 lines    $0.0bn; already in what stood     1 (100% of it,   9% of what stood; shares near the same on     0); what stood    11 lines
- `00:12:53`       Alaska Permanent Fund Corp               the amendment     4 lines    $0.0bn; already in what stood     2 ( 50% of it,  25% of what stood; shares near the same on     0); what stood     8 lines
- `00:12:53`       Capital Analysts, LLC                    the amendment    48 lines    $0.0bn; already in what stood    11 ( 23% of it,   1% of what stood; shares near the same on     0); what stood  1536 lines
- `00:12:53` 4. read as the report again with fewer than ten lines on either side: 0 []
- `00:12:53` 5. what the engine's rule returns: managers 8961, with an amendment standing 207, amendments read as the report again 32
- `00:15:07` the engine's dry run: period 2026-09-30 against 2026-06-30, 261 s, peak memory 1422 MB
- `00:15:07` totals under the corrected rule: {"managers": 8875, "managers_in_both": 8501, "value_usd": 73964271407375, "bought_usd": 5174587959053, "sold_usd": 4777304825377, "net_usd": 397283133649, "securities": 25384, "stocks_value_usd": 64019280349716, "etfs_value_usd": 9842852285677, "etfs_net_usd": 241275899885, "stocks_net_usd": 179736175931, "new_listings_value_usd": 108303453005, "gone_value_usd": 182998990396}
- `00:15:07` on the site now (the rule as it was): managers 8,875, held $74.21tn, bought $5.37tn, sold $4.95tn, net +$427bn
- `00:15:07` quality: {"filings_read": 18183, "rows_read": 7352591, "rows_without_identifier": 0, "managers": 8875, "managers_before": 8961, "managers_in_both": 8501, "amended": 105, "filed_in_thousands": 287, "securities_named": 15966, "securities_unnamed": 9418, "value_named_usd": 73862132635393, "value_unnamed_usd": 102138771982, "named_share_pct": 99.86, "value_as_reported_usd": 71554461947894, "same_security_new_cusip": 186, "splits_read": 57, "positions_set_aside": 6758, "rows_value_and_shares_disagree": 6328, "managers_whose_book_changed_size": 143, "named_by_openfigi_master": 630, "new_listings": 184, "gone": 95}
