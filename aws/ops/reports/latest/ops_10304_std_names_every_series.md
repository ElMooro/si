- `04:42:26` by kind: {"bad:commodity": 2, "bad:future": 5, "bad:index": 2, "stale:fx": 4, "stale:index": 2}
- `04:42:26` history borrowed from an older source (26): DE03Y, JP03Y, FR03Y, ES03Y, CN03Y, KR03Y, MX03Y, NL03Y, PT03Y, GR03Y, AT03Y, BE03Y, IE03Y, NO03Y, NO10Y, DK03Y, TR03Y, ID03Y, PL03Y, RU03Y, CZ03Y, CZ10Y, HU03Y, HU10Y, IL03Y, IL10Y
**Status:** success  
**Duration:** 1308.2s  
**Finished:** 2026-12-18T04:42:26+00:00  

## Data

| errors | names | ok | read | stale |
|---|---|---|---|---|
| 9 | 822 | 807 | 822 | 6 |

## Log
- `04:42:26` fewer than 60 points (195): GB03Y (2), GB07Y (2), GB30Y (2), JP05Y (2), JP07Y (2), JP20Y (2), FR02Y (2), FR05Y (2), FR07Y (2), FR20Y (2), FR30Y (2), IT03Y (2), IT05Y (2), IT07Y (2), IT20Y (2), IT30Y (2), ES02Y (2), ES05Y (2), ES07Y (2), ES20Y (2), ES30Y (2), CA20Y (2), AU07Y (2), AU20Y (2), AU30Y (2), CN02Y (2), CN05Y (2), CN07Y (2), CN20Y (2), CN30Y (2), IN02Y (2), IN03Y (2), IN05Y (2), IN07Y (2), IN30Y (2), KR02Y (2), KR05Y (2), KR20Y (2), KR30Y (2), BR02Y (2), BR03Y (2), BR05Y (2), MX05Y (2), MX07Y (2), MX20Y (2), MX30Y (2), CH02Y (2), CH03Y (2), CH05Y (2), CH07Y (2), CH20Y (2), CH30Y (2), NL02Y (2), NL05Y (2), NL07Y (2), NL20Y (2), NL30Y (2), PT02Y (2), PT05Y (2), PT07Y (2), PT20Y (2), PT30Y (2), GR02Y (2), GR05Y (2), GR07Y (2), GR20Y (2), GR30Y (2), AT02Y (2), AT05Y (2), AT07Y (2), AT10Y (2), AT20Y (2), AT30Y (2), BE02Y (2), BE05Y (2), BE07Y (2), BE10Y (2), BE20Y (2), BE30Y (2), IE02Y (2), IE05Y (2), IE07Y (2), IE10Y (2), IE20Y (2), IE30Y (2), SE02Y (2), SE05Y (2), SE07Y (2), SE10Y (2), SE20Y (2), NO05Y (2), NO20Y (2), DK02Y (2), DK05Y (2), DK10Y (2), DK20Y (2), DK30Y (2), NZ02Y (2), NZ05Y (2), NZ07Y (2), NZ10Y (2), NZ20Y (2), ZA05Y (2), ZA10Y (2), ZA20Y (2), ZA30Y (2), TR02Y (2), TR05Y (2), TR10Y (2), ID05Y (2), ID10Y (2), ID20Y (2), ID30Y (2), SG02Y (2), SG05Y (2), SG10Y (2), SG20Y (2), SG30Y (2), HK02Y (2), HK03Y (2)
- `04:42:26` ## errors
- `04:42:26` ERR TOPIX | Japan Topix | index | 500 | TOPIX is the standard name for Japan Topix; none of its sources answered (^TOPX: no warehouse bars for ^TOPX (US:^TOPX -> ^TOPX): An error occurred (TooManyRequestsException) when calling the Invoke o | ids ['^TOPX', 'TSE:TOPIX']
- `04:42:26` ERR URANIUM | Uranium (UX futures) | commodity | 500 | URANIUM is the standard name for Uranium (UX futures); none of its sources answered (UX=F: no warehouse bars for UX=F (US:UX=F -> UX=F): An error occurred (TooManyRequestsException) when calling the I | ids ['UX=F', 'COMEX:UX1!']
- `04:42:26` ERR BCOMINDEX | Bloomberg commodity index | commodity | 500 | BCOMINDEX is the standard name for Bloomberg commodity index; none of its sources answered (^BCOM: no warehouse bars for ^BCOM (US:^BCOM -> ^BCOM): An error occurred (TooManyRequestsException) when ca | ids ['^BCOM']
- `04:42:26` ERR VX1! | VIX futures | future | TimeoutError |  | ids ['VX=F', 'CBOE:VX1!']
- `04:42:26` ERR MCL1! | Micro WTI crude futures | future | 500 | MCL1! is the standard name for Micro WTI crude futures; none of its sources answered (MCL=F: no warehouse bars for MCL=F (US:MCL=F -> MCL=F): An error occurred (TooManyRequestsException) when calling  | ids ['MCL=F', 'NYMEX:MCL1!']
- `04:42:26` ERR SR31! | 3-month SOFR futures | future | 500 | SR31! is the standard name for 3-month SOFR futures; none of its sources answered (SR3=F: no warehouse bars for SR3=F (US:SR3=F -> SR3=F): An error occurred (TooManyRequestsException) when calling the | ids ['SR3=F', 'CME:SR31!']
- `04:42:26` ERR DX1! | US dollar index futures | future | 500 | DX1! is the standard name for US dollar index futures; none of its sources answered (DX=F: no warehouse bars for DX=F (US:DX=F -> DX=F): An error occurred (TooManyRequestsException) when calling the I | ids ['DX=F', 'ICEUS:DX1!']
- `04:42:26` ERR FGBL1! | Euro Bund futures (Eurex) | future | 500 | FGBL1! is the standard name for Euro Bund futures (Eurex); none of its sources answered (FGBL=F: no warehouse bars for FGBL=F (US:FGBL=F -> FGBL=F): An error occurred (TooManyRequestsException) when c | ids ['FGBL=F', 'EUREX:FGBL1!']
- `04:42:26` ERR V2X | Euro Stoxx 50 volatility (VSTOXX) | index | 500 | V2X is the standard name for Euro Stoxx 50 volatility (VSTOXX); none of its sources answered (^V2TX: no warehouse bars for ^V2TX (US:^V2TX -> ^V2TX): An error occurred (TooManyRequestsException) when  | ids ['^V2TX']
- `04:42:26` ## stale
- `04:42:26` OLD DTWEXBGS | Nominal broad US dollar index (Fed) | index | last 2026-12-11 | fred:DTWEXBGS | ids ['fred:DTWEXBGS']
- `04:42:26` OLD MERVAL | Argentina Merval | index | last 2026-10-16 | ^MERV | ids ['^MERV']
- `04:42:26` OLD SWISSIE | Swiss franc per dollar | fx | last 2026-12-13 | FX:USDCHF | ids ['FX:USDCHF']
- `04:42:26` OLD AUSSIE | Australian dollar | fx | last 2026-12-13 | FX:AUDUSD | ids ['FX:AUDUSD']
- `04:42:26` OLD KIWI | New Zealand dollar | fx | last 2026-12-13 | FX:NZDUSD | ids ['FX:NZDUSD']
- `04:42:26` OLD LOONIE | Canadian dollar per US dollar | fx | last 2026-12-13 | FX:USDCAD | ids ['FX:USDCAD']
