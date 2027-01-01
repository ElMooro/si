- `00:43:14` OK crypto-options 1440 wide 0 rows 13 err [] :: "§4The day's largest option trades\n\nMoney paid for the options themselves. A block is a trade agreed in private, usually between professionals. One side can be part of a larger plan you can't see.\n\n§4.1$57.6M changed hands in Bitcoin options in a day: 52% on trades that gain from a rise.\nCalls: $16.8M bought, $12.5M sold.\nPuts: $15.2M bought, $13.2M sold.\nBlocks: 64% was agreed in private. One day says little; our own record of this has only just begun.\n§4.2\nTRADE\tGAINS IF\tPRICE LEVEL\tFROM TODAY\tUNTIL\tPAID ▾\tON COINS\nWORTH\nBOUGHT PUTS BLOCK\tit falls under\t$58,000\t+17%\tJan 29, 2027\t$4.0M\t$24.7M\nSOLD PUTS BLOCK\tit stays over\t$42,000\t−15%\tSep 24, 2027\t$2.4M\t$24.7M\nSOLD CALLS BLOCK\tit stays under\t$70,000\t+42%\tSep 24, 2027\t$1.8M\t$22.2M\nBOUGHT CALLS BLOCK\tit rises past\t$55,000\t+11%\tJun 25, 2027\t$1.3M\t$9.9M\nSOLD PUTS\tit stays over\t$200,000\t+305%\tMar 26, 2027\t$891K\t$296K\nBOUGHT CALLS BLOCK\tit rises past\t$54,000\t+9%\tMar 26, 2027\t$879K\t$9.9M\nBOUGHT CALLS BLOCK\tit rises past\t$54,000\t+9%\tMar 26, 2027\t$879K\t$9.9M\nSOLD PUTS\tit stays over\t$190,000\t+285%\tMar 26, 2027\t$832K\t$296K\nBOUGHT PUTS\tit falls under\t$170,000\t+244%\tMar 26, 2027\t$713K\t$296K\nBOUGHT PUTS\tit falls under\t$160,000\t+224%\tMar 26, 2027\t$654K\t$296K\nBOUGHT CALLS BLOCK\tit rises past\t$55,000\t+11%\tJun 25, 2027\t$644K\t$4.9M\nBOUGHT CALLS BLOCK\tit rises past\t$55,000\t+11%\tJun 25, 2027\t$640K\t$4.9M\nShow all 25"
- `00:43:18` OK crypto-holders 1440 wide 0 rows 3 err [] :: "§846% of all Bitcoin is worth less than was paid for it, one of the worst readings since 2012.\nRecent buyers paid $56,660 on average and are 13% under water.\nLong-term holders paid $46,330 and are 6% ahead. 1,723,000 coins left their hands or changed wallets in a month, 365,688 of them on Dec 6, 2026 alone. A day like that is mostly an exchange moving its own coins, so don't read it all as selling. They hold 71% of all.\nSellers take losses: a coin sold this week fetched 1.2% less than it cost."
**Status:** failure  
**Duration:** 159.5s  
**Finished:** 2027-01-01T00:45:29+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19925_crypto_options_onchain_look.py", line 46, in <module>
    assert not bad
           ^^^^^^^
AssertionError

```

## Log
- `00:43:49` FAIL onchain 1440 Page.wait_for_selector: Timeout 30000ms exceeded.
Call log:
  - waiting for locator(".wrap .dial") to be visible
 []
- `00:44:19` FAIL crypto-exchanges 1440 Page.wait_for_selector: Timeout 30000ms exceeded.
Call log:
  - waiting for locator("#x-read li:nth-child(4)") to be visible
 []
- `00:44:23` OK crypto-options 390 wide 0 rows 13 err [] :: "§4The day's largest option trades\n\nMoney paid for the options themselves. A block is a trade agreed in private, usually "
- `00:44:27` OK crypto-holders 390 wide 0 rows 3 err [] :: "§846% of all Bitcoin is worth less than was paid for it, one of the worst readings since 2012.\nRecent buyers paid $56,66"
- `00:44:58` FAIL onchain 390 Page.wait_for_selector: Timeout 30000ms exceeded.
Call log:
  - waiting for locator(".wrap .dial") to be visible
 []
- `00:45:28` FAIL crypto-exchanges 390 Page.wait_for_selector: Timeout 30000ms exceeded.
Call log:
  - waiting for locator("#x-read li:nth-child(4)") to be visible
 []
