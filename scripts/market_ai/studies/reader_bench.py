#!/usr/bin/env python3
"""reader_bench - how well a free model reads notes, on notes made up for this test (none is his). Prints only its own test notes' numbers.
usage: reader_bench.py <model name>"""
import pathlib
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import reader as R  # noqa: E402

# (note, what must be found, what may also be found)   an answer names cause, state's side, effect, way
G = [
    ("Strong dollar = pain for emerging markets, every time", ["dollar up > emerging_stocks down"], []),
    ("dxy breaking down is rocket fuel for btc and gold", ["dollar down > bitcoin up", "dollar down > gold up"], []),
    ("The yield curve un-inverting is the real recession signal, not the inversion", ["curve_10y2y steepens > recession up"], ["curve_10y3m steepens > recession up"]),
    ("Fed funds are what banks charge each other overnight.", [], []),
    ("pick up milk and eggs", [], []),
    ("QT drains reserves out of the banking system and sooner or later repo rates blow up", ["fed_balance down > reserves down", "fed_balance down > repo_stress up"], ["reserves down > repo_stress up", "reserves low > repo_stress up"]),
    ("Every time HY spreads blow out past 800 bps you want to be buying stocks for the next year", ["junk_spread above 800 > sp500 up"], ["junk_spread above 8 > sp500 up"]),
    ("Nobody ever went broke taking profits", [], []),
    ("USDJPY falling fast means the carry trade is unwinding and risk assets get hit within weeks", ["yen up > sp500 down"], ["yen up > crisis up", "yen up > sp500 crash"]),
    ("AAPL PE is 31", [], []),
    ("Oil shocks come before most recessions", ["oil up > recession up"], []),
    ("when copper outruns gold yields go up", ["copper up > yield_10y up", "copper up & gold down > yield_10y up"], []),
    ("higher real yields are poison for gold", ["real_yield up > gold down"], []),
    ("My cousin's wedding is on June 4", [], []),
    ("The TGA refill after the debt ceiling deal takes liquidity out of markets, stocks usually wobble for a couple of months", ["treasury_cash up > net_liquidity down", "treasury_cash up > sp500 down"], ["net_liquidity down > sp500 down"]),
    ("Money supply growth leads inflation by about 18 months", ["money_supply up > inflation up"], []),
    ("The 2 year yield tells you where the Fed is going", ["yield_2y up > fed_rate up", "yield_2y down > fed_rate down"], []),
    ("banks tighten standards, credit dries up, unemployment rises. always in that order", ["loan_standards up > unemployment up", "loan_standards up > bank_lending down"], ["bank_lending down > unemployment up"]),
    ("RRP is the balance of cash that funds park at the Fed", [], []),
    ("Semis lead the Nasdaq. If SOX rolls over the QQQ is next", ["chips down > nasdaq down"], ["chips up > nasdaq up"]),
    ("BOJ raising rates pulls Japanese money home, treasuries sell off", ["japan_yield up > treasuries down", "japan_yield up > yield_10y up"], ["japan_yield up > yen up"]),
    ("Meeting with the accountant moved to 3", [], []),
    ("In 2008 the S&P 500 fell 57% from top to bottom", [], []),
    ("Regional banks breaking down has been a good early warning of trouble for the whole market", ["banks down > sp500 down"], ["banks down > crisis up", "banks down > sp500 crash"]),
    ("Buy when the VIX is over 45, sell when nobody is afraid", ["vix above 45 > sp500 up"], ["vix low > sp500 down"]),
    ("Fed cutting rates because something broke is not bullish, stocks keep falling after the first cut", ["fed_rate down > sp500 down"], []),
    ("Utilities and staples outperform = big money getting defensive, correction ahead", ["utilities up > sp500 down", "staples up > sp500 down"], ["utilities up & staples up > sp500 down"]),
    ("mortgage rates at 8 would kill the homebuilders", ["mortgage_rate above 8 > homebuilders down", "mortgage_rate up > homebuilders down"], ["mortgage_rate high > homebuilders down"]),
    ("what is the difference between SOFR and EFFR?", [], []),
    ("China easing credit lifts copper and the Aussie", [], ["bank_lending up > copper up"]),
    ("wide BTP bund spread, the euro goes down", ["italy_spread up > euro down"], ["italy_spread high > euro down"]),
    ("Falling jobless claims are good for small caps", ["jobless_claims down > small_caps up"], []),
    ("remember: bear markets end when the unemployment rate is still going up", ["unemployment up > sp500 up"], []),
    ("ISM below 50 for months, earnings follow it down", ["industrial_output down > profits down"], ["industrial_output low > profits down", "industrial_output below 50 > profits down"]),
    ("Silver runs last and fastest in a gold bull market", ["gold up > silver up"], []),
    ("Dollar shortage shows up first in cross currency basis, then the Fed opens the swap lines, that's the bottom for stocks", ["swap_lines up > sp500 up"], ["dollar up > swap_lines up"]),
    ("margin debt at record highs, that's how tops look", ["margin_debt record > sp500 down"], ["margin_debt high > sp500 down", "margin_debt record > sp500 crash"]),
    ("Crypto follows global liquidity with a lag of 10 weeks", ["net_liquidity up > bitcoin up"], ["net_liquidity down > bitcoin down"]),
    ("the password for the wifi is on the fridge", [], []),
    ("Rising unemployment forces the Fed to cut", ["unemployment up > fed_rate down"], []),
    ("Discount window usage spiking = a bank is in trouble", ["discount_window up > banks down"], ["discount_window up > crisis up"]),
    ("inflation over 5% has never come down without a recession", ["inflation above 5 > recession up"], []),
    ("Eurodollar futures curve inverted: the system expects cuts and trouble", [], ["curve_10y2y inverted > fed_rate down", "curve_10y3m inverted > fed_rate down"]),
    ("long bond yields spiking hurt tech the most", ["yield_30y up > tech down", "yield_10y up > tech down", "yield_30y up > nasdaq down"], ["yield_10y up > nasdaq down"]),
    ("Deposits leave banks for money market funds when T bills pay more, lending shrinks after that", ["yield_3m up > bank_deposits down", "bank_deposits down > bank_lending down"], ["yield_3m up > money_funds up", "yield_3m up > bank_lending down", "yield_3m high > bank_deposits down", "yield_3m high > money_funds up"]),
    ("Warren Buffett was born in Omaha", [], []),
    ("weak yen helps the nikkei", ["yen down > japan_stocks up"], []),
    ("Gold miners making new highs before gold does is bullish for gold", ["gold_miners up > gold up", "gold_miners record > gold up"], []),
    ("Falling oil is a tax cut for the consumer, retail does well", ["oil down > retail_stocks up", "oil down > retail_sales up"], []),
    ("yuan devaluation exports deflation to the whole world and commodities fall", ["yuan down > inflation down"], ["yuan down > copper down", "yuan down > oil down", "yuan down > producer_prices down"]),
]
ANY = {4: 0, 11: 1, 14: 1, 16: 1, 20: 1, 27: 1, 43: 1, 47: 1, 48: 1}     # notes where one of the listed answers is enough


def norm(k):
    return R.key(R.parse(k)[0]).replace(" soon", "")


def main():
    name = sys.argv[1] if len(sys.argv) > 1 else "gptoss20b"
    t0 = time.time()
    r = R.Reader(name, "/tmp/models")
    print("loaded", name, round(time.time() - t0), "s", r.size >> 20, "MB", flush=True)
    t0 = time.time()
    got = {}
    for g in R.batches([(i, n[0]) for i, n in enumerate(G)]):
        got.update(r.read(g))
    t1 = time.time() - t0
    print("read %d notes in %.0f s, in %d out %d tokens" % (len(G), t1, r.m.tokens_in, r.m.tokens_out), flush=True)
    t0 = time.time()
    for label, check in (("as read", False), ("after the second look", True)):
        good = bad = found = want = 0
        wrong = []
        for i, (t, must, may) in enumerate(G):
            ids = got[i] if isinstance(got[i], list) else []
            if check:
                ids = [x for x in ids if r.says(t, x)]
            ks = [norm(R.key(x)) for x in ids]
            ok = {norm(x) for x in must + may}
            hit = [k for k in must if norm(k) in ks]
            need = min(1, len(must)) if i in ANY or i in {k - 1 for k in ANY} else len(must)
            want += need
            found += min(need, len(hit)) if need < len(must) else len(hit)
            good += sum(k in ok for k in ks)
            for k in ks:
                if k not in ok:
                    bad += 1
                    wrong.append((i, k))
        print("%s: right %d, wrong %d (%.0f%% right), found %d of %d wanted" % (label, good, bad, 100 * good / max(1, good + bad), found, want), flush=True)
        for w in wrong:
            print("   not in the answers:", w[0], w[1])
    print("second look %.0f s" % (time.time() - t0), "off:", [i for i in got if got[i] == "off"])
    for i, (t, must, may) in enumerate(G):
        ks = [norm(R.key(x)) for x in got[i]] if isinstance(got[i], list) else got[i]
        miss = [m for m in must if norm(m) not in ks]
        if miss:
            print("   missed", i, miss, "| got", ks)


if __name__ == "__main__":
    main()
