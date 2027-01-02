"""The crypto pages' own lines as library series, so that each can be found in search and drawn on the main chart (provider "cryptodesk"). Khalid, 2026-12-31 22:52 UTC: "all the
crypto data from all the top crypto paltforms that my system dont have". Only lines that no other provider already carries."""
from __future__ import annotations

KEY = "data/warm/crypto-desk/series.json.gz"
P, U, B, N, X = "Percent", "US dollars", "BTC", "Number", "Ratio"
CATS = {"who": "Who owns crypto", "ex": "Exchanges", "fund": "Funds", "bets": "Borrowing and bets", "opt": "Options", "eth": "Ether", "mood": "Mood", "miners": "Miners", "defi": "Chains and DeFi", "cycle": "Cycle signals", "net": "Bitcoin network"}
L = [("dominance", "series.btc", "dominance_btc", "Bitcoin dominance: share of all crypto value", P, "who"), ("dominance", "series.stable", "dominance_stablecoins", "Stablecoin dominance: share of all crypto value", P, "who"), ("dominance", "series.eth", "dominance_eth", "Ether dominance", P, "who"),
     ("dominance", "series.usdt", "dominance_usdt", "Tether (USDT) dominance", P, "who"), ("dominance", "series.usdc", "dominance_usdc", "USDC dominance", P, "who"), ("dominance", "series.alts", "dominance_alts", "Altcoin dominance: all but Bitcoin and stablecoins", P, "who"), ("dominance", "series.alt", "altseason_index", "Altseason index, 0 to 100", "Index", "who"),
     ("cexs", "series.btc", "exchange_btc", "Bitcoin held on exchanges", B, "ex"), ("cexs", "series.eth", "exchange_eth", "Ether held on exchanges", "ETH", "ex"), ("cexs", "series.st", "exchange_stablecoins", "Stablecoins held on exchanges", U, "ex"),
     ("transfers", "coins.BTC.series.net30", "exchange_net_btc_30d", "Bitcoin moved into exchanges less out, 30 days", B, "ex"), ("transfers", "coins.BTC.series.in", "exchange_in_btc", "Bitcoin moved into exchanges, a day, in dollars", U, "ex"), ("transfers", "coins.ETH.series.net30", "exchange_net_eth_30d", "Ether moved into exchanges less out, 30 days", "ETH", "ex"),
     ("funds", "coins.BTC.series.cum", "etf_btc_total", "US Bitcoin funds: money in since the start", "Million US dollars", "fund"), ("funds", "coins.BTC.series.week", "etf_btc_week", "US Bitcoin funds: money in or out, a week", "Million US dollars", "fund"), ("funds", "coins.ETH.series.cum", "etf_eth_total", "US Ether funds: money in since the start", "Million US dollars", "fund"), ("funds", "coins.ETH.series.week", "etf_eth_week", "US Ether funds: money in or out, a week", "Million US dollars", "fund"),
     ("funding", "series.BTC", "funding_btc", "Bitcoin funding rate, a year", P, "bets"), ("funding", "series.ETH", "funding_eth", "Ether funding rate, a year", P, "bets"), ("funding", "series.SOL", "funding_sol", "Solana funding rate, a year", P, "bets"), ("funding", "series.XRP", "funding_xrp", "XRP funding rate, a year", P, "bets"), ("funding", "series.DOGE", "funding_doge", "Dogecoin funding rate, a year", P, "bets"),
     ("options", "coins.BTC.series.skew", "options_skew_btc", "Bitcoin options: price of safety against price of hope", P, "opt"), ("options", "coins.BTC.series.real", "volatility_btc", "Bitcoin: real swings, 30 days, a year's rate", P, "opt"), ("options", "coins.ETH.series.skew", "options_skew_eth", "Ether options: price of safety against price of hope", P, "opt"), ("options", "coins.ETH.series.real", "volatility_eth", "Ether: real swings, 30 days, a year's rate", P, "opt"),
     ("ether", "series.ratio", "eth_btc", "Ether in Bitcoin", X, "eth"), ("ether", "series.supply", "eth_supply", "Ether in existence", "ETH", "eth"), ("ether", "series.staked", "eth_staked", "Ether staked: share of all Ether", P, "eth"), ("ether", "series.entry", "eth_entry", "Ether waiting to be staked", "ETH", "eth"), ("ether", "series.exit", "eth_exit", "Ether waiting to leave staking", "ETH", "eth"), ("ether", "series.apr", "eth_staking_yield", "Ether staking yield", P, "eth"),
     ("mood", "series.fg", "fear_greed", "Crypto fear and greed, 0 to 100", "Index", "mood"), ("mood", "series.wiki", "wikipedia", "Bitcoin's page on Wikipedia: views a day", N, "mood"),
     ("miners", "series.puell", "miners_puell", "Puell multiple, from miners' income", X, "miners"), ("miners", "series.rev", "miners_income", "Miners' income, a day", U, "miners"), ("miners", "series.per", "miners_income_per_hash", "Miners' income for a unit of power", U, "miners"),
     ("chains", "series.tvl", "defi_tvl", "Money locked in DeFi, all chains", U, "defi"), ("chains", "series.dex", "dex_volume_30d", "Trading on exchanges without a middleman, 30 days", U, "defi"), ("chains", "series.fee", "defi_fees_30d", "Fees of all crypto apps, 30 days", U, "defi"), ("chains", "series.oi", "defi_open_interest", "Open bets on chain", U, "defi"),
     ("cycle", "hist.bottom", "cycle_bottom_share", "Share of 24 bottom signals that are on", P, "cycle"), ("cycle", "hist.top", "cycle_top_share", "Share of 19 top signals that are on", P, "cycle")]


def g(o, path):
    for k in path.split("."):
        o = o.get(k) if isinstance(o, dict) else None
    return o


def build(D, credit, now):
    """{series: [...]}: every line the documents hold today; a line gone missing is left out, never made up"""
    out = []

    def add(i, name, unit, cat, s):
        if not isinstance(s, dict) or not s.get("d"):
            return
        obs = [[d, v] for d, v in zip(s["d"], s["v"]) if v is not None]
        if len(obs) >= 30:
            out.append({"id": i, "name": name, "unit": unit, "freq": "D", "cat": cat, "cat_name": CATS[cat], "obs": obs})
    for doc, path, i, name, unit, cat in L:
        add(i, name, unit, cat, g(D.get(doc) or {}, path))
    for k, s in ((D.get("chains") or {}).get("share") or {}).items():
        add("tvl_share_" + "".join(c if c.isalnum() else "_" for c in k.lower()), "%s: share of all money in DeFi" % k, P, "defi", s)
    nt = D.get("network") or {}
    for k, s in (nt.get("share") or {}).items():
        add("pool_share_" + k, "%s: share of Bitcoin blocks, 30 days" % (nt.get("names") or {}).get(k, k), P, "net", s)
    keep = (D.get("whales") or {}).get("keep") or {}
    ds = sorted(keep)
    for n, (i, name) in enumerate((("traders_all_long", "Big traders: share of bets on a rise"), ("traders_best_long", "Best earning traders: share of bets on a rise"), ("traders_best_btc_long", "Best earning traders, Bitcoin: share on a rise"))):
        add(i, name, P, "bets", {"d": ds, "v": [keep[d][n] for d in ds]})
    return {"provider": "cryptodesk", "source": credit, "generated_at": now, "series": out}
