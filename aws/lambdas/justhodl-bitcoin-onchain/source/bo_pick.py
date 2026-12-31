"""bo_pick 1.0.0 - which of Bitview's 35,000 daily Bitcoin series the bank keeps, and their plain names (pure).

Left out: running totals, the dollar twin of every coin figure, minimum / maximum / percentile versions, script types, transaction oddities, single blocks'
insides, and every window but a day, a week, a month and a year. Kept: everything Glassnode, CryptoQuant and Bitcoin Magazine Pro show about holders, coin ages, profit
and loss, cost, addresses by size, miners, pools, fees and the price models."""
import re

DROP_ROOT = {"mappings", "inputs", "outputs", "op_return", "entry", "bedrock", "coinflow"}
ONLY = {   # a root of which only these are kept
    "blocks": r"^(block_count_sum_24h|block_interval_avg_1w|difficulty|difficulty_adjustment|block_size_avg_24h|block_fullness_avg_1w|days_to_halving|empty_block_count_sum_1m)$",
    "transactions": r"^(tx_count(_sum_24h)?|transfer_volume_sum_24h(_usd)?|payment_count_sum_24h|txs_per_second_24h|inscription_tx_count_sum_24h)$",
    "pools": r"^pool_.+_block_share_1m$",
    "utxos": r"^(utxo_amount_gini)$",
    "rarity_meter": r"^(awake|mobile)_(pendulum|compass)_(index|mood)$",
    "price": r"^price_close$",
}
DROP = re.compile(r"_cumulative|exposed_|reused_|respent_|hidden_|_regret|_density|coinblocks|_opret|nonzero_|bip54|locktime|unclaimed|_usd_|utxo_count|market_cap_in_|value_(created|destroyed)|spent_|_aged_out|coindays_(created|consumed)|"
                  r"^(class|vintage|epoch|halving|year)_|halving_epoch|^p2|^op_return|quantum|_delta_(24h|1w|2w|3m|6m)|_(avg|min|max|median)_(24h|1w|1m|1y)(_usd)?$|_p\d+(_|$)|cost_basis_by_(coin|dollar)_(p\d|avg_ratio)|_percent$|transfer_volume_in_|gross_|_realized_cap$|_at_extreme")
WINDOW = re.compile(r"_(1h|24h|1d|3d|1w|8d|2w|1m|2m|3m|6m|1y|2y|3y|4y|5y|6y|8y|10y|13d|21d|30d|34d|50d|55d|89d|100d|111d|144d|200d|350d|200w|100w|50w)(?=_|$)")
KEEP_WIN = {"24h", "1w", "1m", "1y"}
FREE_WIN = re.compile(r"^(price_|received_unspent|mayer|hashrate)")
USD_OK = re.compile(r"^(fees_sum_24h_usd|coinbase_sum_24h_usd|transfer_volume_sum_24h_usd|tx_fee_avg_24h_usd|velocity_usd|subsidy_sum_24h_usd|patoshi_supply_usd)$")
AGES = re.compile(r"^age_(over|under|up_to)_?[0-9a-z]+_")
AGE_KEEP = re.compile(r"_(supply|supply_share|capital_share|realized_price|supply_in_profit|supply_in_loss|net_realized_pnl_sum_24h|cost_basis_by_coin_avg)$")
BAL_KEEP = re.compile(r"_(address_count|supply|supply_share|capital_share|supply_delta_1m|address_count_delta_1m)$")
CAT = {"holders": ("holders", "Holders: profit, loss and cost"), "age": ("age", "Coins by age"), "addresses": ("addresses", "Addresses"), "mining": ("mining", "Miners and fees"), "pools": ("pools", "Mining pools"), "market": ("models", "Price models"),
       "cointime": ("cointime", "Coin time models"), "supply": ("supply", "Supply"), "profitability": ("profit", "Coins by gain or loss"), "blocks": ("network", "Network"), "transactions": ("network", "Network"), "price": ("models", "Price models")}
WORD = [(r"\bsth\b", "Short-term holders"), (r"\blth\b", "Long-term holders"), (r"\bsopr\b", "SOPR"), (r"\bmvrv z\b", "MVRV Z-score"), (r"\bmvrv\b", "MVRV"), (r"\bnupl\b", "NUPL"), (r"\bpnl\b", "profit less loss"), (r"\bbtc\b", "BTC"), (r"\bnvt\b", "NVT"), (r"\bath\b", "all-time high"),
        (r"\bsma\b", "simple average"), (r"\bema\b", "exponential average"), (r"\busd\b", "in dollars"), (r"\bcvdd\b", "CVDD"), (r"\baviv\b", "AVIV"), (r"\brhodl\b", "RHODL"), (r"\bcoindays\b", "coin days"), (r"\bvocdd\b", "VOCDD"), (r"\btx\b", "transaction"), (r"\btxs\b", "transactions")]
WIN = {"24h": "1 day", "1w": "7 days", "1m": "30 days", "1y": "1 year"}


def keep(name, root):
    if root in DROP_ROOT:
        return False
    if root in ONLY:
        return bool(re.search(ONLY[root], name))
    if USD_OK.match(name):
        return True
    if re.match(r"^price_(ema|sma|return|max|min)_(?!200)", name) or re.match(r"^age_(under|over)_[46]m_", name) or re.match(r"^balance_.*_sats_.*_delta", name):
        return False
    if DROP.search(name) or (name.endswith("_usd") and not USD_OK.match(name)):
        return False
    w = WINDOW.findall(re.sub(r"^(age_[0-9a-z]+_to_[0-9a-z]+_|age_(over|under|up_to)_[0-9a-z]+_|received_unspent_after_[0-9a-z]+_)", "", name))
    if w and not FREE_WIN.match(name) and not all(x in KEEP_WIN for x in w):
        return False
    if name.startswith("age_"):
        return bool(AGE_KEEP.search(name))
    if name.startswith("balance_"):
        return bool(BAL_KEEP.search(name))
    if root == "profitability":
        return name.endswith("_supply_share") and not name.startswith("sth_")
    if root == "cointime":
        return not re.match(r"^(age_|sth_|lth_)", name)
    return root in CAT


def label(name):
    s = name
    m = re.match(r"^age_([0-9a-z]+)_to_([0-9a-z]+)_(.*)$", s)
    pre = ""
    if m:
        pre, s = "Coins held %s to %s: " % (m[1], m[2]), m[3]
    m = re.match(r"^age_(over|under)_([0-9a-z]+)_(.*)$", s)
    if m:
        pre, s = "Coins held %s %s: " % (m[1], m[2]), m[3]
    m = re.match(r"^balance_(.+?_btc|.+?_sats)_(.*)$", s)
    if m:
        pre, s = "Addresses with %s: " % m[1].replace("_", " ").replace("btc", "BTC").replace("1k", "1,000").replace("10k", "10,000").replace("100k", "100,000"), m[2]
    m = re.match(r"^pool_(.+)_block_share_1m$", s)
    if m:
        return "Mining pool %s: share of blocks, 30 days" % m[1]
    m = re.match(r"^(sth|lth)_(.*)$", s)
    if m:
        pre, s = {"sth": "Short-term holders: ", "lth": "Long-term holders: "}[m[1]], m[2]
    if s.endswith("_supply_share") and re.match(r"^(loss|profit)_", s):
        pre, s = "Share of coins at a %s" % s.replace("_supply_share", "").replace("_", " ").replace("percent", "%").replace(" %", "%"), ""
    t = re.sub(r"_(24h|1w|1m|1y)(?=$|_usd$)", lambda q: ", " + WIN[q[1]], s) if not FREE_WIN.match(s) else s
    t = t.replace("_sum,", ",").replace("_", " ").strip()
    for a, b in WORD:
        t = re.sub(a, b, t)
    t = (pre + t).strip()
    return t[:1].upper() + t[1:]


def unit(kind, name):
    k = (kind or "").lower()
    if k in ("dollars", "cents", "price") or name.endswith("_usd"):
        return "USD"
    if k in ("percent", "percentage") or name.endswith("_share"):
        return "Percent"
    if k in ("bitcoin", "sats", "satoshis"):
        return "BTC"
    return {"multiple": "Multiple", "ratio": "Ratio"}.get(k, "")


def walk(t, out, at=()):
    """every daily numeric series of the tree: (name, root, type)"""
    if isinstance(t, dict):
        if isinstance(t.get("name"), str) and isinstance(t.get("indexes"), list):
            if "day1" in t["indexes"] and t.get("type") not in ("string", "boolean", "object", "array"):
                out.append((t["name"], at[0] if at else "", t.get("kind")))
            return
        for k, v in t.items():
            walk(v, out, at + (k,))


def choose(tree):
    got = []
    walk(tree, got)
    seen, out = set(), []
    for n, root, kind in got:
        if n not in seen and keep(n, root):
            seen.add(n)
            c = CAT.get(root) or ("other", "Other")
            out.append({"id": n, "name": label(n), "unit": unit(kind, n), "cat": c[0], "cat_name": c[1]})
    return out
