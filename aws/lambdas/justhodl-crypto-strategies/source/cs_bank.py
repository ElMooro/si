"""cs_bank 1.0.0 - every coin Binance ever listed against the dollar, the dead ones included, one close and dollar volume a day.

Built once from Binance's public archive (data.binance.vision, monthly files of daily bars per pair since Aug 2017; pairs that were taken
off the exchange stay in it), then topped up daily from its public market-data address. A picking rule tested only on today's coins meets
only the winners; this bank is what makes the coin tests honest. Private bank, personal use; the site shows only results of tests.

Document: {"d0": "2017-08-17", "last": "...", "coins": {"BTC": {"s": first day's index, "c": [closes], "v": [dollar volume, thousands]}}}
A coin that stopped for 2 days or more and came back at a price more than 3 times higher or lower (Luna's second coin, a 1,000-for-1
exchange of coins) is cut in two: "LUNA" ends, "LUNA#2" starts. Days without a bar inside a run repeat the last close with no volume."""
import csv
import io
import json
import re
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

UA = "Mozilla/5.0 (JustHodl research)"
LIST = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
FILES = "https://data.binance.vision/"
LIVE = "https://data-api.binance.vision/api/v3/"
D0 = date(2017, 8, 17)
# not coins to pick: dollars and other money, gold, wrapped or staked copies of a coin already in the list
MONEY = set("""USDC BUSD TUSD USDP PAX USDS USDSB DAI FDUSD UST USTC USDE SUSD USD1 USDD GUSD PYUSD XUSD RLUSD EURI AEUR EUR GBP AUD BRL TRY RUB UAH NGN ZAR IDRT BIDR BKRW BVND
VAI DAI PAXG XAUT WBTC WBETH BETH BNSOL STETH WSTETH CBBTC BTCB WETH BFUSD U USDQ EURT MXN ARS COP CZK JPY PLN RON KRW USDX LDUSDT""".split())
LEV = re.compile(r"(UP|DOWN|BULL|BEAR)$")
LEV_OK = {"JUP", "SYRUP", "PUMP", "SUP", "UP"}
COIN_B = {"BNB", "ARB", "SHIB", "CKB", "BTTB", "ONDOB", "GMB"}   # Binance names a tokenised share <ticker>B since late 2026: those are stocks, not coins
B_FROM = date(2026, 9, 1)


def get(url, tries=4, timeout=60):
    err = None
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            err = e
            if getattr(e, "code", 0) == 404:
                break
    raise err


def listing(prefix, delim="/"):
    """names under a prefix of the archive: (folders, files)"""
    dirs, files, marker = [], [], ""
    while True:
        t = get("%s?delimiter=%s&prefix=%s&marker=%s" % (LIST, delim, prefix, marker)).decode()
        d = re.findall(r"<CommonPrefixes><Prefix>([^<]+)</Prefix>", t)
        f = re.findall(r"<Key>([^<]+)</Key>", t)
        dirs += d
        files += f
        if "<IsTruncated>true" not in t:
            return dirs, files
        m = re.search(r"<NextMarker>([^<]+)</NextMarker>", t)
        marker = m.group(1) if m else (d + f)[-1]


def is_coin(base):
    if not base or base in MONEY or not base.isascii():
        return False
    return base in LEV_OK or not LEV.search(base)


def is_share(name, start):
    """a tokenised share (AMDB, SNDKB): ends in B and was listed after Binance began listing them"""
    b = name.split("#")[0]
    return b.endswith("B") and len(b) >= 3 and b not in COIN_B and D0 + timedelta(start) >= B_FROM


def rows_of(raw):
    """[(day, close, dollar volume)] of one archive zip of daily bars"""
    out = []
    z = zipfile.ZipFile(io.BytesIO(raw))
    for r in csv.reader(io.TextIOWrapper(z.open(z.namelist()[0]))):
        if not r or not r[0].isdigit():
            continue
        t = int(r[0])
        out.append((day_of(t), float(r[4]), float(r[7])))
    return out


def day_of(t):
    return datetime.fromtimestamp(t / (1e6 if t > 1e14 else 1e3), timezone.utc).date()


def runs(rows):
    """[(first day, closes, volumes)]: a break of 2 days or more with a jump of over 3 times starts a new coin; other gaps are filled"""
    out, cur, last = [], None, None
    for d, c, v in sorted(set(rows)):
        if c <= 0:
            continue
        if last and d <= last:
            continue
        if cur is None:
            cur = [d, [], []]
        elif (d - last).days > 2 and (c > 3 * cur[1][-1] or c < cur[1][-1] / 3):
            out.append(tuple(cur))
            cur = [d, [], []]
        elif (d - last).days > 1:
            if (d - last).days > 45:
                out.append(tuple(cur))
                cur = [d, [], []]
            else:
                for _ in range((d - last).days - 1):
                    cur[1].append(cur[1][-1])
                    cur[2].append(0)
        cur[1].append(c)
        cur[2].append(round(v / 1000, 1))
        last = d
    if cur:
        out.append(tuple(cur))
    return out


def pack(rows_by_coin, last=None):
    coins = {}
    for b, rows in rows_by_coin.items():
        for i, (d, c, v) in enumerate(runs(rows)):
            coins[b if i == 0 else "%s#%d" % (b, i + 1)] = {"s": (d - D0).days, "c": c, "v": v}
    ends = [x["s"] + len(x["c"]) - 1 for x in coins.values()]
    return {"d0": D0.isoformat(), "last": last or (D0 + timedelta(max(ends))).isoformat(), "coins": coins}


def build(log=print, workers=48):
    dirs, _ = listing("data/spot/monthly/klines/")
    pairs = [d.rstrip("/").split("/")[-1] for d in dirs]
    bases = [p[:-4] for p in pairs if p.endswith("USDT") and is_coin(p[:-4])]
    log("pairs %d, coins against the dollar %d" % (len(pairs), len(bases)))

    def files(b):
        m = [f for f in listing("data/spot/monthly/klines/%sUSDT/1d/" % b)[1] if f.endswith(".zip")]
        months = {f[-11:-4] for f in m}
        d = [f for f in listing("data/spot/daily/klines/%sUSDT/1d/" % b)[1] if f.endswith(".zip") and f[-14:-7] not in months]
        return b, m + d
    with ThreadPoolExecutor(workers) as ex:
        lists = list(ex.map(files, bases))
    todo = [(b, f) for b, fs in lists for f in fs]
    log("files %d" % len(todo))
    rows, bad = {}, 0

    def one(bf):
        try:
            return bf[0], rows_of(get(FILES + bf[1]))
        except Exception:  # noqa: BLE001
            return bf[0], None
    with ThreadPoolExecutor(workers) as ex:
        for b, r in ex.map(one, todo):
            if r is None:
                bad += 1
            else:
                rows.setdefault(b, []).extend(r)
    log("read, %d files failed" % bad)
    return pack(rows)


def live_pairs():
    """today's dollar pairs with their last day's dollar volume"""
    out = {}
    for t in json.loads(get(LIVE + "ticker/24hr")):
        s = t["symbol"]
        if s.endswith("USDT") and is_coin(s[:-4]) and float(t.get("quoteVolume") or 0) > 0:
            out[s[:-4]] = float(t["quoteVolume"])
    return out


def top_up(bank, today, workers=12, log=print):
    """adds the finished days after bank["last"] for every pair that still trades; new pairs start on their first bar"""
    last = date.fromisoformat(bank["last"])
    need = (today - last).days
    if need <= 1:
        return bank, 0
    coins = bank["coins"]
    newest = {}
    for k in coins:
        b, _, n = k.partition("#")
        newest[b] = max(newest.get(b, 1), int(n or 1))
    pairs = live_pairs()

    def one(b):
        try:
            lim = min(1000, need + 3)
            return b, [(day_of(r[0]), float(r[4]), float(r[7])) for r in json.loads(get(LIVE + "klines?symbol=%sUSDT&interval=1d&limit=%d" % (b, lim)))]
        except Exception:  # noqa: BLE001
            return b, None
    n = 0
    with ThreadPoolExecutor(workers) as ex:
        for b, rows in ex.map(one, sorted(pairs)):
            if rows is None:
                continue
            rows = [r for r in rows if r[0] < today]
            k = b if newest.get(b, 1) == 1 else "%s#%d" % (b, newest[b])
            x = coins.get(k)
            if x is None:
                rs = runs(rows)
                if rs:
                    d, c, v = rs[-1]
                    coins[b] = {"s": (d - D0).days, "c": c, "v": v}
                    n += 1
                continue
            end = D0 + timedelta(x["s"] + len(x["c"]) - 1)
            fresh = [r for r in rows if r[0] > end]
            if not fresh:
                continue
            rs = runs([(end, x["c"][-1], x["v"][-1] * 1000)] + fresh)
            x["c"] += rs[0][1][1:]
            x["v"] += rs[0][2][1:]
            for i, (d, c, v) in enumerate(rs[1:]):
                coins["%s#%d" % (b, newest.get(b, 1) + 1 + i)] = {"s": (d - D0).days, "c": c, "v": v}
            n += 1
    if n < 100:
        raise RuntimeError("only %d pairs answered" % n)
    bank["last"] = (today - timedelta(1)).isoformat()
    log("topped up %d pairs to %s" % (n, bank["last"]))
    return bank, n
