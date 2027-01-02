"""The markets beside US stocks and funds: stock indexes abroad, commodities, currencies, bonds' own funds are in the funds list already, and
coins (pure).  They have closes only, so a breakout is judged on its move alone and the page says so; coins have dollars traded."""
import datetime as dt

import numpy as np

import kb_core as K

FX = {"DX-Y.NYB": "US dollar index (DXY)", "EURUSD": "Euro", "GBPUSD": "British pound", "AUDUSD": "Australian dollar", "NZDUSD": "New Zealand dollar", "USDJPY": "Japanese yen", "USDCHF": "Swiss franc",
      "USDCAD": "Canadian dollar", "USDCNY": "Chinese yuan", "USDBRL": "Brazilian real", "USDMXN": "Mexican peso", "USDINR": "Indian rupee", "USDKRW": "Korean won", "USDTRY": "Turkish lira",
      "USDZAR": "South African rand", "USDNOK": "Norwegian krone", "USDSEK": "Swedish krona", "USDDKK": "Danish krone", "USDPLN": "Polish zloty", "USDHUF": "Hungarian forint", "USDCZK": "Czech koruna",
      "USDSGD": "Singapore dollar", "USDTWD": "Taiwan dollar", "USDTHB": "Thai baht", "USDIDR": "Indonesian rupiah", "USDMYR": "Malaysian ringgit", "USDPHP": "Philippine peso", "USDCLP": "Chilean peso",
      "USDCOP": "Colombian peso", "USDILS": "Israeli shekel"}


def monthly(series, start="1985-01"):
    """{key: ([(day, close, dollars or None)])} -> a dense bank like kb_core.dense, months side by side"""
    last = max(r[-1][0] for r in series.values())
    y, m, months = int(start[:4]), int(start[5:]), []
    while "%d-%02d" % (y, m) <= last[:7]:
        months.append("%d-%02d" % (y, m))
        y, m = (y, m + 1) if m < 12 else (y + 1, 1)
    ix, names = {k: i for i, k in enumerate(months)}, list(series)
    D = {"names": np.array(names), "months": months}
    for k in K.COLS:
        D[k] = np.full((len(names), len(months)), np.nan, np.float32)
    for i, n in enumerate(names):
        prev, near = None, []
        for d, c, usd in series[n]:
            j = ix.get(d[:7])
            if j is None or not c or c <= 0:
                continue
            if not np.isfinite(D["c"][i, j]):
                D["o"][i, j] = D["h"][i, j] = D["l"][i, j] = D["ao"][i, j] = c
                for k in "v d n z b".split():
                    D[k][i, j] = 0
                D["x"][i, j] = 1
            near = (near + [c])[-5:]
            D["h"][i, j], D["l"][i, j], D["c"][i, j], D["a"][i, j] = max(D["h"][i, j], c), min(D["l"][i, j], c), c, c
            D["n"][i, j] += 1
            D["v"][i, j] += (usd or 0) / c
            D["d"][i, j] += usd or 0
            D["z"][i, j] += 1
            D["x"][i, j] = max(D["x"][i, j], c / prev if prev else 1)
            D["w"][i, j] = max(near) / min(near) - 1 if len(near) == 5 else .1
            prev = c
    return D


def weeks(rows, last=260):
    """days -> the last close of each finished week"""
    out = {}
    for d, c, *_ in rows[-last * 7:]:
        out[(dt.date.fromisoformat(d).toordinal() - 1) // 7] = (d, c)
    v = [out[k] for k in sorted(out)]
    return v[:-1] if v and dt.date.fromisoformat(v[-1][0]).weekday() < 4 else v


def coins(bank, skip):
    """crypto-lab-bank's Binance days ({coin: {s: first day, c: closes, v: thousands of dollars}}) -> series"""
    d0, out = dt.date.fromisoformat(bank["d0"]), {}
    day = [(d0 + dt.timedelta(i)).isoformat() for i in range(6000)]
    for k, x in bank["coins"].items():
        if skip(k, x) or day[x["s"] + len(x["c"]) - 1] < bank["last"]:
            continue
        out[k.split("#")[0]] = [(day[x["s"] + i], c, v * 1000) for i, (c, v) in enumerate(zip(x["c"], x["v"]))]
    return out
