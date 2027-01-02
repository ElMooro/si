"""The feed's own charts: prices and figures that anybody may be shown, fetched here from the sources themselves, without
any key and without touching the rest of the system. One round a day; what is stored is kept and only added to."""
import csv
import gzip
import io
import json
import time
import urllib.request
from datetime import date, datetime, timezone

CM, UST, BLS, FED = "Coin Metrics community data (CC BY-NC 4.0)", "U.S. Treasury", "U.S. Bureau of Labor Statistics", "Federal Reserve Bank of New York"
COINS = [("btc", "Bitcoin"), ("eth", "Ether"), ("xrp", "XRP"), ("doge", "Dogecoin"), ("ada", "Cardano"), ("ltc", "Litecoin"), ("bch", "Bitcoin Cash"), ("link", "Chainlink"), ("xlm", "Stellar"), ("etc", "Ethereum Classic")]
YIELDS = [("us3m", "US 3-month yield", "3 Mo"), ("us2y", "US 2-year yield", "2 Yr"), ("us5y", "US 5-year yield", "5 Yr"), ("us10y", "US 10-year yield", "10 Yr"), ("us30y", "US 30-year yield", "30 Yr")]
LABOR = [("cpi", "US consumer prices (index)", "CUSR0000SA0"), ("corecpi", "US consumer prices without food and energy (index)", "CUSR0000SA0L1E"), ("jobless", "US unemployment rate", "LNS14000000"),
         ("payrolls", "US jobs on payrolls (thousands)", "CES0000000001"), ("wages", "US average hourly pay (dollars)", "CES0500000003"), ("inwork", "US people working or looking (%)", "LNS11300000")]
RATES = [("fedfunds", "US overnight fed funds rate", "unsecured/effr", "2000-07-03"), ("sofr", "US overnight repo rate (SOFR)", "secured/sofr", "2018-04-02")]


def get(url, data=None):
    q = urllib.request.Request(url, data=data, headers={"User-Agent": "Mozilla/5.0 (compatible; chart feed)", "Accept": "*/*", **({"Content-Type": "application/json"} if data else {})})
    return urllib.request.urlopen(q, timeout=25).read()


def coin(asset, since, fetch=get):
    u = f"https://community-api.coinmetrics.io/v4/timeseries/asset-metrics?assets={asset}&metrics=PriceUSD&frequency=1d&page_size=10000&start_time={since}"
    return [[r["time"][:10], float(r["PriceUSD"])] for r in json.loads(fetch(u))["data"] if r.get("PriceUSD")]


def treasury(year, fetch=get):
    """-> {column: [[date, value]]} for one year"""
    u = f"https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/{year}/all?type=daily_treasury_yield_curve&field_tdr_date_value={year}&page&_format=csv"
    out = {}
    for r in csv.DictReader(io.StringIO(fetch(u).decode("utf-8-sig"))):
        d = datetime.strptime(r["Date"], "%m/%d/%Y").strftime("%Y-%m-%d")
        for k, v in r.items():
            try:
                out.setdefault(k.strip(), []).append([d, float(v)])
            except (TypeError, ValueError):
                pass
    return {k: sorted(v) for k, v in out.items()}


def labor(ids, y0, y1, fetch=get):
    j = json.loads(fetch("https://api.bls.gov/publicAPI/v1/timeseries/data/", json.dumps({"seriesid": ids, "startyear": str(y0), "endyear": str(y1)}).encode()))
    if j.get("status") != "REQUEST_SUCCEEDED":
        raise ValueError("BLS: " + "; ".join(j.get("message") or [])[:160])
    out = {}
    for s in j["Results"]["series"]:
        rows = [[f"{p['year']}-{p['period'][1:]}-01", float(p["value"])] for p in s["data"] if p["period"][0] == "M" and p["period"] != "M13" and p["value"].replace(".", "", 1).replace("-", "", 1).isdigit()]
        out[s["seriesID"]] = sorted(rows)
    return out


def rate(path, since, today, fetch=get):
    j = json.loads(fetch(f"https://markets.newyorkfed.org/api/rates/{path}/search.json?startDate={since}&endDate={today}"))
    return sorted([r["effectiveDate"], float(r["percentRate"])] for r in j["refRates"] if r.get("percentRate") is not None)


def refresh(db, fetch=get, today=None, log=print, secs=240):
    """One round. A source that does not answer keeps yesterday's figures and is named in the result."""
    today, end, had, bad, new = today or date.today(), time.time() + secs, {}, [], {}
    ids = [i for i, *_ in COINS + YIELDS + LABOR + RATES] + ["curve"]
    for i in ids:
        it = db.get("OPEN", i)
        had[i] = json.loads(gzip.decompress(it["data"])) if it else []

    stood = dict(had)

    def add(i, rows):
        d = {a: b for a, b in had[i]}
        d.update({a: b for a, b in rows})
        new[i] = [[a, d[a]] for a in sorted(d)]

    def tried(what, f):
        try:
            f()
        except Exception as e:
            bad.append(what)
            log(f"{what}: {type(e).__name__} {str(e)[:140]}")

    for i, _ in COINS:
        tried(i, lambda: add(i, coin(i, had[i][-8][0] if len(had[i]) > 8 else "2010-07-01", fetch)))

    def yields():
        y = int(had["us10y"][-1][0][:4]) if had["us10y"] else 1990
        got = {i: [] for i, *_ in YIELDS}
        while y <= today.year and time.time() < end:
            t = treasury(y, fetch)
            for i, _, col in YIELDS:
                got[i] += t.get(col, [])
            y += 1
        for i in got:
            add(i, got[i])
    tried("treasury", yields)

    def bls():
        y = int(had["jobless"][-1][0][:4]) - 1 if had["jobless"] else 1980
        while y <= today.year:
            t = labor([c for *_, c in LABOR], y, min(y + 9, today.year), fetch)
            for i, _, c in LABOR:
                had[i] = new.get(i, had[i])
                add(i, t.get(c, []))
            y += 10
    tried("bls", bls)
    for i, _, path, first in RATES:
        tried(i, lambda: add(i, rate(path, had[i][-8][0] if len(had[i]) > 8 else first, today.isoformat(), fetch)))

    if new.get("us10y") and new.get("us2y"):
        two = dict(new["us2y"])
        new["curve"] = [[d, round(v - two[d], 3)] for d, v in new["us10y"] if d in two]
    about = {**{i: (n, "Coins", CM) for i, n in COINS}, **{i: (n, "Interest rates", UST) for i, n, _ in YIELDS}, "curve": ("US 10-year minus 2-year yield", "Interest rates", UST),
             **{i: (n, "US economy", BLS) for i, n, _ in LABOR}, **{i: (n, "Interest rates", FED) for i, n, *_ in RATES}}
    n = 0
    for i, rows in new.items():
        if len(rows) < 30:
            continue
        name, group, src = about[i]
        head = {"s": i, "name": name, "group": group, "src": src, "last": rows[-1][0]}
        if rows != stood.get(i):
            db.write([("put", {"k": "OPEN", **head, "data": gzip.compress(json.dumps(rows, separators=(",", ":")).encode(), 9, mtime=0)})])
            n += 1
        db.write([("put", {"k": "OPENLIST", **head})])
    return {"charts": sum(1 for r in new.values() if len(r) >= 30), "written": n, "no_answer": bad, "at": datetime.now(timezone.utc).isoformat()[:19]}
