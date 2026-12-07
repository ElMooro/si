"""justhodl-taiwan-moea — Taiwan MOEA forward-momentum leads.

Taiwan is the global tech supply chain's chokepoint, and its Ministry of Economic
Affairs (MOEA) publishes two of the most forward-looking hard-data series on the
planet — FREE, machine-readable CSV, no key, under Taiwan's Government Open Data
License:

  1. EXPORT ORDERS (外銷訂單) — booked orders, which lead actual shipments (and
     therefore global tech demand) by ~1-3 months. The grand-total series (region
     code 00) runs monthly back to 1984, in US$ millions.
  2. ELECTRONIC-COMPONENTS PRODUCTION (電子零組件業 生產價值) — Taiwan's semiconductor
     production value, monthly back to 1982. Taiwan is THE global chip hub, so this
     is arguably the best real semiconductor-cycle bellwether that exists. The same
     file carries inventory value (存貨價值) — a scarcity/glut tell.

Neither is on FRED (Taiwan is not an OECD member), so this is genuine white-space:
the forward tech-demand + chip-cycle leads the platform could not otherwise see.

OUTPUT  data/taiwan-moea.json      SCHEDULE  daily 06:03 UTC (MOEA updates monthly)
Real MOEA open data — not investment advice.

1.1.0 (2026-12-07) — TWO DOORS. The ministry's own host began answering this engine with a block page
(HTTP 403 from its site shield, to any client string, every run since at least 2026-11-25): both blocks of
the document were errors and four readers stood empty. Each file is now asked at the ministry first and,
when it refuses, at the government open-data platform's own copy of the same file (data.gov.tw datasets
101580 and 146531, same licence). The platform's copy can trail the ministry by some months, so every
series says which door it came through, how many months it is behind, and is marked stale past three. A
block page is never read as data, and a block that fails keeps the last good figures, marked as carried.
"""
import hashlib
import json
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import boto3

S3 = boto3.client("s3", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/taiwan-moea.json"
BASE = "https://service.moea.gov.tw/EE520/opendata/"

VERSION = "1.1.0"
CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"     # what this engine is, to every host it asks
PLATFORM = "https://quality.data.gov.tw/dq_download_csv.php?nid=%s&md5_url=%s"
STALE_MONTHS = 3            # a series normally trails by one or two months; further behind than this is stale
DOORS = ("ministry", "open-data platform copy")

# dataset filenames on the MOEA open-data endpoint, and the open-data platform's number for each dataset
F_EXPORT_ORDERS = "經濟部統計處_外銷訂單_按地區分.csv"
F_IP_ELECTRONICS = "經濟部統計處_工業生產_電子零組件業.csv"
DATASET = {F_EXPORT_ORDERS: "101580", F_IP_ELECTRONICS: "146531"}
USED = {}                   # file -> {"door", "refused"}: which door answered this run, and what the others said


def doors(fname):
    """[(door, address)]: the ministry's own file, then the open-data platform's copy of that same file (the
    platform names a file's copy by the md5 of the ministry's address, as it lists it)."""
    home = BASE + fname
    p = urllib.parse.urlsplit(home)
    asked = urllib.parse.urlunsplit((p.scheme, p.netloc, urllib.parse.quote(p.path), p.query, p.fragment))
    return [(DOORS[0], asked), (DOORS[1], PLATFORM % (DATASET[fname], hashlib.md5(home.encode("utf-8")).hexdigest()))]


def _text(raw):
    for enc in ("utf-8-sig", "utf-8", "big5", "cp950"):
        try:
            return raw.decode(enc)
        except Exception:
            pass
    return raw.decode("utf-8", "ignore")


def _is_table(txt):
    """A statistics file, not a page: its first line is the header the ministry writes."""
    head = txt.lstrip()[:400]
    return bool(head) and not head.startswith("<") and "統計項目" in head.splitlines()[0] and txt.count("\n") >= 1


def fetch_csv(fname, timeout=45, opener=None):
    """One file, from the first door that hands over a table. A refusal or a page is not data: the next door is asked."""
    opener = opener or urllib.request.urlopen
    refused = []
    for door, url in doors(fname):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": CLIENT, "Accept": "*/*"})
            with opener(req, timeout=timeout) as r:
                txt = _text(r.read())
            if not _is_table(txt):
                raise ValueError("a page, not the file")
            USED[fname] = {"door": door, "refused": refused}
            return txt
        except Exception as e:  # noqa: BLE001 - the next door is asked
            refused.append("%s: %s" % (door, str(e)[:80]))
    USED[fname] = {"door": None, "refused": refused}
    raise RuntimeError("; ".join(refused))


def months_behind(latest_iso, now=None):
    """Whole months from a series' latest month to this month."""
    now = now or datetime.now(timezone.utc)
    try:
        y, m = (int(x) for x in str(latest_iso)[:7].split("-"))
    except Exception:
        return None
    return (now.year - y) * 12 + (now.month - m)


def provenance(block, fname, now=None):
    """Which door a series came through and how far behind it is, written into the block."""
    used = USED.get(fname) or {}
    block["door"] = used.get("door")
    if used.get("refused"):
        block["doors_refused"] = used["refused"]
    behind = months_behind(block.get("latest_period"), now)
    block["months_behind"] = behind
    block["stale"] = bool(behind is not None and behind > STALE_MONTHS)
    return block


def carried(previous, key, error, sub=None):
    """The last good block for `key`, marked as carried from the run that made it, when this run could not read the
    file. None when there is nothing good to carry."""
    was = (previous or {}).get(key)
    good = (was or {}).get(sub) if sub else was
    if not isinstance(good, dict) or good.get("latest_period") is None:
        return None
    out = dict(was)
    out["carried"] = True
    out["carried_from"] = was.get("carried_from") or (previous or {}).get("generated_at")
    out["error_now"] = error
    return out


def _rows(txt):
    out = []
    for ln in txt.splitlines():
        # simple CSV — fields have no embedded commas in these files
        parts = ln.split(",")
        out.append([c.strip() for c in parts])
    return out


def roc_to_iso(period):
    """ROC date 'YYYMM' (Minguo year = Gregorian - 1911) -> 'YYYY-MM'."""
    period = str(period).strip()
    if len(period) < 4 or not period.isdigit():
        return None
    year = int(period[:-2]) + 1911
    month = int(period[-2:])
    if not (1 <= month <= 12):
        return None
    return "%04d-%02d" % (year, month)


def series_yoy(pairs):
    """pairs = [(iso, value)] -> dict of latest value + YoY + 3m-avg YoY + z + history."""
    pairs = sorted((p for p in pairs if p[0] and p[1] is not None))
    if len(pairs) < 14:
        return {"error": "insufficient history", "n": len(pairs)}
    by = dict(pairs)
    isos = [p[0] for p in pairs]
    latest_iso, latest_v = pairs[-1]

    def yoy_at(i):
        cur = pairs[i][1]
        y, m = pairs[i][0].split("-")
        prior_iso = "%04d-%s" % (int(y) - 1, m)
        pv = by.get(prior_iso)
        return (cur / pv - 1.0) * 100 if pv else None

    yoy = yoy_at(len(pairs) - 1)
    # 3-month-average YoY (smooths the volatile monthly print)
    yoys3 = [yoy_at(i) for i in range(len(pairs) - 3, len(pairs))]
    yoys3 = [x for x in yoys3 if x is not None]
    yoy_3mma = round(sum(yoys3) / len(yoys3), 2) if yoys3 else None
    # z-score of the YoY over the trailing ~5y
    hist_yoy = [yoy_at(i) for i in range(max(0, len(pairs) - 60), len(pairs))]
    hist_yoy = [x for x in hist_yoy if x is not None]
    z = None
    if len(hist_yoy) >= 12 and yoy is not None:
        mu = sum(hist_yoy) / len(hist_yoy)
        sd = (sum((x - mu) ** 2 for x in hist_yoy) / (len(hist_yoy) - 1)) ** 0.5
        z = round((yoy - mu) / sd, 2) if sd > 0 else None
    return {
        "latest_period": latest_iso, "latest_value": round(latest_v, 2),
        "yoy_pct": round(yoy, 2) if yoy is not None else None,
        "yoy_3mma_pct": yoy_3mma, "yoy_z_5y": z,
        "history": [{"p": p, "v": round(v, 2)} for p, v in pairs[-60:]],
        "n": len(pairs),
    }


def build_export_orders():
    rows = _rows(fetch_csv(F_EXPORT_ORDERS))
    # header: 統計項目,地區代碼,地區別,資料期(民國年),統計值(金額),計量單位
    pairs, unit = [], None
    for r in rows[1:]:
        if len(r) < 6:
            continue
        item, region_code, period, value = r[0], r[1], r[3], r[4]
        if region_code != "00" or "美元" not in item:   # region 00 = grand total, USD leg
            continue
        iso = roc_to_iso(period)
        try:
            v = float(value)
        except Exception:
            continue
        if iso:
            pairs.append((iso, v)); unit = r[5]
    d = series_yoy(pairs)
    provenance(d, F_EXPORT_ORDERS)
    d["unit"] = unit or "US$ million"
    d["series"] = "Taiwan export orders — grand total (US$)"
    if d.get("yoy_3mma_pct") is not None:
        y = d["yoy_3mma_pct"]
        d["read"] = ("EXPANDING — global tech demand firm" if y > 3
                     else "CONTRACTING — global tech-demand slowdown (leads shipments ~1-3mo)" if y < -3
                     else "FLAT")
    return d


def build_semiconductor():
    rows = _rows(fetch_csv(F_IP_ELECTRONICS))
    # header: 統計項目,行業別,資料期(民國年),統計值(金額),計量單位
    prod, inv = [], []
    for r in rows[1:]:
        if len(r) < 5:
            continue
        item, period, value = r[0], r[2], r[3]
        iso = roc_to_iso(period)
        try:
            v = float(value)
        except Exception:
            continue
        if not iso:
            continue
        if item == "生產價值":
            prod.append((iso, v))
        elif item == "存貨價值":
            inv.append((iso, v))
    out = {"production": provenance(series_yoy(prod), F_IP_ELECTRONICS)}
    out["production"]["series"] = "Taiwan electronic-components production (semiconductor bellwether, value NT$k)"
    if inv:
        out["inventory"] = provenance(series_yoy(inv), F_IP_ELECTRONICS)
        out["inventory"]["series"] = "Taiwan electronic-components inventory (scarcity/glut tell)"
    p = out["production"]
    if p.get("yoy_3mma_pct") is not None:
        y = p["yoy_3mma_pct"]
        p["read"] = ("UP-LEG — chip cycle expanding" if y > 5
                     else "DOWN-LEG — chip cycle rolling over (leads global tech/capex)" if y < -3
                     else "FLAT")
    return out


def lambda_handler(event=None, context=None):
    now = datetime.now(timezone.utc)
    event = event if isinstance(event, dict) else {}
    USED.clear()
    out = {"engine": "justhodl-taiwan-moea", "version": VERSION, "generated_at": now.isoformat(),
           "source": "Taiwan MOEA Dept. of Statistics open data (service.moea.gov.tw; when it refuses, the open-data platform's copy of the same files, data.gov.tw datasets 101580 and 146531) — free, Gov Open Data License",
           "note": "Export orders lead shipments ~1-3mo; electronic-components production is the global chip-cycle bellwether. Real MOEA data — not advice."}
    try:
        previous = json.loads(S3.get_object(Bucket=BUCKET, Key=OUT_KEY)["Body"].read())
    except Exception:
        previous = None
    errs = []
    try:
        out["export_orders"] = build_export_orders()
    except Exception as e:
        errs.append("export_orders: " + str(e)[:200])
        out["export_orders"] = carried(previous, "export_orders", str(e)[:200]) or {"error": str(e)[:200]}
    try:
        out["semiconductor"] = build_semiconductor()
    except Exception as e:
        errs.append("semiconductor: " + str(e)[:200])
        out["semiconductor"] = carried(previous, "semiconductor", str(e)[:200], "production") or {"error": str(e)[:200]}
    out["doors"] = {"export_orders": (USED.get(F_EXPORT_ORDERS) or {}).get("door"), "semiconductor": (USED.get(F_IP_ELECTRONICS) or {}).get("door"),
                    "order": list(DOORS), "stale_after_months": STALE_MONTHS}
    behind = [b for b in ((out.get("export_orders") or {}).get("months_behind"), ((out.get("semiconductor") or {}).get("production") or {}).get("months_behind")) if b is not None]
    out["stale"] = bool(behind and max(behind) > STALE_MONTHS)
    # headline early-warning read
    eo = (out.get("export_orders") or {}).get("yoy_3mma_pct")
    sc = ((out.get("semiconductor") or {}).get("production") or {}).get("yoy_3mma_pct")
    if eo is not None or sc is not None:
        out["headline"] = ("Taiwan export orders %s%% YoY (3mma), semiconductor production %s%% YoY — %s" % (
            "n/a" if eo is None else eo, "n/a" if sc is None else sc,
            "the global tech supply chain's forward pulse."))
        if out["stale"]:
            out["headline"] += " STALE: the newest month is %s months old (%s)." % (max(behind), (out.get("export_orders") or {}).get("latest_period"))
    out["_errors"] = errs or None
    if event.get("dry_run") is True:
        return {"ok": True, "dry_run": True, "document": out, "errors": errs}
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(out, ensure_ascii=False, default=str).encode("utf-8"),
                  ContentType="application/json; charset=utf-8", CacheControl="max-age=3600")
    return {"ok": True, "version": VERSION, "export_orders_yoy": eo, "semiconductor_yoy": sc, "doors": out["doors"], "stale": out["stale"], "errors": errs}
