"""
justhodl-sovereign-fiscal — the foreign-demand & fiscal-dominance layer.

Three things the platform was blind to:
  • TIC  — foreign holdings of US Treasuries by country (who is buying / dumping;
           the de-dollarization tell).  Source: ticdata.treasury.gov mfhhis01.txt
  • MTS  — Monthly Treasury Statement: federal deficit / receipts / outlays
           (the issuance-pressure driver behind the auction supply).
  • Debt service — average interest rate on the debt + total debt outstanding
           (the interest-expense / fiscal-sustainability trajectory).

OUTPUT: data/sovereign-fiscal.json     SCHEDULE: daily 07:10 UTC
Real official data only — not investment advice.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import json
import time
import calendar
import urllib.request
from datetime import datetime, timezone

import boto3
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

S3 = boto3.client("s3", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/sovereign-fiscal.json"
FD = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service"
UA = {"User-Agent": "JustHodl Research raafouis@gmail.com", "Accept": "application/json, text/plain, */*"}
FRED_KEY = managed_secret(('FRED_KEY', 'FRED_API_KEY'), ("/justhodl/fred/api-key",))
MON = {"Jan": "01", "Feb": "02", "Mar": "03", "Apr": "04", "May": "05", "Jun": "06",
       "Jul": "07", "Aug": "08", "Sep": "09", "Oct": "10", "Nov": "11", "Dec": "12"}
FEATURED = ["Grand Total", "Japan", "China, Mainland", "United Kingdom", "Belgium",
            "Luxembourg", "Switzerland", "Cayman Islands", "Canada", "Ireland",
            "Taiwan", "India", "France", "Brazil", "Hong Kong"]


def _get(url, t=45):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=t) as r:
            return r.read().decode("utf-8", "ignore")
    except Exception as e:
        print("fetch fail %s: %s" % (url[:70], e))
        return None


def _stats(pts):
    vals = [p[1] for p in pts]
    if not vals:
        return {}
    latest = vals[-1]; n = len(vals)
    pctile = round(sum(1 for v in vals if v <= latest) / n * 100, 1)
    return {"latest": round(latest, 2), "min": round(min(vals), 2), "max": round(max(vals), 2),
            "pctile": pctile, "start_date": pts[0][0], "latest_date": pts[-1][0], "n_obs": n}


def _chg(pts, k):
    """change vs k observations ago (absolute + %)."""
    if len(pts) <= k:
        return None, None
    a, b = pts[-1][1], pts[-1 - k][1]
    return round(a - b, 1), (round((a / b - 1) * 100, 1) if b else None)


# ---------------------------------------------------------------- TIC
def fetch_tic():
    """Single-pass parse of the tab-separated MFH history (blocks newest-first,
    blank line between the dashes row and the first country in some blocks)."""
    body = _get("https://ticdata.treasury.gov/Publish/mfhhis01.txt")
    if not body:
        return {}
    lines = body.split("\n")
    series = {}
    dates = []
    for k, ln in enumerate(lines):
        cells = [c.strip() for c in ln.split("\t")]
        months = [c for c in cells if c in MON]
        if len(months) >= 6:                                  # month header → set the date window
            years = []
            for look in range(k + 1, min(k + 3, len(lines))):  # year row is within the next 1-2 lines
                cand = [c.strip() for c in lines[look].split("\t") if c.strip().isdigit() and len(c.strip()) == 4]
                if len(cand) >= 6:
                    years = cand
                    break
            dates = [f"{years[x]}-{MON[months[x]]}" for x in range(min(len(months), len(years)))] if years else []
            continue
        if dates and len([c for c in cells if c.isdigit() and len(c) == 4]) >= 6:
            continue                                           # skip the year row itself
        name = cells[0].strip().strip('"') if cells else ""
        if name and len(name) > 1 and dates and not name.startswith("-"):
            for d, v in zip(dates, cells[1:1 + len(dates)]):
                try:
                    series.setdefault(name, {})[d] = float(v.replace(",", ""))
                except Exception:
                    pass
    out = {}
    for c, dd in series.items():
        pts = sorted(([d, v] for d, v in dd.items()), key=lambda x: x[0])
        if len(pts) >= 3:
            out[c] = pts
    return out


TIC_COUNTRIES_KEY = "data/capital-inflows-countries.json"


def carry_on(series, doc):
    """The Treasury's history file (mfhhis01) stops at the last full calendar year. The same
    Treasury survey by country is in the capital inflows document up to the newest month
    (all Treasuries, bills and bonds, in millions). Months after a holder's last date are
    added only where both sources give the same last shared month within 3%.
    Returns (series, names carried on, names left as they were)."""
    months = [str(m)[:7] for m in doc.get("months") or []]
    carried, left = [], []
    for row in (doc.get("countries") or []) + (doc.get("groups") or []):
        name = row.get("name")
        pts = series.get(name)
        vals = (row.get("hist") or {}).get("h_all_treas") or []
        if not pts or len(vals) != len(months):
            continue
        new = {m: round(float(v) / 1000, 1) for m, v in zip(months, vals) if v is not None}
        last, held = pts[-1]
        same = new.get(last)
        later = [[m, v] for m, v in sorted(new.items()) if m > last]
        if not later:
            continue
        if same is None or not held or abs(same / held - 1) > 0.03:
            left.append(name)
            continue
        series[name] = pts + later
        carried.append(name)
    return series, carried, left


def read_doc(key):
    try:
        return json.loads(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception as e:
        print("[sovereign-fiscal] %s not read: %s" % (key, type(e).__name__))
        return {}


# ---------------------------------------------------------------- fiscaldata
def fiscaldata(path, params, pages=8, size=1000):
    rows = []
    for pg in range(1, pages + 1):
        url = "%s%s?%s&page[size]=%d&page[number]=%d" % (FD, path, params, size, pg)
        body = _get(url)
        if not body:
            break
        try:
            j = json.loads(body)
        except Exception:
            break
        data = j.get("data", [])
        rows.extend(data)
        if len(data) < size:
            break
        time.sleep(0.2)
    return rows


def _fred(sid, start="2004-10-01"):
    body = _get("https://api.stlouisfed.org/fred/series/observations?series_id=%s&api_key=%s"
                "&file_type=json&observation_start=%s" % (sid, FRED_KEY, start))
    pts = []
    if body:
        try:
            for o in json.loads(body).get("observations", []):
                v = o.get("value")
                if v not in (".", "", None):
                    pts.append([o["date"][:7], float(v)])
        except Exception as e:
            print("fred %s: %s" % (sid, e))
    return pts


def fetch_mts():
    """Monthly deficit/receipts/outlays from FRED MTS series (clean, unambiguous).
    MTSDS is signed (negative = deficit); store deficit as positive $bn."""
    dfc = [[d, round(-v / 1000.0, 1)] for d, v in _fred("MTSDS133FMS")]   # +ve = deficit ($bn)
    rcpt = [[d, round(v / 1000.0, 1)] for d, v in _fred("MTSR133FMS")]
    outl = [[d, round(v / 1000.0, 1)] for d, v in _fred("MTSO133FMS")]
    return dfc, rcpt, outl


def fetch_avg_interest():
    rows = fiscaldata("/v2/accounting/od/avg_interest_rates",
                      "sort=-record_date&fields=record_date,security_type_desc,security_desc,avg_interest_rate_amt",
                      pages=12, size=1000)
    want = {"Total Marketable": {}, "Total Interest-bearing Debt": {}, "Treasury Notes": {}, "Treasury Bonds": {}}
    for r in rows:
        desc = (r.get("security_desc") or "").strip()
        if desc in want:
            try:
                want[desc][r["record_date"][:7]] = round(float(r["avg_interest_rate_amt"]), 3)
            except Exception:
                pass
    return {k: sorted(([d, v] for d, v in vv.items()), key=lambda x: x[0]) for k, vv in want.items() if vv}


def fetch_debt():
    rows = fiscaldata("/v2/accounting/od/debt_to_penny",
                      "sort=-record_date&fields=record_date,tot_pub_debt_out_amt", pages=12, size=1000)
    by_month = {}
    for r in rows:
        try:
            by_month[r["record_date"][:7]] = round(float(r["tot_pub_debt_out_amt"]) / 1e12, 3)  # $tn, last in month wins
        except Exception:
            pass
    pts = sorted(([d, v] for d, v in by_month.items()), key=lambda x: x[0])
    latest = rows[0] if rows else {}
    return pts, (round(float(latest.get("tot_pub_debt_out_amt", 0)) / 1e12, 3) if latest else None), latest.get("record_date")



# ── Treasury auction mirror (homepage Command Center d-auct slot) ──
AUCTIONS_KEY = "data/treasury-auctions.json"
_TD_UPCOMING = "https://www.treasurydirect.gov/TA_WS/securities/upcoming?format=json"
_MMM = ("JAN","FEB","MAR","APR","MAY","JUN","JUL","AUG","SEP","OCT","NOV","DEC")

def _fetch_upcoming_auctions():
    try:
        req = urllib.request.Request(_TD_UPCOMING, headers={"User-Agent": "justhodl/1.0"})
        with urllib.request.urlopen(req, timeout=12) as r:
            rows = json.loads(r.read().decode())
    except Exception:
        return None
    out = []
    for x in rows if isinstance(rows, list) else []:
        # TreasuryDirect renamed auctionDate in October 2026: the slot kept showing Oct 19 as the next auction
        d = (x.get("auctionDate") or x.get("competitiveAuctionCloseDate") or "")[:10]
        if not d:
            continue
        term = ((x.get("securityTerm") or "").upper()
                .replace("-YEAR", "Y").replace("-MONTH", "M")
                .replace("-WEEK", "W").replace("-DAY", "D"))
        out.append({"date": d, "term": term,
                    "type": (x.get("securityType") or "").upper(),
                    "cusip": x.get("cusip"),
                    "offering": x.get("offeringAmount"),
                    "reopening": x.get("reopening") or ("Yes" if (x.get("originalIssueDate") or x.get("issueDate")) != x.get("issueDate") else "No")})
    out.sort(key=lambda r: r["date"])
    if not out:
        return None
    n = out[0]
    label = f"{n['term']} {n['type'].split(' ')[0]} · {_MMM[int(n['date'][5:7])-1]} {n['date'][8:10]}"
    from datetime import datetime, timezone
    return {"generated": datetime.now(timezone.utc).isoformat(),
            "next": label, "next_auction": n, "upcoming": out[:12],
            "source": "TreasuryDirect TA_WS", "_data_quality": "real"}

def _write_auctions_mirror():
    try:
        auc = _fetch_upcoming_auctions()
        if auc:
            S3.put_object(Bucket=BUCKET, Key=AUCTIONS_KEY,
                          Body=json.dumps(auc).encode(),
                          ContentType="application/json",
                          CacheControl="max-age=300")
            print(f"auctions mirror: next={auc['next']} ({len(auc['upcoming'])} upcoming)")
    except Exception as e:
        print("auctions mirror skipped:", e)

def lambda_handler(event=None, context=None):
    _write_auctions_mirror()
    now = datetime.now(timezone.utc).isoformat()

    # ---- TIC foreign demand ----
    tic, carried, left = carry_on(fetch_tic(), read_doc(TIC_COUNTRIES_KEY))
    holders = []
    total = tic.get("Grand Total") or tic.get("Grand Total ") or []
    for c in FEATURED:
        pts = tic.get(c)
        if not pts:
            continue
        d3, p3 = _chg(pts, 3); d12, p12 = _chg(pts, 12)
        holders.append({"country": c, "points": pts[-180:], **_stats(pts),
                        "chg_3m_bn": d3, "chg_3m_pct": p3, "chg_12m_bn": d12, "chg_12m_pct": p12})
    # all-country latest snapshot (for ranking) — exclude aggregate / memo rows
    skip_kw = ("total", "official", "t-bond", "t-bill", "treasury bill", "all other", "of which", "grand")
    latest_all = []
    for c, pts in tic.items():
        if any(k in c.lower() for k in skip_kw) or len(pts) < 1:
            continue
        d12, p12 = _chg(pts, 12)
        latest_all.append({"country": c, "holdings_bn": pts[-1][1], "chg_12m_bn": d12, "as_of": pts[-1][0]})
    latest_all.sort(key=lambda x: x["holdings_bn"], reverse=True)

    # ---- MTS fiscal ----
    dfc, rcpt, outl = fetch_mts()
    # trailing-12-month deficit (the real fiscal-trajectory metric)
    ttm = []
    if len(dfc) >= 12:
        for i in range(11, len(dfc)):
            window = [dfc[j][1] for j in range(i - 11, i + 1)]
            ttm.append([dfc[i][0], round(sum(window), 1)])

    # ---- debt service ----
    avg_int = fetch_avg_interest()
    debt_pts, debt_latest, debt_date = fetch_debt()
    # implied annual interest expense = avg rate on total interest-bearing debt x total debt
    interest_expense = None
    tib = avg_int.get("Total Interest-bearing Debt") or []
    if tib and debt_latest:
        interest_expense = round(tib[-1][1] / 100 * debt_latest * 1000, 0)  # $bn/yr

    # ---- reads / signals ----
    drivers = []
    if total:
        d12, p12 = _chg(total, 12)
        if d12 is not None:
            drivers.append("Total foreign UST holdings %s $%.0fbn YoY (%.1f%%) to $%.0fbn"
                           % ("up" if d12 >= 0 else "down", abs(d12), p12 or 0, total[-1][1]))
    china = tic.get("China, Mainland")
    if china:
        d12, p12 = _chg(china, 12)
        if d12 is not None:
            drivers.append("China %s $%.0fbn YoY to $%.0fbn (%s)"
                           % ("added" if d12 >= 0 else "cut", abs(d12), china[-1][1],
                              "de-dollarization watch" if d12 < 0 else "buying"))
    if ttm:
        drivers.append("Trailing-12m federal deficit $%.0fbn" % ttm[-1][1])
    if interest_expense:
        drivers.append("Implied annual interest on the debt ~$%.0fbn (avg rate %.2f%%)"
                       % (interest_expense, tib[-1][1]))

    out = {
        "engine": "sovereign-fiscal", "version": "1.1.0", "generated_at": now,
        "reads": drivers,
        "tic": {"holders": holders, "total": (total[-180:] if total else []),
                "ranking": latest_all[:25], "as_of": (total[-1][0] if total else None),
                "carried_on": len(carried), "not_carried_on": left,
                "source": "U.S. Treasury TIC — Major Foreign Holders (ticdata.treasury.gov), newest months from the Treasury's by-country survey"},
        "fiscal": {"deficit_monthly": dfc[-180:], "receipts_monthly": rcpt[-180:],
                   "outlays_monthly": outl[-180:], "deficit_ttm": ttm[-180:],
                   "as_of": (dfc[-1][0] if dfc else None),
                   "source": "U.S. Treasury Monthly Treasury Statement (fiscaldata mts_table_1)"},
        "debt_service": {"avg_interest": {k: v[-360:] for k, v in avg_int.items()},
                         "total_debt_tn": debt_pts[-240:], "total_debt_latest_tn": debt_latest,
                         "debt_as_of": debt_date, "implied_annual_interest_bn": interest_expense,
                         "source": "U.S. Treasury fiscaldata — avg interest rates + debt to the penny"},
    }
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY,
                  Body=json.dumps(out, separators=(",", ":")).encode(),
                  ContentType="application/json", CacheControl="public, max-age=3600")
    return {"statusCode": 200, "body": json.dumps({
        "tic_holders": len(holders), "tic_as_of": out["tic"]["as_of"],
        "deficit_months": len(dfc), "ttm_deficit_bn": (ttm[-1][1] if ttm else None),
        "debt_tn": debt_latest, "implied_interest_bn": interest_expense})}
