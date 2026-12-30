"""Readers for the money fund flow engine: plain bytes in, plain rows out. No network, no AWS.

    filings(zf)          one SEC Form N-MFP data-set zip -> one row per fund filing with the money its holders put in and took out:
                         the month (every form since November 2010), the weeks ended on a Friday (Form N-MFP2, October 2016 to
                         May 2024) and every business day (Form N-MFP3, June 2024 on)
    newest(rows)         one filing per fund and month: an amendment replaces what it amends
    ici_weeks(feed)      the weekly fund assets the industry's release lane keeps
    book_flows / book_dividends   the industry's yearly tables 38 and 39: new money, and interest left in the funds

"Subscriptions" in the SEC's form include interest that holders leave in the fund; the industry's "net new cash flow" does not.
A feeder fund only passes its holders' money on to its master fund, so feeders are marked and left out of every total."""
import io
import re
from collections import defaultdict
from datetime import date, timedelta

MONTHS = {m: i + 1 for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split())}
KINDS = ("government", "prime", "tax_exempt")


def d_iso(text):
    t = (text or "").strip().upper()
    m = re.fullmatch(r"(\d{1,2})-([A-Z]{3})-(\d{4})", t)
    if m and m.group(2) in MONTHS:
        return "%s-%02d-%02d" % (m.group(3), MONTHS[m.group(2)], int(m.group(1)))
    return t[:10] if re.fullmatch(r"\d{4}-\d{2}-\d{2}", t[:10]) else None


def fnum(x):
    try:
        v = float(x) if x not in (None, "", "N/A") else None
    except ValueError:
        return None
    return v if v is not None and v == v and abs(v) != float("inf") else None


def kind_of(category):
    """The form's fund category -> government, prime or tax_exempt; None when the form does not say."""
    c = (category or "").upper()
    if "EXEMPT" in c and "TAX" in c or "SINGLE STATE" in c:
        return "tax_exempt"
    if "PRIME" in c:
        return "prime"
    return "government" if "GOVERNMENT" in c or "TREASURY" in c else None


def fridays(month):
    """the Fridays of 'YYYY-MM', first to last: the form's weeks 1 to 5 end on them"""
    y, m = int(month[:4]), int(month[5:7])
    d = date(y, m, 1)
    d += timedelta(days=(4 - d.weekday()) % 7)
    out = []
    while d.month == m:
        out.append(d.isoformat())
        d += timedelta(days=7)
    return out


def table(zf, stem):
    for i in zf.infolist():
        if i.filename.rsplit("/", 1)[-1].rsplit(".", 1)[0].upper() == stem:
            f = io.TextIOWrapper(zf.open(i), encoding="utf-8", errors="replace", newline="")
            head = [h.strip().upper() for h in f.readline().rstrip("\r\n").split("\t")]
            for line in f:
                p = line.rstrip("\r\n").split("\t")
                if len(p) == len(head):
                    yield dict(zip(head, p))
            return


def filings(zf):
    subs = {}
    for s in table(zf, "NMFP_SUBMISSION"):
        d, kind = d_iso(s.get("REPORTDATE")), (s.get("SUBMISSIONTYPE") or "").upper()
        if d and not kind.startswith("NT"):
            subs[s["ACCESSION_NUMBER"]] = {"f": s.get("SERIESID") or s["ACCESSION_NUMBER"], "m": d[:7], "at": d_iso(s.get("FILING_DATE")) or "", "a": s["ACCESSION_NUMBER"], "v": 3 if "MFP3" in kind else 2 if "MFP2" in kind else 1}
    for s in table(zf, "NMFP_SERIESLEVELINFO"):
        r = subs.get(s.get("ACCESSION_NUMBER"))
        if r is not None:
            r["k"], r["x"], r["n"] = kind_of(s.get("MONEYMARKETFUNDCATEGORY")), int((s.get("FEEDERFUNDFLAG") or "").upper() == "Y"), fnum(s.get("NETASSETOFSERIES"))
    for s in table(zf, "NMFP_CLASSLEVELINFO"):
        r = subs.get(s.get("ACCESSION_NUMBER"))
        if r is None:
            continue
        a, b = fnum(s.get("TOTALGROSSSUBSCRIPTIONS")), fnum(s.get("TOTALGROSSREDEMPTIONS"))
        if a is None and b is None:
            a, b = fnum(s.get("TOTFORMNTHWLYGROSSSUBSCRIPTION")), fnum(s.get("TOTFORMNTHWLYGROSSREDEMPTION"))
        if a is not None or b is not None:
            q = r.setdefault("t", [0.0, 0.0])
            q[0] += a or 0.0
            q[1] += b or 0.0
        if r["v"] == 2:
            for w in range(1, 6):
                a, b = fnum(s.get("GROSSSUBSCRIPTIONFRIDAYWEEK%d" % w)), fnum(s.get("GROSSREDEMPTIONFRIDAYWEEK%d" % w))
                if a is not None or b is not None:
                    q = r.setdefault("w", {}).setdefault(str(w), [0.0, 0.0])
                    q[0] += a or 0.0
                    q[1] += b or 0.0
    for s in table(zf, "NMFP_DLYSHAREHOLDERFLOWREPORT"):
        r, d = subs.get(s.get("ACCESSION_NUMBER")), d_iso(s.get("DAILYSHAREHOLDERFLOWDATE"))
        if r is not None and d:
            q = r.setdefault("d", {}).setdefault(d, [0.0, 0.0])
            q[0] += fnum(s.get("DAILYGROSSSUBSCRIPTIONS")) or 0.0
            q[1] += fnum(s.get("DAILYGROSSREDEMPTIONS")) or 0.0
    out = []
    for r in subs.values():
        if "k" not in r:
            continue
        for key in ("w", "d"):
            if key in r:
                r[key] = {k: [round(v[0]), round(v[1])] for k, v in sorted(r[key].items())}
        if "t" in r:
            r["t"] = [round(r["t"][0]), round(r["t"][1])]
        r["n"] = round(r["n"]) if r["n"] is not None else None
        out.append(r)
    return sorted(out, key=lambda r: (r["m"], r["f"], r["at"], r["a"]))


def newest(rows):
    best = {}
    for r in rows:
        k = (r["f"], r["m"])
        if k not in best or (r["at"], r["a"]) > (best[k]["at"], best[k]["a"]):
            best[k] = r
    by = defaultdict(list)
    for r in best.values():
        by[r["m"]].append(r)
    return {m: sorted(v, key=lambda r: r["f"]) for m, v in sorted(by.items())}


def ici_weeks(feed):
    """[{d, total, government, prime, tax_exempt, retail, institutional}] in dollars, oldest first"""
    out = []
    for r in (feed or {}).get("money_market_history") or []:
        if r.get("week_ending") and fnum(r.get("total")):
            out.append({"d": r["week_ending"], **{k: r[k] * 1e9 if fnum(r.get(k)) is not None else None for k in ("total", "government", "prime", "tax_exempt", "retail", "institutional")}})
    return sorted(out, key=lambda r: r["d"])
