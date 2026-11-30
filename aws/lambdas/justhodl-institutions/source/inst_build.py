"""Every 13F filer's holdings, two quarters side by side. Pure: sqlite and arithmetic, no network, no bucket.

The SEC's Form 13F data set is one zip per filing window. SUBMISSION names each filing (who, when, which quarter),
COVERPAGE says whether it restates or adds to an earlier one, INFOTABLE holds the positions (one row per security,
class, discretion and put / call). The harvest of filings read straight from EDGAR is written in the same three
tables, so one loader reads both.

What is built here, for the newest complete quarter P against the quarter before P0:

  * one table per manager and quarter: the filing that stands (a restatement replaces, "new holdings" adds)
  * a reference price per security = the median of value / shares over every filer that holds it, so a filer that
    still writes thousands, or mistypes a value, moves nothing. Every dollar figure is shares x that price.
  * per security: who holds it, who is new, who left, who added, who cut, and the shares and dollars that moved -
    counted only among managers that filed in BOTH quarters (a manager that files for the first time did not buy
    its whole book this quarter, and one that stopped filing did not sell it)
  * a share split is read from the filings themselves: when most continuing holders report the same ratio between
    the two quarters and it is not 1, the earlier quarter is restated by it
  * per manager: what it holds, what it bought and sold

Nothing is netted across securities, nothing is forecast, and no holding is inferred: a figure is a filed figure.
"""
from collections import Counter
import csv
import heapq
import io
import re
import sqlite3
import statistics

SCHEMA = "institutions.v1"
VERSION = "1.0.0"
MIN_FILERS = 4000            # holdings reports a quarter needs before it is read as a quarter
FLAT = 0.0005                # a share count within 0.05% of the quarter before is "unchanged"
SPLIT_MIN_HOLDERS = 8        # continuing holders needed to read a split from the filings
SPLIT_AGREE = 0.6            # share of them that must report the same ratio
SPLIT_BAND = 0.03            # ... within 3% of it
SPLIT_MIN_MOVE = 0.12        # and the ratio must be at least 12% away from 1
TOO_LARGE = 1.2              # a position above 1.2 x the company's shares outstanding is set aside
TOP_HOLDERS, TOP_MOVERS = 25, 15
MONTHS = {m: i + 1 for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split())}
FORM_WORDS = set("INC INCORPORATED CORP CORPORATION CO COMPANY LTD LIMITED PLC SA NV AG SE LP LLC HLDGS HOLDINGS HLDG HOLDING GROUP GRP "
                 "THE NEW DEL CL CLASS COM COMMON STOCK SHS SHARES ORD ADR ADS SPONSORED SPON TR TRUST".split())


class NotHandled(Exception):
    """The file is not the shape this reader was written for; the caller records it and reads nothing from it."""


def d_iso(text):
    """'30-JUN-2026' and '2026-06-30' -> '2026-06-30'; anything else -> None."""
    s = str(text or "").strip().upper()
    m = re.fullmatch(r"(\d{1,2})-([A-Z]{3})-(\d{4})", s)
    if m and m.group(2) in MONTHS:
        return "%s-%02d-%02d" % (m.group(3), MONTHS[m.group(2)], int(m.group(1)))
    m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", s[:10])
    return s[:10] if m else None


def quarter_before(iso):
    y, m = int(iso[:4]), int(iso[5:7])
    m -= 3
    if m <= 0:
        y, m = y - 1, m + 12
    return "%04d-%02d-%02d" % (y, m, 31 if m in (3, 12) else 30)


def is_quarter_end(iso):
    return bool(iso) and iso[5:] in ("03-31", "06-30", "09-30", "12-31")


def namekey(name):
    """An issuer's name without corporate-form and share-class words, for telling one company under two CUSIPs."""
    words = re.sub(r"[^A-Z0-9 ]", " ", str(name or "").upper()).split()
    kept = [w for w in words if w not in FORM_WORDS]
    return " ".join(kept or words)


def fnum(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


def open_db(path):
    db = sqlite3.connect(path)
    db.executescript("""
        PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-300000;
        CREATE TABLE IF NOT EXISTS sub(acc TEXT PRIMARY KEY, cik INTEGER, filed TEXT, type TEXT, period TEXT, win TEXT, n INTEGER DEFAULT 0);
        CREATE TABLE IF NOT EXISTS cover(acc TEXT PRIMARY KEY, name TEXT, report TEXT, amend TEXT, amend_type TEXT);
        CREATE TABLE IF NOT EXISTS info(acc TEXT, cusip TEXT, issuer TEXT, class TEXT, value REAL, shares REAL, kind TEXT, putcall TEXT);
    """)
    return db


def member(zf, stem):
    for info in zf.infolist():
        base = info.filename.replace("\\", "/").split("/")[-1].upper()
        if base.startswith(stem) and base.endswith(".TSV"):
            return info
    raise NotHandled("no %s table" % stem)


def table(zf, stem):
    fh = io.TextIOWrapper(zf.open(member(zf, stem)), encoding="utf-8", errors="replace", newline="")
    return csv.DictReader(fh, delimiter="\t", quoting=csv.QUOTE_NONE)


def filings_of(zf):
    """[(accession, cik, filed, type, period)] for the holdings reports of a window; small, read first to choose quarters."""
    out = []
    rd = table(zf, "SUBMISSION")
    need = {"ACCESSION_NUMBER", "FILING_DATE", "SUBMISSIONTYPE", "CIK", "PERIODOFREPORT"}
    if not need <= set(rd.fieldnames or []):
        raise NotHandled("submission columns differ")
    for r in rd:
        typ = (r.get("SUBMISSIONTYPE") or "").strip().upper()
        period = d_iso(r.get("PERIODOFREPORT"))
        if typ in ("13F-HR", "13F-HR/A") and period:
            try:
                cik = int(r.get("CIK") or 0)
            except ValueError:
                continue
            out.append((r["ACCESSION_NUMBER"].strip(), cik, d_iso(r.get("FILING_DATE")) or "", typ, period))
    return out


def load_window(db, zf, win, periods, batch=50000):
    """The window's filings for `periods` into sub / cover / info. A filing already loaded (by accession) is skipped,
    so a harvested window and the SEC's own file of the same filings never double. Returns counts."""
    have = {a for (a,) in db.execute("SELECT acc FROM sub")}
    subs = [f for f in filings_of(zf) if f[4] in periods and f[0] not in have]
    wanted = {f[0] for f in subs}
    db.executemany("INSERT OR IGNORE INTO sub(acc, cik, filed, type, period, win) VALUES (?,?,?,?,?,?)", [f + (win,) for f in subs])
    covers = []
    for r in table(zf, "COVERPAGE"):
        acc = (r.get("ACCESSION_NUMBER") or "").strip()
        if acc in wanted:
            covers.append((acc, (r.get("FILINGMANAGER_NAME") or "").strip(), (r.get("REPORTTYPE") or "").strip().upper(),
                           (r.get("ISAMENDMENT") or "").strip().upper(), (r.get("AMENDMENTTYPE") or "").strip().upper()))
    db.executemany("INSERT OR IGNORE INTO cover VALUES (?,?,?,?,?)", covers)
    rd = table(zf, "INFOTABLE")
    need = {"ACCESSION_NUMBER", "CUSIP", "VALUE", "SSHPRNAMT", "SSHPRNAMTTYPE", "PUTCALL", "NAMEOFISSUER", "TITLEOFCLASS"}
    if not need <= set(rd.fieldnames or []):
        raise NotHandled("holdings columns differ")
    rows, n, bad, per = [], 0, 0, Counter()
    for r in rd:
        acc = r["ACCESSION_NUMBER"].strip()
        if acc not in wanted:
            continue
        cusip = (r.get("CUSIP") or "").strip().upper()
        if not re.fullmatch(r"[0-9A-Z]{9}", cusip):
            bad += 1
            continue
        pc = (r.get("PUTCALL") or "").strip().capitalize()
        rows.append((acc, cusip, (r.get("NAMEOFISSUER") or "").strip()[:80], (r.get("TITLEOFCLASS") or "").strip()[:40], fnum(r.get("VALUE")),
                     fnum(r.get("SSHPRNAMT")), (r.get("SSHPRNAMTTYPE") or "").strip().upper()[:3], pc if pc in ("Put", "Call") else ""))
        per[acc] += 1
        n += 1
        if len(rows) >= batch:
            db.executemany("INSERT INTO info VALUES (?,?,?,?,?,?,?,?)", rows)
            rows = []
    if rows:
        db.executemany("INSERT INTO info VALUES (?,?,?,?,?,?,?,?)", rows)
    db.executemany("UPDATE sub SET n=? WHERE acc=?", [(k, a) for a, k in per.items()])
    db.commit()
    return {"window": win, "filings": len(subs), "rows": n, "rows_without_identifier": bad}


def standing(db, period):
    """{cik: {accs, name, filed, amended, filings}}: the filing or filings that stand for a manager's quarter.
    In filing order: an original replaces what stood, a "new holdings" amendment adds to it, any other amendment
    restates it. A filing with no position rows changes nothing."""
    out = {}
    q = """SELECT s.acc, s.cik, s.filed, s.type, COALESCE(c.amend_type, ''), COALESCE(c.name, ''), s.n
           FROM sub s LEFT JOIN cover c ON c.acc = s.acc WHERE s.period = ? ORDER BY s.cik, s.filed, s.acc"""
    for acc, cik, filed, typ, atype, name, n in db.execute(q, (period,)):
        m = out.setdefault(cik, {"accs": [], "name": "", "filed": "", "amended": False, "filings": 0})
        m["filings"] += 1
        if name:
            m["name"] = name
        if not n:
            continue
        if typ == "13F-HR":
            m["accs"] = [acc]
        elif atype.startswith("NEW"):
            m["accs"].append(acc)
            m["amended"] = True
        else:
            m["accs"] = [acc]
            m["amended"] = True
        m["filed"] = filed
    return {cik: m for cik, m in out.items() if m["accs"]}


def positions(db, stands):
    """pos(period, cik, cusip, putcall, kind, sh, val, issuer, cls): the standing filings' rows summed per security."""
    db.executescript("DROP TABLE IF EXISTS eff; CREATE TABLE eff(acc TEXT PRIMARY KEY, cik INTEGER, period TEXT); DROP TABLE IF EXISTS pos;")
    for period, managers in stands.items():
        db.executemany("INSERT OR IGNORE INTO eff VALUES (?,?,?)", [(a, cik, period) for cik, m in managers.items() for a in m["accs"]])
    db.execute("""CREATE TABLE pos AS
        SELECT e.period period, e.cik cik, i.cusip cusip, i.putcall putcall, i.kind kind, SUM(i.shares) sh, SUM(i.value) val, MAX(i.issuer) issuer, MAX(i.class) cls
        FROM info i CROSS JOIN eff e ON e.acc = i.acc GROUP BY e.period, e.cik, i.cusip, i.putcall, i.kind""")
    db.commit()
    return db.execute("SELECT COUNT(*) FROM pos").fetchone()[0]


def reference_prices(db):
    """px(period, cusip, p, n): the median of value / shares over the managers that hold the security outright."""
    db.executescript("DROP TABLE IF EXISTS px; CREATE TABLE px(period TEXT, cusip TEXT, p REAL, n INTEGER, PRIMARY KEY(period, cusip));")
    cur = db.execute("SELECT period, cusip, val / sh FROM pos WHERE putcall = '' AND kind = 'SH' AND sh > 0 AND val > 0 ORDER BY period, cusip")
    out, key, vals = [], None, []
    for period, cusip, p in cur:
        k = (period, cusip)
        if k != key:
            if vals:
                out.append(key + (statistics.median(vals), len(vals)))
            key, vals = k, []
        vals.append(p)
    if vals:
        out.append(key + (statistics.median(vals), len(vals)))
    db.executemany("INSERT INTO px VALUES (?,?,?,?)", out)
    db.commit()
    return len(out)


def units(db):
    """{(period, cik): reported dollars / (shares x reference price)}; near 0.001 the manager still files in thousands."""
    q = """SELECT p.period, p.cik, SUM(p.val), SUM(p.sh * x.p) FROM pos p JOIN px x ON x.period = p.period AND x.cusip = p.cusip
           WHERE p.putcall = '' AND p.kind = 'SH' AND p.sh > 0 GROUP BY p.period, p.cik"""
    return {(period, cik): (rep / ref if ref else None) for period, cik, rep, ref in db.execute(q)}


def identities(db, P, P0, by_cusip):
    """{cusip: ident}. A security FMP names by its CUSIP is its ticker; any other is kept under its own CUSIP
    ('#' + CUSIP, never published). An unnamed CUSIP that is gone in P while a named one of the same company name
    first appears in P is the same security under a new CUSIP (redomicile, share-class text): it takes that ticker."""
    seen = {}
    for cusip, period, issuer, n in db.execute("SELECT cusip, period, MAX(issuer), COUNT(*) FROM pos WHERE putcall = '' AND kind = 'SH' AND sh > 0 GROUP BY cusip, period"):
        s = seen.setdefault(cusip, {"p": set(), "issuer": issuer, "n": 0})
        s["p"].add(period)
        s["n"] += n
    for (cusip,) in db.execute("SELECT DISTINCT cusip FROM pos"):
        seen.setdefault(cusip, {"p": set(), "issuer": "", "n": 0})
    ident = {c: (by_cusip[c] if c in by_cusip else "#" + c) for c in seen}
    arrivals = {}
    for c, s in seen.items():
        if c in by_cusip and s["p"] == {P}:
            arrivals.setdefault(namekey(s["issuer"]).replace(" ", ""), []).append(c)
    merged = []
    for c, s in seen.items():
        if c not in by_cusip and s["p"] == {P0} and s["n"] >= 3:
            cands = arrivals.get(namekey(s["issuer"]).replace(" ", "")) or []
            if len(cands) == 1:
                ident[c] = by_cusip[cands[0]]
                merged.append((s["issuer"], ident[c]))
    return ident, merged


def differences(db, P, P0, ident):
    """d(ident, cik, a, b, pa, ca, pb, cb): each manager's shares of each security now (a) and before (b), with the
    shares its puts and calls cover."""
    db.executescript("DROP TABLE IF EXISTS idmap; CREATE TABLE idmap(cusip TEXT PRIMARY KEY, ident TEXT); DROP TABLE IF EXISTS d;")
    db.executemany("INSERT INTO idmap VALUES (?,?)", list(ident.items()))
    db.execute("""CREATE TABLE d AS SELECT ident, cik, SUM(a) a, SUM(b) b, SUM(pa) pa, SUM(ca) ca, SUM(pb) pb, SUM(cb) cb FROM (
        SELECT m.ident ident, p.cik cik,
          CASE WHEN p.period = :P  AND p.putcall = ''     THEN p.sh ELSE 0 END a,
          CASE WHEN p.period = :P0 AND p.putcall = ''     THEN p.sh ELSE 0 END b,
          CASE WHEN p.period = :P  AND p.putcall = 'Put'  THEN p.sh ELSE 0 END pa,
          CASE WHEN p.period = :P  AND p.putcall = 'Call' THEN p.sh ELSE 0 END ca,
          CASE WHEN p.period = :P0 AND p.putcall = 'Put'  THEN p.sh ELSE 0 END pb,
          CASE WHEN p.period = :P0 AND p.putcall = 'Call' THEN p.sh ELSE 0 END cb
        FROM pos p JOIN idmap m ON m.cusip = p.cusip WHERE p.kind = 'SH') GROUP BY ident, cik""", {"P": P, "P0": P0})
    db.commit()
    return db.execute("SELECT COUNT(*) FROM d").fetchone()[0]


def split_factor(pairs):
    """The ratio now / before that most continuing holders share, when it is not 1 - else None. pairs = [(a, b)]."""
    ratios = [a / b for a, b in pairs if a > 0 and b > 0]
    if len(ratios) < SPLIT_MIN_HOLDERS:
        return None
    r = statistics.median(ratios)
    if abs(r - 1.0) < SPLIT_MIN_MOVE:
        return None
    agree = sum(1 for x in ratios if abs(x / r - 1.0) <= SPLIT_BAND)
    return r if agree >= SPLIT_AGREE * len(ratios) else None


def security(ident, rows, comparable, price, shares_out=None):
    """One security's quarter from its holders' rows [(cik, a, b, pa, ca, pb, cb)]. -> (summary, holders, set aside).
    holders = [(cik, now, before restated, delta, comparable?)] for every manager holding it in either quarter."""
    aside = []
    if shares_out:                                               # a position larger than the company is a filing error
        keep = []
        for r in rows:
            (aside if r[1] > TOO_LARGE * shares_out else keep).append(r)
        rows = keep
    adj = split_factor([(r[1], r[2]) for r in rows if r[0] in comparable])
    f = adj or 1.0
    if shares_out:
        keep = []
        for r in rows:
            (aside if r[2] * f > TOO_LARGE * shares_out else keep).append(r)
        rows = keep
    s = {"ident": ident, "holders": 0, "holders_before": 0, "new": 0, "closed": 0, "added": 0, "cut": 0, "unchanged": 0, "first_report": 0,
         "stopped_filing": 0, "shares": 0.0, "shares_before": 0.0, "bought_sh": 0.0, "sold_sh": 0.0, "put_sh": 0.0, "call_sh": 0.0, "put_sh_before": 0.0,
         "call_sh_before": 0.0, "put_holders": 0, "call_holders": 0, "split": round(adj, 6) if adj else None, "price": price, "set_aside": len(aside)}
    holders = []
    for cik, a, b, pa, ca, pb, cb in rows:
        b2 = b * f
        s["put_sh"] += pa
        s["call_sh"] += ca
        s["put_sh_before"] += pb * f
        s["call_sh_before"] += cb * f
        s["put_holders"] += 1 if pa > 0 else 0
        s["call_holders"] += 1 if ca > 0 else 0
        if a <= 0 and b2 <= 0:
            continue
        cmp_ = cik in comparable
        if a > 0:
            s["holders"] += 1
            s["shares"] += a
        if b2 > 0:
            s["holders_before"] += 1
            s["shares_before"] += b2
        delta = 0.0
        if cmp_:
            delta = a - b2
            if b2 <= 0:
                s["new"] += 1
            elif a <= 0:
                s["closed"] += 1
            elif abs(delta) <= FLAT * b2:
                s["unchanged"] += 1
                delta = 0.0
            elif delta > 0:
                s["added"] += 1
            else:
                s["cut"] += 1
            if delta > 0:
                s["bought_sh"] += delta
            else:
                s["sold_sh"] -= delta
        elif a > 0:
            s["first_report"] += 1
        else:
            s["stopped_filing"] += 1
        holders.append((cik, a, b2, delta, cmp_))
    p = price or 0.0
    s["value"] = s["shares"] * p
    s["bought_usd"] = s["bought_sh"] * p
    s["sold_usd"] = s["sold_sh"] * p
    s["net_usd"] = s["bought_usd"] - s["sold_usd"]
    s["net_sh"] = s["bought_sh"] - s["sold_sh"]
    s["pct_out"] = round(100.0 * s["shares"] / shares_out, 2) if shares_out and 0 < s["shares"] <= TOO_LARGE * shares_out else None
    return s, holders, aside


def tops(holders, price):
    """(largest holders, largest buyers, largest sellers) as [(cik, now, before, delta)] - rows a page can print."""
    held = heapq.nlargest(TOP_HOLDERS, (h for h in holders if h[1] > 0), key=lambda h: h[1])
    buys = heapq.nlargest(TOP_MOVERS, (h for h in holders if h[4] and h[3] > 0), key=lambda h: h[3])
    sells = heapq.nsmallest(TOP_MOVERS, (h for h in holders if h[4] and h[3] < 0), key=lambda h: h[3])
    return held, buys, sells


def status(now, before, delta, comparable):
    if not comparable:
        return "first report" if now > 0 else "stopped filing"
    if before <= 0:
        return "new"
    if now <= 0:
        return "closed"
    if delta == 0:
        return "unchanged"
    return "added" if delta > 0 else "cut"
