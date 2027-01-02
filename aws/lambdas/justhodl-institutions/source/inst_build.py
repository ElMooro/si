"""Every 13F filer's holdings, two quarters side by side. Pure: sqlite and arithmetic, no network, no bucket.

The SEC's Form 13F data set is one zip per filing window. SUBMISSION names each filing (who, when, which quarter),
COVERPAGE says whether it restates or adds to an earlier one, INFOTABLE holds the positions (one row per security,
class, discretion and put / call). The harvest of filings read straight from EDGAR is written in the same three
tables, so one loader reads both.

What is built here, for the newest complete quarter P against the quarter before P0:

  * one table per manager and quarter: the filing that stands (a restatement replaces, "new holdings" adds - unless
    the amendment is the list over again, which would count the manager's book twice: then it restates)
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
import math
import re
import sqlite3
import statistics

SCHEMA = "institutions.v1"
VERSION = "1.3.3"              # 1.3.3: ... but not a preferred share with a date in its name; one pass, not one a bond. 1.3.2 (2026-12-24): a bond a filer entered as shares is set aside like the bonds entered as bonds (one GameStop note stood as a $68 billion sale). 1.3.1: the S&P 500 (the funds that track it, together) as the first row of every board; the largest companies as a board. 1.3.0 (2026-12-24): the managers people follow by name side by side (inst_follow), and each manager's puts and calls. 1.2.1 (2026-12-01): an amendment marked "new holdings" that is the list again restates it (a book was counted twice: ops 7124 / 7125)
HISTORY_RULE = 2             # 2: an older quarter joins a company's earlier CUSIP to its ticker by the name filers write (Exxon Mobil)
MIN_FILERS = 4000            # holdings reports a quarter needs before it is read as a quarter
FLAT = 0.0005                # a share count within 0.05% of the quarter before is "unchanged"
SPLIT_MIN_HOLDERS = 8        # continuing holders needed to read a split from the filings
SPLIT_AGREE = 0.3            # share of them that must report the same ratio (within SPLIT_BAND of the median)
SPLIT_BAND = 0.05
SPLIT_OVER_ONE = 3           # ... and they must outnumber the holders whose shares did not move, this many times
SPLIT_MIN_MOVE = 0.12        # the ratio must be at least 12% away from 1
TOO_LARGE = 3.0              # a position above 3 x the company's shares outstanding is set aside
ODD_LOW, ODD_HIGH = 0.2, 5.0 # a row whose own value / shares is this far from the filers' median price is set aside
ODD_MIN_HOLDERS = 5          # ... when at least this many filers price the security
BOOK_LOW, BOOK_HIGH = 0.25, 4.0   # a manager whose book changed size beyond this between the quarters changed what it reports
AGAIN = 0.5                  # an amendment marked "new holdings" that brings back half of what stands is the list again: it restates
SAME_LOT = 0.2               # ... and a line of it is a repeat when it already stands with a share count within a fifth
LIFE_SHARE, LIFE_MIN = 0.03, 20   # a security nearly nobody held the quarter before (or holds now) is a new listing (or gone)
TOP_HOLDERS, TOP_MOVERS = 25, 15
MONTHS = {m: i + 1 for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split())}
FORM_WORDS = set("INC INCORPORATED CORP CORPORATION CO COMPANY LTD LIMITED PLC SA NV AG SE LP LLC HLDGS HOLDINGS HLDG HOLDING GROUP GRP "
                 "THE NEW DEL CL CLASS COM COMMON STOCK SHS SHARES ORD ADR ADS SPONSORED SPON TR TRUST".split())


NOT_COMMON = re.compile(r"PFD|PREF|PRF|NOTE|DBCV|\bDEB|CONV|\bCV\b|\bWT|WARR|\bRTS?\b|RIGHT|\bUNIT|%|\bPUT\b|\bCALL\b", re.I)
NICE = sorted({n / m for n in list(range(1, 11)) + [15, 20, 25, 30, 40, 50, 100] for m in list(range(1, 11)) + [15, 20, 25, 30, 40, 50, 100] if n != m})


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


def succession_key(name):
    """namekey without the words filers add after a reorganisation ("EXXON MOBIL CORP NEW", "... INC DEL")."""
    return "".join(w for w in namekey(name).split() if w not in ("NEW", "DEL", "DELAWARE"))


def common_like(cls):
    """A class text that reads as ordinary shares (or fund shares), not a preferred, note, warrant, right or unit."""
    return not NOT_COMMON.search(str(cls or ""))


def live_windows(windows):
    """The windows to read, oldest first: the SEC's data sets, and a harvest of filings as filed only while it reaches
    past them. A harvest starts the day after the data sets ended when it was begun ('9999-<first day>'); once the SEC
    publishes the next data set, that data set holds the harvest's filings and the harvest is no longer a window."""
    sec_end = max((w["end"] for w in windows if not w["end"].startswith("9999")), default="")
    return sorted((w for w in windows if not w["end"].startswith("9999") or w["end"][5:] > sec_end), key=lambda w: w["end"])


def no_ids(text):
    """A name without identifier-shaped words (a filer sometimes types the CUSIP into the name)."""
    out = []
    for w in str(text or "").split():
        bare = re.sub(r"[^0-9A-Za-z]", "", w).upper()
        if (len(bare) == 9 and bare[-1].isdigit() and sum(ch.isdigit() for ch in bare) >= 3) or (len(bare) == 12 and bare[:2].isalpha() and bare[-1].isdigit() and sum(ch.isdigit() for ch in bare) >= 3):
            continue
        out.append(w)
    return " ".join(out)


def fnum(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return 0.0
    return v if math.isfinite(v) else 0.0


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


def lines_of(db, accs):
    """{acc: {(cusip, put / call, kind): shares}}: the lines of a handful of filings, in one pass over the rows."""
    out, accs = {}, sorted(set(accs))
    for i in range(0, len(accs), 400):
        part = accs[i:i + 400]
        q = "SELECT acc, cusip, putcall, kind, SUM(shares) FROM info WHERE acc IN (%s) GROUP BY acc, cusip, putcall, kind" % ",".join("?" * len(part))
        for acc, cusip, putcall, kind, sh in db.execute(q, part):
            out.setdefault(acc, {})[(cusip, putcall, kind)] = sh or 0.0
    return out


def new_holdings(add, base):
    """What an amendment marked "new holdings" is: "adds" | "restates" | "repeats". `add` is the amendment's lines
    {line: shares}, `base` the lines of what stands.

      restates  it brings back half or more of the lines that stand: the whole list again under the wrong mark
                (American Century, 2026 Q3: 2,926 of 2,926 lines; First Eagle, Assenagon, Cantor the quarter before).
                Adding it would count the manager's book twice.
      repeats   half or more of its lines already stand with the same share count: part of the report filed again.
                It changes nothing.
      adds      anything else - lines the report did not have, or another lot of a line it had - as the form says."""
    if not add or not base:
        return "adds"
    both = [k for k in add if k in base]
    if len(both) >= AGAIN * len(base):
        return "restates"
    same = sum(1 for k in both if base[k] > 0 and add[k] > 0 and abs(add[k] / base[k] - 1.0) <= SAME_LOT)
    return "repeats" if same >= AGAIN * len(add) else "adds"


def standing(db, period):
    """{cik: {accs, name, filed, amended, filings, again}}: the filing or filings that stand for a manager's quarter.
    In filing order: an original replaces what stood; an amendment marked "new holdings" adds to it - unless it is the
    list again, which restates it, or a repeat of part of it, which changes nothing (`new_holdings`); any other
    amendment restates it. A filing with no position rows changes nothing. `again` counts the amendments not read as
    their mark says."""
    out, filed_by = {}, {}
    q = """SELECT s.acc, s.cik, s.filed, s.type, COALESCE(c.amend_type, ''), COALESCE(c.name, ''), s.n
           FROM sub s LEFT JOIN cover c ON c.acc = s.acc WHERE s.period = ? ORDER BY s.cik, s.filed, s.acc"""
    for acc, cik, filed, typ, atype, name, n in db.execute(q, (period,)):
        m = out.setdefault(cik, {"accs": [], "name": "", "filed": "", "amended": False, "filings": 0, "again": 0})
        m["filings"] += 1
        if name:
            m["name"] = name
        if n:
            filed_by.setdefault(cik, []).append((acc, filed, typ, atype))
    marked = [cik for cik, lst in filed_by.items() if any(typ != "13F-HR" and atype.startswith("NEW") for _a, _f, typ, atype in lst)]
    lines = lines_of(db, [f[0] for cik in marked for f in filed_by[cik]]) if marked else {}
    for cik, lst in filed_by.items():
        m = out[cik]
        for acc, filed, typ, atype in lst:
            what = "restates"
            if typ != "13F-HR" and atype.startswith("NEW"):
                base = {}
                for a in m["accs"]:
                    for k, sh in (lines.get(a) or {}).items():
                        base[k] = base.get(k, 0.0) + sh
                what = new_holdings(lines.get(acc) or {}, base)
                m["again"] += what != "adds"
            if what == "repeats":
                continue
            if what == "adds":
                m["accs"].append(acc)
            else:
                m["accs"] = [acc]
            m["amended"] = m["amended"] or typ != "13F-HR"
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
    vals = {}
    for period, cusip, p in db.execute("SELECT period, cusip, val / sh FROM pos WHERE putcall = '' AND kind = 'SH' AND sh > 0 AND val > 0"):
        vals.setdefault((period, cusip), []).append(p)
    db.executemany("INSERT INTO px VALUES (?,?,?,?)", [k + (statistics.median(v), len(v)) for k, v in vals.items()])
    db.commit()
    return len(vals)


def units(db):
    """{(period, cik): the manager's median of (its own value / shares) over the filers' median price}. Near 0.001
    the manager still files in thousands; one mistyped row does not move a median."""
    q = """SELECT p.period, p.cik, (p.val / p.sh) / x.p FROM pos p JOIN px x ON x.period = p.period AND x.cusip = p.cusip
           WHERE p.putcall = '' AND p.kind = 'SH' AND p.sh > 0 AND p.val > 0 AND x.p > 0"""
    vals = {}
    for period, cik, ratio in db.execute(q):
        vals.setdefault((period, cik), []).append(ratio)
    return {k: statistics.median(v) for k, v in vals.items()}


def in_thousands(ratio):
    return ratio is not None and 0.0005 < ratio < 0.002


def set_odd_rows_aside(db, unit):
    """A row whose own value / shares is far from the price every other filer reports for the security carries a
    wrong share count (another share class, a typed zero too many). It is moved out of pos into odd, on record.
    A manager that files in thousands is read in thousands first. -> [(period, cik, cusip, shares, value, price)]"""
    db.executescript("DROP TABLE IF EXISTS u; CREATE TABLE u(period TEXT, cik INTEGER, f REAL, PRIMARY KEY(period, cik)); DROP TABLE IF EXISTS odd;")
    db.executemany("INSERT INTO u VALUES (?,?,?)", [(p, c, 0.001 if in_thousands(r) else 1.0) for (p, c), r in unit.items()])
    db.execute("""CREATE TABLE odd AS SELECT p.period period, p.cik cik, p.cusip cusip, p.sh sh, p.val val, x.p p FROM pos p
        JOIN px x ON x.period = p.period AND x.cusip = p.cusip JOIN u ON u.period = p.period AND u.cik = p.cik
        WHERE p.putcall = '' AND p.kind = 'SH' AND p.sh > 0 AND p.val > 0 AND x.n >= %d
          AND ((p.val / p.sh) / (x.p * u.f) < %f OR (p.val / p.sh) / (x.p * u.f) > %f)""" % (ODD_MIN_HOLDERS, ODD_LOW, ODD_HIGH))
    db.execute("DELETE FROM pos WHERE putcall = '' AND kind = 'SH' AND (period, cik, cusip) IN (SELECT period, cik, cusip FROM odd)")
    db.commit()
    return db.execute("SELECT period, cik, cusip, sh, val, p FROM odd ORDER BY sh * p DESC").fetchall()


DEBT_NAME = re.compile(r"\d{1,2}/\d{1,2}/\d{2,4}")                       # how the reference names a bond: "GME 0 04/01/30"
DEBT_CLASS = re.compile(r"\bNOTES?\s+[\d.]|DBCV|\bDEB\b|\bDEBENT|\bBONDS?\s+[\d.]|\d{1,2}/\d{1,2}/\d{2,4}", re.I)


PREFERRED = re.compile(r"PFD|PREF|PRF|\bDEP\b|DEPOSIT|\bPR\b", re.I)            # "BA 6 10/15/27" is Boeing's convertible preferred stock: shares


def set_bonds_aside(db, by_cusip, us=None):
    """A bond belongs in the filing as a principal amount (PRN), and those rows are not read as shares. A filer that
    enters one as shares would put its face value among the stocks, often at a price a thousand times off, with too
    few holders to notice. Such rows are taken out of pos, on record. A US-listed ticker is never a bond (an
    exchange-traded note is a fund here), nor is a preferred share, though it can carry a rate and a date too. -> [(period, cik, cusip, shares, value, what it is)], largest first"""
    bonds = {}
    for cusip, (issuer, cls) in labels(db).items():
        t = by_cusip.get(cusip) or ""
        if t and (us is not None and t in us) and not DEBT_NAME.search(t):
            continue
        text = str(cls or "")
        if DEBT_CLASS.search(text) or (DEBT_NAME.search(t) and not PREFERRED.search(text)):
            bonds[cusip] = DEBT_NAME.search(t) and t or ("%s %s" % (issuer, cls))
    out = []
    for period, cik, cusip, sh, val in db.execute("SELECT period, cik, cusip, sh, val FROM pos WHERE kind = 'SH' AND putcall = ''"):
        if cusip in bonds:
            out.append((period, cik, cusip, sh, val, bonds[cusip]))
    db.executescript("DROP TABLE IF EXISTS bond; CREATE TABLE bond(cusip TEXT PRIMARY KEY);")
    db.executemany("INSERT INTO bond VALUES (?)", [(c,) for c in bonds])
    db.execute("DELETE FROM pos WHERE kind = 'SH' AND cusip IN (SELECT cusip FROM bond)")      # one pass over five million rows
    db.commit()
    return sorted(out, key=lambda o: -(o[4] or 0))


def comparable_managers(db, P, P0):
    """(comparable, changed): managers with holdings in both quarters, and among them those whose book changed size
    more than four-fold in lines or dollars - a manager that starts reporting another entity's book did not buy it."""
    q = """SELECT p.period, p.cik, COUNT(*), SUM(p.sh * x.p) FROM pos p JOIN px x ON x.period = p.period AND x.cusip = p.cusip
           WHERE p.putcall = '' AND p.kind = 'SH' AND p.sh > 0 GROUP BY p.period, p.cik"""
    size = {}
    for period, cik, n, v in db.execute(q):
        size.setdefault(cik, {})[period] = (n, v or 0.0)
    ok, changed = set(), set()
    for cik, s in size.items():
        if P in s and P0 in s:
            (n1, v1), (n0, v0) = s[P], s[P0]
            if n0 and v0 and BOOK_LOW <= n1 / n0 <= BOOK_HIGH and BOOK_LOW <= v1 / v0 <= BOOK_HIGH:
                ok.add(cik)
            else:
                changed.add(cik)
    return ok, changed


def labels(db):
    """{cusip: (issuer name, class text)} as most filers write them (not the alphabetically last spelling)."""
    best = {}
    for cusip, issuer, cls, n in db.execute("SELECT cusip, issuer, cls, COUNT(*) FROM pos GROUP BY cusip, issuer, cls"):
        b = best.get(cusip)
        if b is None or n > b[2]:
            best[cusip] = (issuer, cls, n)
    return {c: (b[0], b[1]) for c, b in best.items()}


def name_corrections(db, by_cusip, ticker_names, us=None, min_holders=20):
    """{cusip: ticker} for a CUSIP the reference gives to one company while filers write another's name on it (Arista
    Networks' earlier CUSIP stood under an unrelated ticker). Corrected only when the two names share no word at all,
    twenty filers or more hold it as ordinary shares, and the name filers write is one US-listed ticker's own name."""
    named = labels(db)
    by_key = {}
    for t, nm in ticker_names.items():
        if nm and (us is None or t in us):
            by_key.setdefault(succession_key(nm), set()).add(t)
    held = dict(db.execute("SELECT cusip, COUNT(DISTINCT cik) FROM pos WHERE putcall = '' AND kind = 'SH' AND sh > 0 GROUP BY cusip"))
    out = {}
    for c, (issuer, cls) in named.items():
        t = by_cusip.get(c)
        if not t or held.get(c, 0) < min_holders or not common_like(cls):
            continue
        key = succession_key(issuer)
        theirs = set(namekey(ticker_names.get(t) or "").split())
        if not key or not theirs or theirs & set(namekey(issuer).split()):
            continue
        cands = by_key.get(key) or set()
        if len(cands) == 1 and t not in cands:
            out[c] = next(iter(cands))
    return out


def names_now(db, P, ident, us=None, min_holders=20):
    """{name key: ticker}: how filers write the issuer of each US-listed ordinary share they hold now - what an older
    quarter's unnamed CUSIP is matched against. A name two tickers share (two share classes) is left out."""
    named = labels(db)
    seen = {}
    q = "SELECT cusip, COUNT(*) FROM pos WHERE period = ? AND putcall = '' AND kind = 'SH' AND sh > 0 GROUP BY cusip"
    for cusip, n in db.execute(q, (P,)):
        t = ident.get(cusip) or ""
        if not t or t.startswith("#") or n < min_holders or (us is not None and t not in us) or not common_like(named[cusip][1]):
            continue
        key = succession_key(named[cusip][0])
        if key:
            seen.setdefault(key, set()).add(t)
    return {k: next(iter(v)) for k, v in seen.items() if len(v) == 1}


def successions(db, period, by_cusip, names, min_holders=20, us=None):
    """{cusip: ticker} for the CUSIPs of an older quarter that the reference names no US listing for today and that are
    a company's earlier identifier (a redomicile, a reorganisation: Exxon Mobil's shares before 2026, which today's
    reference knows only under the company's Frankfurt listing). All of these must hold: ordinary shares; held by at
    least twenty filers; under the name filers write for one US ticker now; in a quarter where that ticker's present
    CUSIP is held by next to nobody; and no other such CUSIP of that name comes near. `us` = the tickers that are US
    listings (default: every ticker the reference gives)."""
    named = labels(db)
    held = dict(db.execute("SELECT cusip, COUNT(*) FROM pos WHERE period = ? AND putcall = '' AND kind = 'SH' AND sh > 0 GROUP BY cusip", (period,)))
    home = lambda c: c in by_cusip and (us is None or by_cusip[c] in us)       # noqa: E731
    present = {}
    for c, n in held.items():
        if home(c):
            present[by_cusip[c]] = present.get(by_cusip[c], 0) + n
    found = {}
    for c, n in held.items():
        if home(c) or n < min_holders or not common_like(named[c][1]):
            continue
        t = names.get(succession_key(named[c][0]))
        if t and present.get(t, 0) <= max(2, 0.05 * n):
            found.setdefault(t, []).append((n, c))
    out = {}
    for t, cands in found.items():
        cands.sort(reverse=True)
        if len(cands) == 1 or cands[0][0] >= 5 * cands[1][0]:
            out[cands[0][1]] = t
    return out


def identities(db, P, P0, by_cusip, us=None):
    """({cusip: ident}, merged). A security named by its CUSIP is its ticker; any other is kept under its own CUSIP
    ('#' + CUSIP, never published). Two CUSIPs are one security - and both take the US ticker - when they carry the
    same company name, both read as ordinary shares, at most one of them is a US listing, and either
      (a) the filers price them the same in a quarter both appear in (holders are part-way through a CUSIP change), or
      (b) one is gone this quarter and the other first appears in it (a redomicile, a spin-off's new CUSIP).
    `us` = the tickers that are US listings (default: every ticker given)."""
    info = {}
    named = labels(db)
    q = "SELECT cusip, period, COUNT(*) FROM pos WHERE putcall = '' AND kind = 'SH' AND sh > 0 GROUP BY cusip, period"
    for cusip, period, n in db.execute(q):
        s = info.setdefault(cusip, {"issuer": named[cusip][0], "cls": named[cusip][1], "h": {}, "px": {}})
        s["h"][period] = n
    for period, cusip, p, n in db.execute("SELECT period, cusip, p, n FROM px"):
        if cusip in info:
            info[cusip]["px"][period] = p
    ident = {c: (by_cusip[c] if c in by_cusip else "#" + c) for c in info}
    for (cusip,) in db.execute("SELECT DISTINCT cusip FROM pos"):
        ident.setdefault(cusip, by_cusip[cusip] if cusip in by_cusip else "#" + cusip)
    is_us = lambda c: c in by_cusip and (us is None or by_cusip[c] in us)      # noqa: E731
    groups = {}
    for c, s in info.items():
        if common_like(s["cls"]) and max(s["h"].values()) >= 3:
            groups.setdefault(namekey(s["issuer"]).replace(" ", ""), []).append(c)
    merged = []
    for key, members in groups.items():
        if len(members) < 2 or not key:
            continue
        named = [c for c in members if is_us(c)]
        if len(named) > 1:
            continue                                               # two US listings under one name are two share classes
        target = named[0] if named else max(members, key=lambda c: (info[c]["h"].get(P, 0), info[c]["h"].get(P0, 0)))
        t = info[target]
        for c in members:
            if c == target:
                continue
            s = info[c]
            same = False
            for per in (P, P0):
                if s["px"].get(per) and t["px"].get(per) and s["h"].get(per, 0) >= 3 and t["h"].get(per, 0) >= 3 and 0.9 <= s["px"][per] / t["px"][per] <= 1.1:
                    same = True
            gone = s["h"].get(P, 0) <= max(2, 0.05 * s["h"].get(P0, 0)) and s["h"].get(P0, 0) >= 3
            arrived = t["h"].get(P0, 0) <= max(2, 0.05 * t["h"].get(P, 0)) and t["h"].get(P, 0) >= 3
            if same or (gone and arrived):
                ident[c] = ident[target]
                merged.append((no_ids(s["issuer"]), ident[target] if not ident[target].startswith("#") else no_ids(t["issuer"])))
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
    """The ratio now / before that continuing holders share when it is not 1 (a split, a stock dividend) - else None.
    Most holders trade around a split, so the test is where the ratios gather: at least three in ten sit within 5% of
    the median ratio, and three times as many as sit at 1. A ratio within 2% of a simple one (4, 25, 1/10, 3/2) is it."""
    ratios = [a / b for a, b in pairs if a > 0 and b > 0]
    if len(ratios) < SPLIT_MIN_HOLDERS:
        return None
    r = statistics.median(ratios)
    if abs(r - 1.0) < SPLIT_MIN_MOVE and abs(1.0 / r - 1.0) < SPLIT_MIN_MOVE:
        return None
    near_r = sum(1 for x in ratios if abs(x / r - 1.0) <= SPLIT_BAND)
    near_1 = sum(1 for x in ratios if abs(x - 1.0) <= SPLIT_BAND)
    if near_r < SPLIT_AGREE * len(ratios) or near_r < SPLIT_OVER_ONE * max(near_1, 1):
        return None
    nice = min(NICE, key=lambda v: abs(v / r - 1.0))
    return nice if abs(nice / r - 1.0) <= 0.02 else r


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
    s["value_before"] = s["shares_before"] * p
    s["pct_out"] = round(100.0 * s["shares"] / shares_out, 2) if shares_out and 0 < s["shares"] <= 1.2 * shares_out else None
    # nearly nobody held it the quarter before: a new listing (an IPO, a spin-off handed to holders); nearly nobody
    # holds it now: gone (acquired, delisted). Neither is a quarter of buying or selling.
    s["life"] = None
    if s["holders"] >= LIFE_MIN and s["holders_before"] <= max(2, LIFE_SHARE * s["holders"]):
        s["life"] = "new listing"
    elif s["holders_before"] >= LIFE_MIN and s["holders"] <= max(2, LIFE_SHARE * s["holders_before"]):
        s["life"] = "gone"
    return s, holders, aside


def tops(holders, price, life=None):
    """(largest holders, largest buyers, largest sellers) as [(cik, now, before, delta)] - rows a page can print.
    A new listing has no buyers and a security that is gone no sellers: its holders received it, or were paid out."""
    held = heapq.nlargest(TOP_HOLDERS, (h for h in holders if h[1] > 0), key=lambda h: h[1])
    if life:
        return held, [], []
    buys = heapq.nlargest(TOP_MOVERS, (h for h in holders if h[4] and h[3] > 0), key=lambda h: h[3])
    sells = heapq.nsmallest(TOP_MOVERS, (h for h in holders if h[4] and h[3] < 0), key=lambda h: h[3])
    return held, buys, sells


def status(now, before, delta, comparable, life=None):
    if life == "new listing" and now > 0 and before <= 0:
        return "new listing"
    if life == "gone" and now <= 0:
        return "gone"
    if not comparable:
        return "first report" if now > 0 else "stopped filing"
    if before <= 0:
        return "new"
    if now <= 0:
        return "closed"
    if delta == 0:
        return "unchanged"
    return "added" if delta > 0 else "cut"


SP500_FUNDS = ("SPY", "IVV", "VOO", "SPYM", "SPLG")        # SPLG became SPYM in 2025


def together(rows, period_price):
    """Several securities as one: rows = [(ident, cik, now, before restated, delta, comparable)] -> the row a board prints.
    A manager that moved from one S&P 500 fund to another neither opened nor closed the S&P 500."""
    by = {}
    for ident, cik, a, b2, delta, cmp_ in rows:
        p = period_price.get(ident) or 0.0
        m = by.setdefault(cik, [0.0, 0.0, 0.0, bool(cmp_)])
        m[0] += a * p
        m[1] += b2 * p
        m[2] += delta * p
    out = {"h": 0, "hb": 0, "new": 0, "closed": 0, "add": 0, "cut": 0, "flat": 0, "first": 0, "val": 0.0, "valb": 0.0, "buy": 0.0, "sell": 0.0}
    for now, before, delta, cmp_ in by.values():
        out["h"] += now > 0
        out["hb"] += before > 0
        out["val"] += now
        out["valb"] += before
        if not cmp_:
            out["first"] += now > 0
            continue
        out["buy" if delta > 0 else "sell"] += abs(delta)
        k = "new" if before <= 0 and now > 0 else "closed" if now <= 0 and before > 0 else "flat" if abs(delta) <= FLAT * before else "add" if delta > 0 else "cut"
        out[k] += 1
    out["net"] = out["buy"] - out["sell"]
    return {k: (int(round(v)) if isinstance(v, float) else v) for k, v in out.items()}
