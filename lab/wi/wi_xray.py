"""wi_xray - what every registered fund really holds, counted from the SEC's own data sets. Pure: works on open zip files, no network, no clock.

N-PORT (each fund's full list, quarterly) -> per fund: percent of assets by kind of security, credit rating tier, Treasury maturity,
country, sector, industry and theme; private companies it owns; its monthly returns. N-CEN -> closed-end funds' yearly cost.
Prospectus data sets -> mutual fund classes' yearly cost. CUSIPs are used to match and never leave this module's private inputs."""
import csv
import io
import re
import zipfile
from collections import defaultdict

from wi_things import EM, FRONTIER

EMSET = frozenset(EM) | frozenset(FRONTIER)
RICH = frozenset("CA GB FR DE IT ES NL BE AT FI IE PT LU CH SE NO DK JP AU NZ SG HK IL KR XX".split()) - {"XX"}
DROP = frozenset("INC INCORPORATED CORP CORPORATION CO COMPANY LTD LIMITED PLC SA NV AG THE NEW DEL COM COMMON STOCK SHS SHARES SHARE ORD ORDINARY CLASS CL A B C HOLDING HOLDINGS HLDGS HLDG GROUP "
                 "SPONSORED ADR ADS SPON GDR REIT TRUST LP LLC PJSC BHD TBK PT SE SPA AB ASA OYJ KK CV SAB DE KGAA GMBH REG NVDR PREF PFD CORPORATE CLA CLB PLC. LIMITED.".split())


SHELL = frozenset("US KY BM VG LU NL IE JE GG IM MH PA LR CY CW".split())
PRIV_CUT = re.compile(r"\b(SER(IES)?|CVT|CONV(ERTIBLE)?|PFD|PREF(ERRED)?|PP|COMMON|COM|STOCK|STK|CLASS|CL|UNITS?|SHARES|SHS|WARRANTS?|WTS?|PIPE|SR|SENIOR|EARN|ESCROW|RIGHTS?|SAFE|NOTE|PRIVATE|PERP|SAR|RSU|ORD(INARY)?)\b.*$", re.I)
PRIV_END = re.compile(r"[\s,.\-(/]*\b(INC|LLC|LTD|LIMITED|PBC|CORP|CORPORATION|CO|PLC|LP|HOLDINGS?|HOLDCO|GROUP|INCORPORATED|COMPANY|TECHNOLOGIES INC|SA|AG|GMBH|BV|PTE|THE)\b[\s,.]*$", re.I)
PRIV_FIX = {"SPACE EXPLORATION TECHNOLOGIES": "SpaceX", "SPACE EXPLORATION": "SpaceX", "SPACEX": "SpaceX", "OPENAI": "OpenAI", "OPENAI GROUP": "OpenAI", "OPENAI GLOBAL": "OpenAI", "BYTEDANCE": "ByteDance (TikTok)", "DOUYIN": "ByteDance (TikTok)",
            "XAI": "xAI", "X.AI": "xAI", "ANTHROPIC": "Anthropic", "DATABRICKS": "Databricks", "WAYMO": "Waymo", "STRIPE": "Stripe", "STRIPE GLOBAL": "Stripe"}


def private_name(s):
    """one name for a private company however the funds spell its share class; None when there is no name in it"""
    s = PRIV_CUT.sub("", str(s or "").strip())
    for _ in range(3):
        s = PRIV_END.sub("", s).strip(" ,.-(/")
    if len(s) < 3 or s.upper() in ("N/A", "NONE", "NA"):
        return None
    k = s.upper()
    return PRIV_FIX.get(k) or (s if s != k else " ".join(w if len(w) < 3 else w.capitalize() for w in s.split()))


class Bad(Exception):
    pass


def namekey(s):
    s = re.sub(r"\(.*?\)", " ", str(s or "").upper().replace("&", " AND ").replace("'", ""))
    w = [x for x in re.sub(r"[^A-Z0-9 ]", " ", s).split() if x not in DROP]
    return " ".join(w[:4])


def num(x):
    try:
        v = float(x)
        return v if v == v and abs(v) != float("inf") else None
    except (TypeError, ValueError):
        return None


MON = {m: "%02d" % (i + 1) for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split())}


def iso(s):
    """31-MAY-2026, 2026-05-31 or 20260531 -> 2026-05-31"""
    s = str(s or "").strip().upper()
    m = re.match(r"^(\d{1,2})-([A-Z]{3})-(\d{4})$", s)
    if m and m.group(2) in MON:
        return "%s-%s-%02d" % (m.group(3), MON[m.group(2)], int(m.group(1)))
    if re.match(r"^\d{4}-\d{2}-\d{2}", s):
        return s[:10]
    if re.match(r"^\d{8}$", s):
        return "%s-%s-%s" % (s[:4], s[4:6], s[6:])
    return None


class RangeFile(io.RawIOBase):
    """a seekable file over get(start, end) -> bytes, so one small table can be read out of a 450 MB archive."""

    def __init__(self, size, get, block=4 << 20):
        self.size, self.get, self.block, self.pos, self.cache = size, get, block, 0, {}

    def readable(self):
        return True

    def seekable(self):
        return True

    def seek(self, off, whence=0):
        self.pos = off if whence == 0 else self.pos + off if whence == 1 else self.size + off
        return self.pos

    def tell(self):
        return self.pos

    def readinto(self, buf):
        n = min(len(buf), self.size - self.pos)
        if n <= 0:
            return 0
        k = self.pos // self.block
        if k not in self.cache:
            if len(self.cache) > 6:
                self.cache.pop(next(iter(self.cache)))
            a = k * self.block
            self.cache[k] = self.get(a, min(self.size, a + self.block) - 1)
        off = self.pos - k * self.block
        part = self.cache[k][off:off + n]
        buf[:len(part)] = part
        self.pos += len(part)
        return len(part)


def table(zf, stem):
    want = stem.upper()
    info = next((i for i in zf.infolist() if i.filename.rsplit("/", 1)[-1].upper().rsplit(".", 1)[0] == want), None)
    if info is None:
        raise Bad("no table %s" % stem)
    f = io.TextIOWrapper(zf.open(info), encoding="utf-8", errors="replace", newline="")
    head = [h.strip().upper() for h in f.readline().rstrip("\r\n").split("\t")]
    n = len(head)

    def rows():
        for line in f:
            p = line.rstrip("\r\n").split("\t")
            if len(p) == n:
                yield p
    return {h: i for i, h in enumerate(head)}, rows()


def filings(zf):
    """the newest filing of each fund: {accession: {"id","n","reg","cik","asof","net","gross","debt"}}"""
    h, rows = table(zf, "SUBMISSION")
    sub = {p[h["ACCESSION_NUMBER"]]: (iso(p[h["REPORT_DATE"]]) or "", iso(p[h["FILING_DATE"]]) or "") for p in rows}
    h, rows = table(zf, "REGISTRANT")
    reg = {p[h["ACCESSION_NUMBER"]]: (p[h["REGISTRANT_NAME"]].strip(), p[h["CIK"]].strip().lstrip("0")) for p in rows}
    h, rows = table(zf, "FUND_REPORTED_INFO")
    best = {}
    for p in rows:
        a = p[h["ACCESSION_NUMBER"]]
        if a not in sub or not sub[a][0]:
            continue
        rn, cik = reg.get(a, ("", ""))
        sid = p[h["SERIES_ID"]].strip()
        fid = sid or "K" + (cik or namekey(p[h["SERIES_NAME"]]))
        key = sub[a] + (a,)
        if fid in best and key <= best[fid][0]:
            continue
        net, gross = num(p[h["NET_ASSETS"]]), num(p[h["TOTAL_ASSETS"]])
        debt = sum(num(p[h[c]]) or 0.0 for c in ("BORROWING_PAY_WITHIN_1YR", "BORROWING_PAY_AFTER_1YR", "OTHER_PAY_AFTER_1YR", "LIQUIDATION_PREFERENCE") if c in h)
        name = p[h["SERIES_NAME"]].strip()
        best[fid] = (key, {"id": fid, "n": (rn if not sid or name.upper() in ("", "N/A") else name)[:90], "reg": rn[:60], "cik": cik, "asof": sub[a][0], "net": net, "gross": gross,
                           "debt": round(debt) if debt else 0, "acc": a})
    return {v[1]["acc"]: v[1] for v in best.values()}


def months_back(d, k):
    y, m = int(d[:4]), int(d[5:7]) - k
    while m < 1:
        y, m = y - 1, m + 12
    return "%04d-%02d" % (y, m)


def monthly(zf, keep=None):
    """{class id: {"YYYY-MM": percent}} from one archive; three months a filing. keep = class ids wanted (None = all)."""
    h, rows = table(zf, "SUBMISSION")
    rep = {p[h["ACCESSION_NUMBER"]]: iso(p[h["REPORT_DATE"]]) for p in rows}
    h, rows = table(zf, "MONTHLY_TOTAL_RETURN")
    out = {}
    for p in rows:
        c, d = p[h["CLASS_ID"]].strip(), rep.get(p[h["ACCESSION_NUMBER"]])
        if keep is not None and c not in keep:
            continue
        if not c:
            c = "A:" + p[h["ACCESSION_NUMBER"]]
        if not d:
            continue
        for i in (1, 2, 3):
            v = num(p[h["MONTHLY_TOTAL_RETURN%d" % i]])
            if v is not None and -95 < v < 300:
                out.setdefault(c, {})[months_back(d, 3 - i)] = v
    return out


def monthly_by_fund(zf, funds, class_of):
    """monthly returns keyed by fund id. funds = filings(zf); class_of = {fund id: class id to use} (a fund with no class uses its own row)"""
    h, rows = table(zf, "MONTHLY_TOTAL_RETURN")
    got, exact = {}, set()
    for p in rows:
        f = funds.get(p[h["ACCESSION_NUMBER"]])
        if not f:
            continue
        fid, c = f["id"], p[h["CLASS_ID"]].strip()
        want = class_of.get(fid)
        if fid in exact or (fid in got and c != want):
            continue
        r = {}
        for i in (1, 2, 3):
            v = num(p[h["MONTHLY_TOTAL_RETURN%d" % i]])
            if v is not None and -95 < v < 300:
                r[months_back(f["asof"], 3 - i)] = v
        if r:
            got[fid] = r
            if c == want:
                exact.add(fid)
    return got


UST_BUCKETS = ((1, "np:ust:0-1"), (3, "np:ust:1-3"), (7, "np:ust:3-7"), (10, "np:ust:7-10"), (20, "np:ust:10-20"), (999, "np:ust:20+"))


def bucket(years):
    return next(k for top, k in UST_BUCKETS if years <= top + 0.02)


def years_between(a, b):
    return (int(b[:4]) - int(a[:4])) + (int(b[5:7]) - int(a[5:7])) / 12.0 + (int(b[8:10]) - int(a[8:10])) / 365.0


def of_all_it_owns(x):
    """a filing states every line against net assets, so a fund that borrows adds to 140 percent: turned into parts of all it owns, as funds publish it"""
    own = sum(v for k, v in x.items() if k.startswith("np:") and k not in ("np:cash", "np:deriv", "np:dmbond"))
    return {k: v * 100.0 / own for k, v in x.items()} if own > 104 else dict(x)


def xray(zf, rating, by_cusip, by_name, themes, progress=lambda m: None):
    """-> (funds {id: {...,"x": {exposure: pct}}}, private [{"name","funds":[[id,pct]],"value"}])
    rating {cusip: tier}; by_cusip {cusip: (ticker, sector, industry)}; by_name {namekey: (ticker, sector, industry, country)};
    themes {theme id: set of tickers and name keys}."""
    funds = filings(zf)
    progress("%d funds" % len(funds))
    try:
        h, rows = table(zf, "CONVERTIBLE_SECURITY_CURRENCY")
        conv = {p[h["HOLDING_ID"]] for p in rows}
    except Bad:
        conv = set()
    in_theme = defaultdict(list)
    for tid, names in themes.items():
        for n in names:
            in_theme[n].append("th:" + tid)
    h, rows = table(zf, "FUND_REPORTED_HOLDING")
    ia, ih, ic, inm, itl, ip, iy, ik, it, ico, ir, il, iv = (h[c] for c in (
        "ACCESSION_NUMBER", "HOLDING_ID", "ISSUER_CUSIP", "ISSUER_NAME", "ISSUER_TITLE", "PERCENTAGE", "PAYOFF_PROFILE", "ASSET_CAT", "ISSUER_TYPE", "INVESTMENT_COUNTRY",
        "IS_RESTRICTED_SECURITY", "FAIR_VALUE_LEVEL", "CURRENCY_VALUE"))
    ust, priv, cache, n = {}, {}, {}, 0
    X = {a: defaultdict(float) for a in funds}
    for p in rows:
        a = p[ia]
        x = X.get(a)
        if x is None:
            continue
        n += 1
        w = num(p[ip])
        if not w or abs(w) > 400:
            continue
        if p[iy].strip().lower() == "short":
            x["short"] += abs(w)
            continue
        cat, typ, cc = p[ik], p[it], p[ico].strip().upper()
        cusip = p[ic].strip().upper()
        if cat in ("EC", "EP"):
            key = (cusip, p[inm])
            who = cache.get(key)
            if who is None:
                nk = namekey(p[inm])
                bc, bn = by_cusip.get(cusip), by_name.get(nk)
                hit = bc or (bn[:3] if bn else None)
                ks = []
                if hit:
                    ks = [k for k in ("sec:" + (hit[1] or "").replace(" ", "_") if hit[1] else None, "ind:" + (hit[2] or "").replace(" ", "_") if hit[2] else None) if k]
                ks += list(dict.fromkeys(in_theme.get(hit[0], []) + in_theme.get(nk, []))) if hit else list(in_theme.get(nk, []))
                hq = (bc[3] if bc and len(bc) > 3 and bc[3] else bn[3] if bn else None)
                who = cache[key] = (ks, nk, hq, bool((bc or bn or ("",))[0]))
            x["np:pref" if cat == "EP" else "np:stock"] += w
            for k in who[0]:
                x[k] += w
            if cc in SHELL and who[2]:                    # where it is run from, not where it is registered or listed
                cc = who[2]
            if cc:
                x["ctry:" + cc] += w
            if p[il].strip() == "3" and p[ir].strip().upper() == "Y" and w > 0.01 and who[1] and not who[3]:
                pk = private_name(p[inm])
                if not pk:
                    continue
                q = priv.setdefault(pk, {"name": pk, "f": defaultdict(float), "v": 0.0})
                q["f"][funds[a]["id"]] += w
                q["v"] += num(p[iv]) or 0.0
            continue
        if cat in ("DBT", "LON", "ABS-CBDO", "ABS-O", "ABS-MBS", "SN", "ABS-APCP"):
            tier = rating.get(cusip)
            if tier:
                x["r:" + tier] += w
            if p[ih] in conv:
                x["np:conv"] += w
            elif cat == "LON" and typ != "MUN":
                x["np:loan"] += w
            elif cat == "ABS-CBDO":
                x["np:clo"] += w
            elif cat == "ABS-MBS":
                x["np:mbs" if typ in ("USGSE", "USGA") else "np:pmbs"] += w
            elif cat in ("ABS-O", "ABS-APCP"):
                x["np:abs"] += w
            elif typ == "MUN":
                x["np:muni"] += w
            elif typ == "UST":
                t = (p[inm] + " " + p[itl]).upper()
                if "INFLATION" in t or "TIPS" in t or "INDEX LINKED" in t or "INDEXED" in t:
                    x["np:tips"] += w
                else:
                    ust[p[ih]] = (a, w)
            elif cc and cc != "US" and cc in EMSET:
                x["np:embond"] += w
            else:
                x["np:corp" if typ == "CORP" else "np:gov"] += w
                if cc and cc != "US" and cc in RICH:
                    x["np:dmbond"] += w
        elif cat in ("STIV", "RA"):
            x["np:cash"] += w
        elif cat.startswith("D"):
            x["np:deriv"] += abs(w)
    progress("%d lines, %d Treasuries" % (n, len(ust)))
    h, rows = table(zf, "DEBT_SECURITY")
    a, b = h["HOLDING_ID"], h["MATURITY_DATE"]
    for p in rows:
        u = ust.get(p[a])
        if u:
            d = iso(p[b])
            y = years_between(funds[u[0]]["asof"], d) if d else 0.0
            X[u[0]][bucket(max(y, 0.0))] += u[1]
    out = {}
    for acc, f in funds.items():
        f = dict(f)
        f.pop("acc")
        f["x"] = {k: round(v, 2) for k, v in of_all_it_owns(X[acc]).items() if v >= 0.05}
        out[f["id"]] = f
    pv = []
    for q in priv.values():
        if len(q["f"]) >= 3 and q["v"] >= 2e7:
            pv.append({"name": q["name"], "funds": sorted(([k, round(v, 3)] for k, v in q["f"].items()), key=lambda r: -r[1])[:60], "value": round(q["v"]), "n": len(q["f"])})
    pv.sort(key=lambda r: -r["value"])
    return out, pv


def cef_costs(zf):
    """{cik: {"mgmt","cost","nav","asof"}} of closed-end funds from one N-CEN archive (yearly percent of net assets, interest on borrowing included)"""
    h, rows = table(zf, "SUBMISSION")
    rep = {p[h["ACCESSION_NUMBER"]]: iso(p[h.get("REPORT_ENDING_PERIOD", h.get("REPORT_DATE", 0))]) for p in rows}
    h, rows = table(zf, "REGISTRANT")
    reg = {p[h["ACCESSION_NUMBER"]]: p[h["CIK"]].strip().lstrip("0") for p in rows}
    h, rows = table(zf, "FUND_REPORTED_INFO")
    out = {}
    for p in rows:
        c, a = num(p[h["NET_OPERATING_EXPENSES"]]), p[h["ACCESSION_NUMBER"]]
        if c and 0.01 < c < 25 and reg.get(a) and p[h["SERIES_ID"]].strip()[:1] != "S":
            out[reg[a]] = {"mgmt": num(p[h["MANAGEMENT_FEE"]]), "cost": round(c, 2), "asof": rep.get(a)}
    return out


def class_costs(zf):
    """{class id: (yearly cost percent, date)} from one prospectus data set (net of waivers where the fund states it)"""
    h, rows = table(zf, "num")
    out = {}
    for p in rows:
        tag = p[h["TAG"]]
        if tag not in ("ExpensesOverAssets", "NetExpensesOverAssets"):
            continue
        c, v = p[h["CLASS"]].strip(), num(p[h["VALUE"]])
        if not c or v is None or not 0 <= v < 0.2:
            continue
        rank = (p[h["DDATE"]], tag == "NetExpensesOverAssets")
        if c not in out or rank >= out[c][1]:
            out[c] = (round(v * 100, 3), rank)
    return {c: (v, r[0]) for c, (v, r) in out.items()}


INSTITUTIONAL = re.compile(r"\b(R-?[1-6]|Class R\d?|Institutional|Instl|Inst\b|I-?[23]\b|Class [IYZFKSW]\b|Class F-?[123]|Class 529|529|Advisor|Class M|Class T|Class C|Class B|Service|Administrative|Admin|"
                           r"Retirement|Private|Series [IVX]+|Class E\b|Class N\b|Class P\b|Class Q|Class X|Class V|Separate|Variable|Portfolio Class|Plan)\b", re.I)


def class_table(text):
    """{series id: [(class id, class name, ticker)]} from the SEC's yearly series and class list; closed or tickerless classes left out"""
    out = defaultdict(list)
    for r in csv.DictReader(io.StringIO(text.lstrip("\ufeff"))):
        t = (r.get("Class Ticker") or "").strip().upper()
        if t and re.match(r"^[A-Z]{3,5}$", t):
            out[(r.get("Series ID") or "").strip()].append(((r.get("Class ID") or "").strip(), (r.get("Class Name") or "").strip(), t))
    return out


def retail_class(classes, cost):
    """the class a small buyer is most likely offered: not an institutional, retirement or adviser class, then the cheapest; else the cheapest of all"""
    if not classes:
        return None
    free = lambda c: (cost.get(c[0]) or (9.0,))[0] < 0.005 and "zero" not in c[1].lower()                      # noqa: E731  no fee = sold only inside the family's own trusts
    open_ = [c for c in classes if not INSTITUTIONAL.search(c[1]) and not free(c)] or [c for c in classes if not free(c)] or list(classes)
    return min(open_, key=lambda c: ((cost.get(c[0]) or (9.0,))[0], c[2]))
