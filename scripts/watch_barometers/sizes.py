"""sizes - the NYSE's US indexes by company size and sector, the S&P 500's industries and the property trusts by kind, rebuilt from every
company's own closes and market value since 1998 (his rows ICE:ICE5TC, SP:SP500AIRL, FTSE:FN15 and their like, which no free feed carries).

Each month the companies are ranked by market value as it stood at the last month end, the wanted ones are held in proportion to it
until the next month end, and failed companies stay in until their last close: nothing is picked with hindsight. Dividends are left
out. The rebuilt line tracks the publisher's index and is not it; the page says so. One big read a month, a few closes a day after."""
from __future__ import annotations

import re

import numpy as np

import grid as G
import store as ST
from breadth import SECTOR, rolling

SIZE = {"5": (0, 500, "the 500 largest"), "T9": (0, 900, "the 900 largest"), "1": (0, 1000, "the 1,000 largest"), "15": (0, 1500, "the 1,500 largest"), "3K": (0, 3000, "the 3,000 largest"),
        "2K": (1000, 3000, "numbers 1,001 to 3,000 by size of"), "25": (500, 3000, "numbers 501 to 3,000 by size of"), "M4": (500, 900, "numbers 501 to 900 by size of"),
        "M8": (200, 1000, "numbers 201 to 1,000 by size of"), "S6": (900, 1500, "numbers 901 to 1,500 by size of"), "M1": (500, 1500, "numbers 501 to 1,500 by size of")}
WHOLE = {"T1": (0, 100, "the 100 largest"), "T2": (0, 200, "the 200 largest"), "T5": (0, 50, "the 50 largest"), "T9": SIZE["T9"], "1K": SIZE["1"], "15": SIZE["15"], "3K": SIZE["3K"], "2K": SIZE["2K"],
         "25": SIZE["25"], "M4": SIZE["M4"], "M8": SIZE["M8"], "S6": SIZE["S6"], "M1": SIZE["M1"]}
ICE = {"IN": "SI", "HC": "SV", "CS": "SP", "CD": "SY", "MT": "SB", "UT": "SU", "FN": "SF", "RE": "SS", "EN": "SE", "TC": "SK", "MC": "SL"}
SAY = {v: k.lower() for k, v in SECTOR.items()}
KIND = {                                                 # S&P 500 industries by Sharadar's names for them
    "INRG": "REIT - Industrial", "INRE": "REIT - Industrial", "IREI": "REIT - Industrial", "HRRG": "REIT - Hotel & Motel", "HRRX": "REIT - Hotel & Motel", "RESR": "REIT - Residential",
    "MRRX": "REIT - Residential", "RTLG": "REIT - Retail", "TMBR": "REIT - Specialty|Lumber & Wood Production", "EEIC": "Electronic Components|Scientific & Technical Instruments|Electronics & Computer Distribution",
    "MEDI": "Advertising Agencies|Broadcasting|Publishing|Entertainment", "ADVT": "Advertising Agencies", "BLDG": "Building Products & Equipment", "AIRF": "Integrated Freight & Logistics", "AIRL": "Airlines",
    "BRRE": "Internet Retail", "INTL": "Internet Retail", "CENG": "Engineering & Construction", "CMAT": "Building Materials", "CMEQ": "Farm & Heavy Construction Machinery",
    "CPSX": "Consulting Services|Staffing & Employment Services|Waste Management|Specialty Business Services|Security & Protection Services", "DSTR": "Industrial Distribution|Food Distribution|Medical Distribution",
    "HEVQ": "Electrical Equipment & Parts|Specialty Industrial Machinery", "HFRE": "Home Improvement Retail|Furnishings Fixtures & Appliances", "HRCL": "Resorts & Casinos|Lodging|Travel Services",
    "HRES": "Staffing & Employment Services", "IPPE": "Utilities - Independent Power Producers", "ITCS": "Information Technology Services", "LEIS": "Leisure", "MOVI": "Entertainment",
    "ODFS": "Banks - Diversified|Financial Conglomerates|Insurance - Diversified", "RATR": "Trucking|Integrated Freight & Logistics|Railroads", "RCON": "Consulting Services", "TRAD": "Industrial Distribution|Rental & Leasing Services",
    "TPPS": "Credit Services", "TRUK": "Trucking", "TRUC": "Trucking|Rental & Leasing Services"}
TRUST = {"FN10": "REIT - Diversified", "FN11": "REIT - Healthcare Facilities", "FN13C": "REIT - Industrial|REIT - Office", "FN15": "REIT - Office", "FN17": "REIT - Residential", "FN18": "REIT - Residential",
         "FN19": "REIT - Residential", "FN191": "REIT - Residential", "FN20": "REIT - Retail", "FN20C": "REIT - Retail", "FN21": "REIT - Retail", "FN24": "REIT - Hotel & Motel", "FN32": "REIT - Specialty",
         "FN42": "REIT - Mortgage", "FN12": "REIT - Industrial", "FNR5": "REIT - (?!Mortgage).*"}
HIGH = {"P": None, "J": "SU", "B": "SB", "R": "SS", "T": "SE", "K": "SK", "I": "SI", "S": "SV", "Y": "SY", "F": "SF", "M": "SP", "L": "SL"}
KEEP = "watch-barometers/v1/sizes.json"


def plan(ids):
    """{row: (first rank, last rank, sector or None, industry pattern or None, capped, S&P 500 members only, in words)}"""
    out = {}
    for s in ids:
        m = re.match(r"^ICE:ICE(5|1|15|3K|2K|25|M4|M8|S6|M1|T9)(C?)(IN|HC|CS|CD|MT|UT|FN|RE|EN|TC|MC)T?$", s)
        if m:
            a, z, w = SIZE[m.group(1)]
            sec = ICE[m.group(3)]
            out[s] = (a, z, sec, None, bool(m.group(2)), False, "%s among %s US companies, by market value%s" % (SAY[sec], w, ", none above a tenth" if m.group(2) else ""))
            continue
        m = re.match(r"^ICE:ICEUS(T1|T2|T5|T9|1K|15|3K|2K|25|M4|M8|S6|M1)K?T?$", s)
        if m:
            a, z, w = WHOLE[m.group(1)]
            out[s] = (a, z, None, None, False, False, "%s US companies, by market value" % w)
            continue
        m = re.match(r"^SP:SP500([A-Z]{4})$", s)
        if m and m.group(1) in KIND:
            out[s] = (0, 10 ** 6, None, KIND[m.group(1)], False, True, "S&P 500 members (of each month) in " + KIND[m.group(1)].replace("|", ", ").lower())
            continue
        k = s[5:].replace(".TR", "") if s.startswith("FTSE:") else ""
        if k in TRUST:
            out[s] = (0, 10 ** 6, None, TRUST[k], False, False, "US property trusts: " + re.sub(r"\(.*", "all but mortgage", TRUST[k]).replace("|", ", ").replace("REIT - ", ""))
    for s in ("ICE:ICE5HHS", "ICE:ICE5HBP"):
        if s in ids:
            p = "Medical Devices|Medical Instruments & Supplies|Medical Care Facilities|Healthcare Plans|Medical Distribution" if s.endswith("HHS") else "Biotechnology|Drug Manufacturers.*"
            out[s] = (0, 500, None, p, False, False, ("equipment and services" if s.endswith("HHS") else "medicines and biotech") + " companies among the 500 largest US companies, by market value")
    return out


def capped(w, most=.1):
    """Weights (groups x companies) with no company above `most`; what is cut goes to the others."""
    w = w / np.maximum(w.sum(1, keepdims=True), 1e-12)
    for _ in range(12):
        over = w > most
        if not over.any():
            break
        room = np.where(over, 0, w)
        cut = np.where(over, w - most, 0).sum(1, keepdims=True)
        w = np.where(over, most, w) + room / np.maximum(room.sum(1, keepdims=True), 1e-12) * cut
    return w / np.maximum(w.sum(1, keepdims=True), 1e-12)


def weights(pl, mc, sector, industry, member):
    """mc: market value at the month end (nan: not trading). Returns groups x companies, each row adding to one (or to nothing)."""
    ok = np.isfinite(mc) & (mc > 0)
    order = np.argsort(-np.where(ok, mc, -1), kind="stable")
    rank = np.empty(len(mc), int)
    rank[order] = np.arange(len(mc))
    W = np.zeros((len(pl), len(mc)))
    for i, (a, z, sec, ind, cap, sp, _) in enumerate(pl.values()):
        k = ok & (rank >= a) & (rank < z)
        if sp:
            k &= member
        if sec:
            k &= sector == sec
        if ind:
            k &= industry[ind]
        if k.any():
            w = np.where(k, mc, 0)
            W[i] = capped(w[None])[0] if cap and k.sum() >= 12 else w / w.sum()
    return W


def chain(P, days, ends, pl, L=None, marks=None):
    """The levels of every group. ends: [(column of a month end, weights matrix or a call that makes it)], each held until the next one. marks: a list that gets the levels at each end. L: levels at the first
    end (100 when new). Returns (columns, levels [group, column], levels at the last end)."""
    L = np.full(len(pl), 100.0) if L is None else L.copy()
    alive = np.zeros(len(pl), bool)
    cols, out = [], []
    last = {}
    for j, d in enumerate(days):
        last[(d + 5) // 7] = j
    week = np.array(sorted(last.values()))
    for i, (j0, W) in enumerate(ends):
        j1 = ends[i + 1][0] if i + 1 < len(ends) else P.shape[1] - 1
        if j1 <= j0:
            continue
        W = W() if callable(W) else W                        # made when needed: 28 years of them at once fill the machine
        if marks is not None:
            marks.append(L.copy())
        use = np.flatnonzero(W.any(0))
        A = P[use, j0:j1 + 1].astype(np.float64)
        for c in range(1, A.shape[1]):                       # a company that stops trading is held at its last close to the month end
            gone = ~np.isfinite(A[:, c])
            A[gone, c] = A[gone, c - 1]
        with np.errstate(all="ignore"):
            r = A / A[:, :1]
        r = np.clip(np.where(np.isfinite(r), r, 1.0), .05, 8)
        has = W.any(1)
        lv = np.where(has[:, None], W[:, use] @ r, 1.0) * L[:, None]
        alive |= has
        for j in week[(week > j0) & (week <= j1)]:
            cols.append(int(j))
            out.append(np.where(alive & has, lv[:, j - j0], np.nan))
        L = lv[:, -1]
    return np.array(cols, int), np.array(out).T if out else np.zeros((len(pl), 0)), L


def highs(P, days, member, sector, mc):
    """INDEX:FYxx - of the S&P 500 (or a sector), the share of market value standing at its high, or its low, since January."""
    out, yr = {}, np.array([int(G.iso(d)[:4]) for d in days])
    ok = np.isfinite(P)
    up, dn = np.zeros(P.shape, bool), np.zeros(P.shape, bool)
    for y in np.unique(yr):
        k = np.flatnonzero(yr == y)
        a = np.where(ok[:, k], P[:, k], np.nan)
        up[:, k] = ok[:, k] & (a >= np.fmax.accumulate(a, 1))
        dn[:, k] = ok[:, k] & (a <= np.fmin.accumulate(a, 1))
        up[:, k[:5]] = dn[:, k[:5]] = False                  # in the first days of a year every close is a high or a low
    M = np.where(member & ok, mc, 0)
    M = np.where(np.isfinite(M), M, 0)
    for x, sec in HIGH.items():
        m = M if sec is None else np.where((sector == sec)[:, None], M, 0)
        t = m.sum(0)
        with np.errstate(all="ignore"):
            h, l = 100 * np.where(up, m, 0).sum(0) / t, 100 * np.where(dn, m, 0).sum(0) / t
        bad = t <= 0
        h[bad] = l[bad] = np.nan
        out["INDEX:FYH" + x], out["INDEX:FYL" + x], out["INDEX:FYD" + x] = h, l, h - l
    return out


def update(b, ids, today, P, days, allt, doc, full):
    """P: closes [ticker, day] as breadth reads them; days ascending; doc: Sharadar's list of companies."""
    from breadth import members
    from feeds import weekly
    pl = plan(ids)
    if not pl:
        return {"rows": 0}
    c = {n: i for i, n in enumerate(doc.get("columns") or [])}
    info = {r[c["ticker"]]: r for r in doc.get("rows") or [] if r[c["table"]] == "SEP"}
    us = np.array([str((info.get(t) or [None] * 40)[c["category"]] or "").startswith("Domestic Common Stock") and "Secondary" not in str(info[t][c["category"]]) for t in allt])
    sect = np.array([SECTOR.get((info.get(t) or [None] * 40)[c["sector"]], "") for t in allt])
    name = [str((info.get(t) or [None] * 40)[c["industry"]] or "") for t in allt]
    ind = {p: np.array([bool(re.fullmatch(p, x)) for x in name]) for p in {v[3] for v in pl.values() if v[3]}}
    days = [int(d) for d in days]
    st = b.state.get("sizes") or {}
    have = all(s in b.h for s in pl if s in (st.get("L") or {}))
    if full or not st or not have or set(pl) - set(st.get("tried") or []):
        if len(days) < 2000:
            return {"rows": len(pl), "needs": "a full read"}
        mcap = (ST.get("sharadar-bank/m/mcap.json.gz") or {}).get("t") or {}
        ix = {t: i for i, t in enumerate(allt)}
        months = sorted({G.iso(d)[:7] for d in days})
        end = {}
        for j, d in enumerate(days):
            end[G.iso(d)[:7]] = j
        end.pop(months[-1])                                  # the running month has no month end yet
        mi = {m: i for i, m in enumerate(sorted(end))}
        MC = np.full((len(allt), len(mi)), np.nan, np.float32)
        for t, q in mcap.items():
            if t in ix:
                for m, v in q.items():
                    if m in mi and v and v[1]:
                        MC[ix[t], mi[m]] = v[1]
        del mcap
        mem = members([days[end[m]] for m in sorted(end)], allt)
        ends = []
        for m in sorted(end):
            i = mi[m]
            mc = np.where(us & np.isfinite(P[:, end[m]]), MC[:, i], np.nan)
            if np.isfinite(mc).sum() > 1500:
                ends.append((end[m], lambda mc=mc.astype(np.float32), k=mem[:, i]: weights(pl, mc.astype(float), sect, ind, k)))
        at_end = []
        cols, lv, L = chain(P, days, ends, pl, marks=at_end)
        # levels at the last month end, and that month's market values, are all the daily run needs
        j = ends[-1][0]
        base = at_end[-1]
        m = sorted(end)[-1]
        keep = {t: round(float(MC[i, mi[m]]), 2) for t, i in ix.items() if us[i] and np.isfinite(MC[i, mi[m]])}
        ST.put(KEEP, {"end": days[j], "mc": keep}, ST.PRIVATE)
        b.state["sizes"] = {"end": days[j], "L": {s: float(x) for s, x in zip(pl, base)}, "tried": sorted(pl)}
        # new highs and lows by market value, S&P 500 members only
        md = members(days, allt)
        row = np.flatnonzero(md.any(1))
        at = np.array([max(0, mi.get(G.iso(d)[:7], len(mi)) - 1) for d in days])
        hi = highs(P[row], days, md[row], sect[row], MC[row][:, at])
    else:
        old = ST.get(KEEP, ST.PRIVATE) or {}
        if old.get("end") not in days:
            return {"rows": len(pl), "needs": "a full read"}
        j = days.index(old["end"])
        mc = np.array([old["mc"].get(t, np.nan) for t in allt], float)
        md = members(days, allt)
        L = np.array([st["L"].get(s, 100.0) for s in pl])
        cols, lv, _ = chain(P, days, [(j, weights(pl, np.where(us, mc, np.nan), sect, ind, md[:, j]))], pl, L)
        row = np.flatnonzero(md.any(1))
        hi = highs(P[row], days, md[row], sect[row], np.repeat(mc[row][:, None], len(days), 1))
        y0 = next((i for i, d in enumerate(days) if G.iso(d)[:4] == G.iso(days[-1])[:4]), 0)
        hi = {k: np.concatenate([np.full(y0, np.nan), v[y0:]]) for k, v in hi.items()}       # an older year is only partly in the panel
    n = 0

    def put(s, d, v, words, unit):
        nonlocal n
        k = np.isfinite(v)
        d, v = np.asarray(d)[k], np.asarray(v)[k]
        if not len(d):
            return
        if not full and s in b.h and b.m.get(s, {}).get("p") == "jh-sizes":
            d0, v0 = b.h[s]
            k = (d0 + 5) // 7 < (d[0] + 5) // 7
            d, v = np.concatenate([d0[k], d]), np.concatenate([v0[k], v])
        elif len(d) < 60:
            return
        b.h[s] = (d.astype(np.int32), v.astype(np.float64))
        b.m[s] = {"name": words, "unit": unit, "p": "jh-sizes", "via": "sizes", "mode": None, "sp": 7.0, "tried": today}
        n += 1
    D = np.array(days)
    for i, s in enumerate(pl):
        put(s, D[cols], lv[i], pl[s][6][0].upper() + pl[s][6][1:] + " (JustHodl rebuild, without dividends)", None)
    want = set(ids)
    for s, v in hi.items():
        if s in want:
            d, w = weekly(D[-len(v):], v)
            who = "the S&P 500" if s[-1] == "P" else "the S&P 500's " + SAY[HIGH[s[-1]]]
            what = {"H": "at its high since January", "L": "at its low since January", "D": "at its high less the share at its low since January"}[s[-2]]
            put(s, d, w, "Share of %s, by market value, %s (JustHodl count)" % (who, what), "Percent")
    return {"rows": len(pl), "written": n, "full": bool(full)}
