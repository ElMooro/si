import json, io, sys, time, multiprocessing as mp, collections, re, math
import numpy as np
from pack import raw, SH, ROOT
import xp_core as X
T0 = time.time()
GEAR = re.compile(r"\b(-?\d(\.\d+)?x|ultrapro|ultrashort|inverse|leveraged|bull|bear|2x|3x)\b|\bultra\b(?![\s-]*short)|(?<!long/)(?<!long-)(?<!long )\bshort\b(?![\s-]*(term|duration|maturity|dated|income|bond|treasury|treasuries|muni|municipal|high yield|corporate|credit))", re.I)
META = json.loads(raw(ROOT + "meta.json")); DAYS = META["days"]; ND = len(DAYS)
ti = json.loads(raw("sharadar-bank/tickers.json.gz")); C = {n: i for i, n in enumerate(ti["columns"])}
INFO = {}
for r in ti["rows"]:
    tb, cat = r[C["table"]], r[C["category"]] or ""
    if tb == "SEP" and "Common Stock" in cat and "Warrant" not in cat: INFO[("sep", r[C["ticker"]])] = ("stock", r[C["name"]], r[C["sector"]], r[C["industry"]], r[C["isdelisted"]], r[C["exchange"]])
    elif tb == "SFP" and cat in ("ETF", "ETN", "ETD", "ETC") or tb == "SFP" and "ETF" in cat: INFO[("sfp", r[C["ticker"]])] = ("geared" if GEAR.search(r[C["name"]] or "") else "etf", r[C["name"]], None, None, r[C["isdelisted"]], r[C["exchange"]])
YEND = {}
for i, d in enumerate(DAYS): YEND[d[:4]] = i
COH = [(y, YEND[str(y)]) for y in range(1999, 2026)]
MIN_DOL = 1e6

def clean(c, a, o, d):
    c = c.astype(np.float64); r = c[1:] / c[:-1]
    bad = np.zeros(len(c), bool)
    for i in np.nonzero((r > 1.8) | (r < .56))[0] + 1:
        if i + 1 < len(c) and .7 < c[i + 1] / c[i - 1] < 1.43 and not .56 <= c[i] / c[i - 1] <= 1.8:
            c[i] = c[i - 1]; a[i] = a[i - 1]; o[i] = c[i - 1]
    r = c[1:] / c[:-1]; steps = []
    for i in np.nonzero((r > 3) | (r < 1 / 3))[0] + 1:
        base = np.median(d[max(0, i - 21):i]) if i > 1 else 0
        if d[i] < 3 * base: steps.append(int(i))
    return c, steps

def shard(arg):
    kind, k = arg
    z = np.load(io.BytesIO(raw(ROOT + "px-%s-%02d.npz" % (kind, k))))
    names, i0s, ns, O, Cc, A, D = (z[x] for x in ("names", "i0", "n", "o", "c", "a", "d"))
    sp = spy()
    at = np.concatenate([[0], np.cumsum(ns)]); res = []
    for j, t in enumerate(names):
        info = INFO.get((kind, str(t)))
        if not info or ns[j] < 30: continue
        s, e, g = at[j], at[j + 1], int(i0s[j])
        a = A[s:e].astype(np.float64).copy(); o = O[s:e].astype(np.float64).copy(); d = D[s:e].astype(np.float64)
        c, steps = clean(Cc[s:e], a, o, d); n = len(c)
        cs = np.concatenate([[0], np.cumsum(d)]); adv = np.zeros(n)
        idx = np.arange(n); lo = np.maximum(0, idx - 20); adv = (cs[idx] - cs[lo]) / np.maximum(1, idx - lo)
        lst = c.tolist(); trig = X.TRIG[info[0]]
        ev = []
        for sign in (1, -1):
            fin, st, _ = X.walk(lst, 1, n, trig, sign)
            act = [[st[0], st[2], st[4], -1, st[5] / st[1] - 1, st[3] / st[1] - 1]] if st else []
            for x in fin + act:
                if adv[x[1]] < MIN_DOL or any(x[0] < q <= x[2] for q in steps): continue
                ev.append([sign] + x)
        ev.sort(key=lambda x: x[2])
        lr = np.zeros(n); lr[1:] = np.diff(np.log(c)); 
        for q in steps: lr[q] = 0
        # follow: from the next open
        F = []
        for x in ev:
            i = x[2]
            if i + 1 >= n: continue
            en = o[i + 1] * a[i + 1] / c[i + 1]
            f = []
            for h in (5, 21, 63):
                w = min(i + h, n - 1)
                if i + h >= n and g + n >= ND: f.append(None); continue       # not over yet
                y = a[w] / en - 1; b = sp["a"][min(g + i + h, ND - 1)] / sp["en"][g + i + 1] - 1
                f.append((float(y), float(y - b)))
            # after the move is called over (dump: ten sessions without a lower close)
            z2 = None; q = x[4]
            if q > 0 and q + 21 < n: z2 = float(a[q + 21] / (o[q + 1] * a[q + 1] / c[q + 1]) - 1 - (sp["a"][g + q + 21] / sp["en"][g + q + 1] - 1))
            F.append((x[0], g + i, f, z2, ))
        co = []
        for y, yi in COH:
            p = yi - g
            if p < 252 or p >= n or adv[p] < 2e6: continue
            w0 = max(0, p - 755)
            past = [x for x in ev if w0 <= x[2] and 0 < x[4] <= p or (w0 <= x[2] <= p)]
            past = [x if x[4] != -1 and x[4] <= p else [x[0], x[1], x[2], x[2] + int(np.argmax(c[x[2]:p + 1] * x[0])), -1, None, x[6]] for x in past]
            up = [math.log(1 + (x[5] if x[5] is not None else c[x[3]] / c[x[1]] - 1)) for x in past if x[0] > 0]
            dn = [-math.log(1 + (x[5] if x[5] is not None else c[x[3]] / c[x[1]] - 1)) for x in past if x[0] < 0]
            hv = float(np.std(lr[p - 251:p + 1]) * math.sqrt(252)); hv3 = float(np.std(lr[w0:p + 1]) * math.sqrt(252))
            q = min(p + 252, n - 1); nxt = [x for x in ev if p < x[2] <= p + 252]
            u2 = [math.log(1 + x[5]) for x in nxt if x[0] > 0]; d2 = [-math.log(1 + x[5]) for x in nxt if x[0] < 0]
            full = p + 252 < n or g + n < ND
            co.append((y, up, dn, hv, hv3, u2, d2, float(a[q] / a[p] - 1) if full else None, bool(p + 252 >= n and g + n < ND), float(np.log(adv[p]))))
        now = None
        if g + n >= ND and adv[-1] >= 2e6 and "OTC" not in (info[5] or ""):
            now = (float(c[-1]), float(adv[-1]), n)
        res.append((str(t), info, g, [[x[0], g + x[1], g + x[2], g + x[3], (g + x[4]) if x[4] > 0 else -1, x[5], x[6]] for x in ev], F, co, now, steps and [DAYS[g + q] for q in steps[-3:]],
                    np.nonzero(adv >= MIN_DOL)[0] + g if n else None))
    return kind, res
_SP = {}
def spy():
    if not _SP:
        import zlib
        k = zlib.crc32(b"SPY") % SH["sfp"]
        z = np.load(io.BytesIO(raw(ROOT + "px-sfp-%02d.npz" % k))); j = list(z["names"]).index("SPY"); at = np.concatenate([[0], np.cumsum(z["n"])]); s, e = at[j], at[j + 1]; g = int(z["i0"][j])
        a = np.full(ND, np.nan); en = np.full(ND, np.nan); a[g:g + e - s] = z["a"][s:e]; en[g:g + e - s] = z["o"][s:e].astype(float) * z["a"][s:e] / z["c"][s:e]
        _SP.update(a=a, en=en)
    return _SP
def med(x): return float(np.median(x)) if len(x) else None
def f(x, n=3): return "-" if x is None or (isinstance(x, float) and math.isnan(x)) else ("%." + str(n) + "f") % x
def rank(x):
    o = np.argsort(np.argsort(x, kind="stable"), kind="stable").astype(float); return o
def ic(a, b): return float(np.corrcoef(rank(a), rank(b))[0, 1])
def score(up, dn, mode, pu, pd, k=4):
    g = np.mean if mode != "median" else np.median
    if mode == "shrunk": return ((sum(up) + k * pu) / (len(up) + k) + (sum(dn) + k * pd) / (len(dn) + k)) / 2
    if not up and not dn: return 0.
    return float((g(up) if up else pu) + (g(dn) if dn else pd)) / 2

if __name__ == "__main__":
    jobs = [("sep", i) for i in range(SH["sep"])] + [("sfp", i) for i in range(SH["sfp"])]
    R = []
    with mp.Pool(4, maxtasksperchild=3) as p:
        for kd, r in p.imap_unordered(shard, jobs): R += r
    print("names", len(R), collections.Counter(r[1][0] for r in R), "sec", round(time.time() - T0), flush=True)
    era = lambda i: 0 if DAYS[i] < "2011" else 1
    for kind in ("stock", "etf", "geared"):
        E = [x for r in R if r[1][0] == kind for x in r[3]]
        print("\n==", kind, "moves", len(E))
        for sg in (1, -1):
            for er in (0, 1):
                e = [x for x in E if x[0] == sg and era(x[2]) == er and x[4] > 0]
                if not e: continue
                s = np.array([x[5] for x in e]); dd = np.array([x[3] - x[1] for x in e]); tr = np.array([x[6] for x in e]); left = (1 + s) / (1 + tr) - 1
                print(("pump" if sg > 0 else "dump"), "to2010" if er == 0 else "since2011", "n", len(e), "size p10/50/75/90/99", [round(float(np.percentile(s * sg, q)), 3) for q in (10, 50, 75, 90, 99)], "days p50/90/99", [int(np.percentile(dd, q)) for q in (50, 90, 99)], "left after trigger p25/50/75", [round(float(np.percentile(left * sg, q)), 3) for q in (25, 50, 75)], "never further", round(float(np.mean(tr == s)), 3), ">=30", round(float(np.mean(s * sg >= .3)), 3), ">=50", round(float(np.mean(s * sg >= .5)), 3), ">=100", round(float(np.mean(s * sg >= 1)), 3))
    # persistence
    for kind in ("stock", "etf"):
        CO = collections.defaultdict(list)
        for r in R:
            if r[1][0] == kind:
                for c in r[5]: CO[c[0]].append((r[0],) + c[1:])
        print("\n== persistence", kind)
        out = collections.defaultdict(list); tab = collections.defaultdict(lambda: collections.defaultdict(list))
        for y in sorted(CO):
            L = CO[y]
            if len(L) < (300 if kind == "stock" else 60): continue
            au = [u for l in L for u in l[1]]; ad = [u for l in L for u in l[2]]
            pu, pd = (np.mean(au) if au else .1), (np.mean(ad) if ad else .1)
            al = [u for l in L for u in l[5]]; bl = [u for l in L for u in l[6]]
            S = {m: np.array([score(l[1], l[2], m, pu, pd) for l in L]) for m in ("mean", "median", "shrunk")}
            S["hv252"] = np.array([l[3] for l in L]); S["hv756"] = np.array([l[4] for l in L]); S["count"] = np.array([len(l[1]) + len(l[2]) for l in L], float)
            S["sum"] = np.array([sum(l[1]) + sum(l[2]) for l in L]); S["max"] = np.array([max(l[1] or [0]) + max(l[2] or [0]) for l in L])
            S["shr+hv"] = rank(S["shrunk"]) + rank(S["hv252"]); S["size-dollar"] = -np.array([l[9] for l in L])
            has = np.array([bool(l[5]) or bool(l[6]) for l in L])
            both = np.array([(np.mean(l[5]) if l[5] else np.nan, np.mean(l[6]) if l[6] else np.nan) for l in L])
            typ = np.array([np.mean(l[5] + l[6]) if l[5] or l[6] else 0. for l in L])
            big = np.array([(max(l[5]) if l[5] else 0) + (max(l[6]) if l[6] else 0) for l in L])
            er = 0 if y < 2010 else 1
            for m, s in S.items(): out[m].append((er, ic(s[has], typ[has]), ic(s, big)))
            for m in ("shrunk", "hv252", "shr+hv", "mean"):
                o = np.argsort(-S[m]); k = max(10, len(L) // 10)
                qb = np.percentile(big, 80); 
                for nm, ix in (("top", o[:k]), ("all", o), ("low", o[-k:])):
                    T = tab[(m, nm, er)]
                    T["pump"].append(np.nanmean(both[ix, 0])); T["dump"].append(np.nanmean(both[ix, 1])); T["bigp"].append(np.median([max(L[i][5]) if L[i][5] else 0 for i in ix])); T["bigd"].append(np.median([max(L[i][6]) if L[i][6] else 0 for i in ix]))
                    T["stay"].append(np.mean(big[ix] >= qb)); T["n"].append(np.mean([len(L[i][5]) + len(L[i][6]) for i in ix]))
                    rr = [L[i][7] for i in ix if L[i][7] is not None]
                    if len(rr) > 5: T["ret"].append(np.mean(rr)); T["rmed"].append(np.median(rr)); T["pos"].append(np.mean(np.array(rr) > 0)); T["gone"].append(np.mean([L[i][8] for i in ix])); T["half"].append(np.mean(np.array(rr) < -.5)); T["dbl"].append(np.mean(np.array(rr) > 1))
            sr = spy()["a"]; i1 = YEND[str(y)]; tab[("spy", "", er)]["ret"].append(sr[min(i1 + 252, ND - 1)] / sr[i1] - 1)
        for m, v in out.items(): print("IC", m, "typical", [round(float(np.mean([x[1] for x in v if x[0] == e])), 3) for e in (0, 1)], "biggest", [round(float(np.mean([x[2] for x in v if x[0] == e])), 3) for e in (0, 1)])
        for k2, T in sorted(tab.items(), key=str): print(k2, {a: round(float(np.exp(np.mean(b)) - 1 if a in ("pump", "bigp") else np.exp(-np.mean(b)) - 1 if a in ("dump", "bigd") else np.mean(b)), 3) for a, b in T.items()}, "years", len(T["ret"]))
    print("sec", round(time.time() - T0), flush=True)
    # follow the move
    for kind in ("stock", "etf"):
        rows = []
        # explosiveness known at each trigger: moves of the 3 years before that were over
        allsz = []
        for r in R:
            if r[1][0] != kind: continue
            ev = r[3]
            for q, F in enumerate(r[4]):
                sg, i, fw, z2 = F
                past = [abs(math.log(1 + x[5])) for x in ev if i - 756 <= x[2] and 0 < x[4] < i]
                rows.append((sg, i, (sum(past) + 4 * .3) / (len(past) + 4) if len(past) >= 3 else None, fw, z2))
        yrs = collections.defaultdict(list)
        for x in rows:
            if x[2] is not None: yrs[DAYS[x[1]][:4]].append(x[2])
        cut = {y: (np.percentile(v, 80), np.percentile(v, 40)) for y, v in yrs.items()}
        prev = lambda y: str(int(y) - 1)
        print("\n== follow", kind, len(rows))
        for sg in (1, -1):
            for grp in ("explosive", "calm", "all"):
                for er in (0, 1):
                    sel = []
                    for x in rows:
                        y = DAYS[x[1]][:4]
                        if x[0] != sg or era(x[1]) != er: continue
                        if grp != "all":
                            if x[2] is None or prev(y) not in cut: continue
                            if grp == "explosive" and x[2] < cut[prev(y)][0] or grp == "calm" and x[2] > cut[prev(y)][1]: continue
                        sel.append(x)
                    line = []
                    for h in range(3):
                        v = [(DAYS[x[1]][:7], x[3][h]) for x in sel if x[3][h] is not None and not math.isnan(x[3][h][1])]
                        by = collections.defaultdict(list)
                        for mth, z in v: by[mth].append(z[1])
                        mm = np.array([np.mean(np.clip(z, -1, 5)) for z in by.values()]); 
                        if len(mm) < 12: continue
                        line.append("%dd mean %+.3f med %+.3f win %.2f ex %+.3f t %.1f" % ((5, 21, 63)[h], np.mean([z[0] for _, z in v]), np.median([z[0] for _, z in v]), np.mean([z[0] > 0 for _, z in v]), mm.mean(), mm.mean() / mm.std(ddof=1) * math.sqrt(len(mm)) / (1 if h < 2 else math.sqrt(3))))
                    z = collections.defaultdict(list)
                    for x in sel:
                        if x[4] is not None and not math.isnan(x[4]): z[DAYS[x[1]][:7]].append(x[4])
                    zz = np.array([np.mean(np.clip(v, -1, 5)) for v in z.values()])
                    print("pump" if sg > 0 else "dump", grp, "to2010" if er == 0 else "since2011", len(sel), " | ".join(line), "| after it is over 21d ex %+.3f t %.1f" % (zz.mean(), zz.mean() / zz.std(ddof=1) * math.sqrt(len(zz))) if len(zz) > 12 else "")
    # market by year
    for kind in ("stock", "etf"):
        nm = np.zeros(ND)
        for r in R:
            if r[1][0] == kind and r[8] is not None: nm[r[8]] += 1
        by = collections.defaultdict(lambda: [[], []])
        for r in R:
            if r[1][0] == kind:
                for x in r[3]: by[DAYS[x[2]][:4]][0 if x[0] > 0 else 1].append(abs(x[5]))
        for y in sorted(by): 
            q = [i for i in range(ND) if DAYS[i][:4] == y]
            print(kind, y, "names", int(nm[q].mean()), "pumps", len(by[y][0]), f(med(by[y][0])), "dumps", len(by[y][1]), f(med(by[y][1])))
    # today
    A5 = ND - 1260
    for kind in ("stock", "etf", "geared"):
        L = []
        for r in R:
            if r[1][0] != kind or not r[6]: continue
            e = [x for x in r[3] if x[2] >= A5]; u = [x[5] for x in e if x[0] > 0]; d = [x[5] for x in e if x[0] < 0]
            if len(u) < 3 or len(d) < 3 or r[6][2] < 252: continue
            lu = [math.log(1 + v) for v in u]; ld = [-math.log(1 + v) for v in d]
            L.append(((sum(lu) + 4 * .3) / (len(lu) + 4) + (sum(ld) + 4 * .28) / (len(ld) + 4), r[0], r[1][1], r[6][1], len(u), med(u), max(u), len(d), med(d), min(d), r[7], [DAYS[x[1]] for x in e if x[4] < 0]))
        L.sort(reverse=True); print("\n== now", kind, len(L))
        for x in L[:45]: print(f(x[0]), x[1], (x[2] or "")[:34], "adv %.0fM" % (x[3] / 1e6), "pumps", x[4], f(x[5]), f(x[6]), "dumps", x[7], f(x[8]), f(x[9]), x[10] or "", x[11])
        print("big (adv>=50M):", [(x[1], round(x[0], 2)) for x in L if x[3] >= 5e7][:40])
    print("SPY", [(x[0], DAYS[x[1]], DAYS[x[3]], round(x[5], 3)) for r in R if r[0] == "SPY" for x in r[3]])
    print("sec", round(time.time() - T0), flush=True)
