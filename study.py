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
            m200 = np.mean(c[max(0, i - 199):i + 1]) if i >= 199 else None
            F.append((x[0], g + i, f, z2, float(adv[i]), None if m200 is None else bool(c[i] > m200), bool(c[i] >= np.max(c[max(0, i - 251):i + 1]) * .999) if i >= 251 else None, float(d[i] / max(1, adv[i])), float(np.std(lr[max(0, i - 252):i]) * math.sqrt(252)) if i >= 126 else None, float(c[i] / c[i - 1] - 1)))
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
    for MA in (2e6, 1e7):
      for kind in ("stock", "etf"):
        CO = collections.defaultdict(list)
        for r in R:
            if r[1][0] == kind:
                for c in r[5]:
                    if c[9] >= math.log(MA): CO[c[0]].append((r[0],) + c[1:])
        print("\n== persistence", kind, "traded >=", MA)
        out = collections.defaultdict(list); tab = collections.defaultdict(lambda: collections.defaultdict(list)); keep = {}
        for y in sorted(CO):
            L = CO[y]
            if len(L) < (200 if kind == "stock" else 60): continue
            z = np.array([[np.mean(l[1]) if l[1] else 0, np.mean(l[2]) if l[2] else 0, max(l[1] or [0]), max(l[2] or [0]), len(l[1]) + len(l[2]), l[3], l[4], sum(l[1]) + sum(l[2])] for l in L])
            K = [rank(z[:, i]) for i in range(8)]
            S = {"hv252": K[5], "sum": K[7], "typ": K[0] + K[1], "max": K[2] + K[3], "typ+hv": K[0] + K[1] + 2 * K[5], "max+hv": K[2] + K[3] + 2 * K[5], "sum+hv": K[7] + K[5], "typ+max+n+hv": K[0] + K[1] + K[2] + K[3] + 2 * K[4] + 2 * K[5], "typ+max+2hv": K[0] + K[1] + K[2] + K[3] + 4 * K[5]}
            has = np.array([bool(l[5]) or bool(l[6]) for l in L]); typ = np.array([np.mean(l[5] + l[6]) if l[5] or l[6] else 0. for l in L])
            bp = np.array([max(l[5]) if l[5] else 0 for l in L]); bd = np.array([max(l[6]) if l[6] else 0 for l in L]); big = bp + bd; er = 0 if y < 2010 else 1
            for m, s in S.items(): out[m].append((er, ic(s[has], typ[has]), ic(s, big), ic(s, bp), ic(s, bd)))
            q80 = np.percentile(big, 80)
            for m in ("hv252", "typ+max+n+hv"):
                o = np.argsort(-S[m]); k = max(10, len(L) // 10)
                for nm, ix in (("top", o[:k]), ("mid", o[k:-k]), ("low", o[-k:])):
                    T = tab[(m, nm, er)]
                    T["pump"].append(np.mean([v for i in ix for v in L[i][5]] or [0])); T["dump"].append(np.mean([v for i in ix for v in L[i][6]] or [0])); T["np"].append(np.mean([len(L[i][5]) for i in ix])); T["nd"].append(np.mean([len(L[i][6]) for i in ix]))
                    T["bigp"].append(np.median(bp[ix])); T["bigd"].append(np.median(bd[ix])); T["stay"].append(np.mean(big[ix] >= q80)); T["both30"].append(np.mean((bp[ix] >= math.log(1.3)) & (bd[ix] >= -math.log(.7))))
                    rr = np.array([L[i][7] for i in ix if L[i][7] is not None])
                    T["ret"].append(rr.mean()); T["rmed"].append(np.median(rr)); T["half"].append(np.mean(rr < -.5)); T["dbl"].append(np.mean(rr > 1)); T["beat"].append(np.mean(rr > spy()["a"][min(YEND[str(y)] + 252, ND - 1)] / spy()["a"][YEND[str(y)]] - 1))
                    if nm == "top":
                        now_ = set(L[i][0] for i in ix); pk = keep.get(m); 
                        if pk: T["again"].append(len(now_ & pk[0]) / max(1, len(pk[0] & set(l[0] for l in L))))
                        keep[m] = (now_,)
        for m, v in out.items(): print("IC", m, [[round(float(np.mean([x[q] for x in v if x[0] == e])), 3) for e in (0, 1)] for q in (1, 2, 3, 4)])
        for k2, T in sorted(tab.items(), key=str): print(k2, {a: round(float(np.exp(np.mean(b)) - 1 if a in ("pump", "bigp") else np.exp(-np.mean(b)) - 1 if a in ("dump", "bigd") else np.mean(b)), 3) for a, b in T.items()}, "years", len(T["ret"]))
    print("sec", round(time.time() - T0), flush=True)
    H = (5, 21, 63)
    def line(sel):
        L = []
        for h in range(3):
            v = [(DAYS[x[1]][:7], x[2][h]) for x in sel if x[2][h] is not None and not math.isnan(x[2][h][1])]
            by = collections.defaultdict(list)
            for mth, z in v: by[mth].append(z[1])
            mm = np.array([np.mean(np.clip(z, -1, 5)) for z in by.values()])
            if len(mm) < 12: L.append("-"); continue
            L.append("%dd mean %+.3f med %+.3f win %.2f beat %.2f exall %+.3f exmon %+.3f t %.1f" % (H[h], np.mean([z[0] for _, z in v]), np.median([z[0] for _, z in v]), np.mean([z[0] > 0 for _, z in v]), np.mean([z[1] > 0 for _, z in v]), np.mean([z[1] for _, z in v]), mm.mean(), mm.mean() / mm.std(ddof=1) * math.sqrt(len(mm)) / (1 if h < 2 else math.sqrt(3))))
        return " | ".join(L)
    for kind in ("stock", "etf"):
        rows = [x for r in R if r[1][0] == kind for x in r[4] if x[4] >= 1e7 and x[8] is not None]
        yrs = collections.defaultdict(list)
        for x in rows: yrs[DAYS[x[1]][:4]].append(x[8])
        cut = {str(int(y) + 1): np.percentile(v, 70) for y, v in yrs.items() if len(v) > 100}
        ex = [x for x in rows if DAYS[x[1]][:4] in cut and x[8] >= cut[DAYS[x[1]][:4]]]
        s200 = np.concatenate([np.full(199, np.nan), np.convolve(spy()["a"], np.ones(200) / 200, "valid")]); bull = spy()["a"] > s200
        print("\n== follow tradable", kind, len(rows), "explosive", len(ex))
        CON = {"any": lambda x: True, "above own 200d": lambda x: x[5] is True, "below own 200d": lambda x: x[5] is False, "at year high": lambda x: x[6] is True, "volume 3x+": lambda x: x[7] >= 3, "volume <1.5x": lambda x: x[7] < 1.5, "SPY above 200d": lambda x: bool(bull[x[1]]), "SPY below 200d": lambda x: not bull[x[1]], "above 200d & SPY above": lambda x: x[5] is True and bool(bull[x[1]]), "one day 10%+": lambda x: abs(x[9]) >= .10}
        for sg in (1, -1):
            for cn, fn in CON.items():
                for er in (0, 1):
                    sel = [x for x in ex if x[0] == sg and era(x[1]) == er and fn(x)]
                    print("pump" if sg > 0 else "dump", cn, "to2010" if er == 0 else "since2011", len(sel), line(sel))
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
    for q in ("LALT", "FLCH", "CORN", "EWH", "GLLD", "CVNA", "MSTR", "NVDA"): print(q, [(x[0], DAYS[x[1]], DAYS[x[2]], DAYS[x[3]], x[4] < 0, round(x[5], 2)) for r in R if r[0] == q for x in r[3]][-14:])
    print("SPY", [(x[0], DAYS[x[1]], DAYS[x[3]], round(x[5], 3)) for r in R if r[0] == "SPY" for x in r[3]])
    print("sec", round(time.time() - T0), flush=True)
