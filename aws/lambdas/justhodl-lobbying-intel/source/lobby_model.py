"""lobby_model: turn the quarterly lobbying bank into the signals data/lobbying-intel.json carries.

Signal layers (unchanged from v1, now measured quarter against quarter on the official filings):
  SPIKE        a company's lobbying spend in the latest full quarter against its own average of the quarters before
  NEW ISSUES   issue areas it lobbies on now that it did not in the earlier quarters
  NEW ENTRANT  a public company with no lobbying in the earlier quarters that lobbies now
  BILLS        bill numbers named in its filings
  CLUSTER      issue areas where more public companies are lobbying than before (a sector catalyst)

Clients are matched to stock tickers through the SEC's company list (company_tickers.json): exact name after
dropping legal endings, then a careful prefix match on names of two words or more, then a short list of
well-known brand names. Trade groups, unions, cities, universities and the like are never matched.

Double counting: a company that files its own report (self-filer) reports all its lobbying spend there, including
what it pays outside firms, so when a company has its own report in a quarter only that is counted; otherwise the
outside firms' reports are added up.
"""
import re
from collections import Counter, defaultdict

_SUFFIX = {"INC", "INCORPORATED", "CORP", "CORPORATION", "CO", "COMPANY", "LLC", "LLP", "LP", "L", "P", "PLC",
           "LTD", "LIMITED", "HOLDINGS", "HOLDING", "GROUP", "THE", "NV", "SA", "AG", "SE", "ASA", "AB", "DE",
           "DEL", "NEW", "US", "USA", "NA", "ET", "AL", "CL", "A", "ADR"}
_NOT_COMPANY = {"ASSOCIATION", "ASSN", "COALITION", "COUNCIL", "INSTITUTE", "FOUNDATION", "UNIVERSITY", "COLLEGE",
                "ALLIANCE", "SOCIETY", "FEDERATION", "UNION", "CITY", "COUNTY", "STATE", "TOWN", "VILLAGE",
                "TRIBE", "TRIBAL", "NATION", "COMMISSION", "AUTHORITY", "DISTRICT", "BOARD", "CHAMBER", "LEAGUE",
                "CAMPAIGN", "COMMITTEE", "FUND", "PARTNERSHIP", "NETWORK", "CENTER", "CENTRE", "HOSPITAL",
                "SCHOOL", "SCHOOLS", "PORT", "TRUST", "CHURCH", "ACADEMY", "CONFERENCE", "CONSORTIUM", "PROJECT",
                "FORUM", "ACTION", "VOTERS", "ADVOCATES", "COOPERATIVE", "MUNICIPAL", "GOVERNMENT", "DEPARTMENT",
                "OFFICE", "PUBLIC", "INSTITUTION", "ORGANIZATION", "ASSOCIATES", "WATCH", "WORKERS",
                "EMPLOYEES", "CONGRESS", "AMERICANS"}
# brand names whose filings use a name the SEC list does not carry (normalized form -> ticker)
ALIASES = {
    "GOOGLE": "GOOGL", "GOOGLE CLIENT SERVICES": "GOOGL", "GOOGLE PUBLIC POLICY": "GOOGL",
    "FACEBOOK": "META", "META PLATFORMS": "META", "AMAZON": "AMZN", "AMAZON WEB SERVICES": "AMZN",
    "AMAZON COM SERVICES": "AMZN", "MICROSOFT": "MSFT", "APPLE": "AAPL", "NVIDIA": "NVDA",
    "JOHNSON JOHNSON SERVICES": "JNJ", "ALTRIA CLIENT SERVICES": "MO", "COMCAST": "CMCSA",
    "NBCUNIVERSAL MEDIA": "CMCSA", "LOCKHEED MARTIN": "LMT", "RAYTHEON": "RTX", "RTX": "RTX",
    "GENERAL DYNAMICS": "GD", "NORTHROP GRUMMAN": "NOC", "BOEING": "BA", "PFIZER": "PFE",
    "WALMART": "WMT", "UBER TECHNOLOGIES": "UBER", "VERIZON": "VZ", "AT T SERVICES": "T", "AT T": "T",
    "T MOBILE USA": "TMUS", "CHARTER COMMUNICATIONS": "CHTR", "EXXON MOBIL": "XOM", "EXXONMOBIL": "XOM",
    "CHEVRON U S A": "CVX", "CHEVRON": "CVX", "BLUE CROSS BLUE SHIELD": None,
}


def norm_name(s):
    """Upper case, & -> AND, punctuation out, legal endings out."""
    s = (s or "").upper().replace("&", " ").replace("'", "")
    if " ON BEHALF OF " in f" {s} ":                    # "FIRM LLC ON BEHALF OF CLIENT INC" -> the client
        s = s.split("ON BEHALF OF", 1)[1]
    s = re.sub(r"\(.*?\)", " ", s)
    s = re.sub(r"\bD/B/A\b.*$|\bDBA\b.*$|\bFORMERLY\b.*$|\bF/K/A\b.*$", " ", s)
    toks = re.sub(r"[^A-Z0-9 ]", " ", s).split()
    while toks and toks[-1] in _SUFFIX:
        toks.pop()
    while toks and toks[0] == "THE":
        toks.pop(0)
    return " ".join(toks)


def build_ticker_index(sec_rows):
    """SEC company_tickers.json values -> ({normalized name: ticker}, {prefix name of 2+ words: ticker}).
    The SEC list runs roughly largest company first, so the first ticker for a name wins (GOOGL before GOOG)."""
    exact = {}
    for v in sec_rows:
        t = str(v.get("ticker") or "").upper().strip()
        n = norm_name(v.get("title"))
        if not t or not n or not re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,6}", t):
            continue
        exact.setdefault(n, t)
    prefix = {n: t for n, t in exact.items() if len(n.split()) >= 2 and len(n) >= 8}
    return exact, prefix


class TickerMatcher:
    def __init__(self, sec_rows):
        self.exact, self.prefix = build_ticker_index(sec_rows)
        self._cache = {}

    def __call__(self, name):
        if name in self._cache:
            return self._cache[name]
        self._cache[name] = t = self._match(name)
        return t

    def _match(self, name):
        n = norm_name(name)
        if not n:
            return None
        toks = n.split()
        if n in ALIASES:
            return ALIASES[n]
        if n in self.exact:
            return self.exact[n]
        if any(w in _NOT_COMPANY for w in toks):
            return None
        for k in range(len(toks) - 1, 1, -1):          # longest leading part of 2+ words that is a listed name
            head = " ".join(toks[:k])
            if head in self.prefix:
                return self.prefix[head]
            if head in ALIASES:
                return ALIASES[head]
        return None


def dedupe(records):
    """Amendments and terminations replace the earlier report for the same registrant, client and quarter."""
    best = {}
    for r in records:
        k = (r.get("ri") or r.get("rn"), r.get("ci") or r.get("cn"), r["y"], r["q"])
        if k not in best or (r.get("p") or "") >= (best[k].get("p") or ""):
            best[k] = r
    return list(best.values())


def usable_quarters(counts):
    """Quarters with at least 60% of the busiest quarter's reports (a quarter still being filed is left out)."""
    if not counts:
        return []
    top = max(counts.values())
    return sorted(k for k, c in counts.items() if top and c >= 0.6 * top)


def _ticker_quarter_spend(recs, match):
    """{ticker: amount} for one quarter, counting a company's own report instead of outside firms when it has one."""
    own, outside = defaultdict(float), defaultdict(float)
    has_own = set()
    for r in recs:
        t = match(r["cn"])
        if not t:
            continue
        amt = r.get("a") or 0.0
        if r.get("s") or match(r["rn"]) == t or (r.get("rn") and norm_name(r["rn"]) == norm_name(r["cn"])):
            has_own.add(t)
            own[t] += amt
        else:
            outside[t] += amt
    return {t: (own[t] if t in has_own else outside[t]) for t in set(own) | set(outside)}


def score_row(accel, n_new_issues, new_entrant, n_bills, recent):
    s = 0
    if accel is not None:
        if accel >= 5:
            s += 60
        elif accel >= 3:
            s += 45
        elif accel >= 2:
            s += 30
        elif accel >= 1.5:
            s += 15
        elif accel < 0.5:
            s -= 10
    s += min(20, n_new_issues * 5)
    if new_entrant:
        s += 25
    s += min(15, n_bills * 5)
    if recent >= 1_000_000:
        s += 10
    elif recent >= 250_000:
        s += 5
    return max(0, min(100, s))


def analyse(quarters, match, issue_names=None, max_baseline=4, cluster_min_tickers=3, cluster_min_amount=500_000):
    """quarters: {"2026-Q3": [compact records]} -> the signal part of lobbying-intel.json."""
    issue_names = issue_names or {}
    label = lambda c: issue_names.get(c) or c  # noqa: E731
    deduped = {k: dedupe(v) for k, v in quarters.items()}
    counts = {k: len(v) for k, v in deduped.items()}
    usable = usable_quarters(counts)
    if not usable:
        return None
    recent_q = usable[-1]
    base_qs = [k for k in usable if k < recent_q][-max_baseline:]
    recent = deduped[recent_q]

    spend = {k: _ticker_quarter_spend(deduped[k], match) for k in [recent_q] + base_qs}
    issues_by = {k: defaultdict(set) for k in [recent_q] + base_qs}
    bills_by, clients_by, regs_by, recs_by = defaultdict(set), {}, defaultdict(set), defaultdict(list)
    for k in [recent_q] + base_qs:
        for r in deduped[k]:
            t = match(r["cn"])
            if not t:
                continue
            issues_by[k][t].update(r.get("i") or [])
            if k == recent_q:
                bills_by[t].update(r.get("b") or [])
                if r.get("rn"):
                    regs_by[t].add(r["rn"][:60])
                recs_by[t].append(r)
                prev = clients_by.get(t)
                if prev is None or (r.get("a") or 0) > prev[1]:
                    clients_by[t] = (r["cn"], r.get("a") or 0)

    rows = []
    for t, amt in spend[recent_q].items():
        base_vals = [spend[k].get(t, 0.0) for k in base_qs]
        baseline = sum(base_vals) / len(base_vals) if base_vals else 0.0
        accel = (amt / baseline) if baseline > 0 else None
        seen_before = any(issues_by[k].get(t) or spend[k].get(t) for k in base_qs)
        new_entrant = len(base_qs) >= 2 and not seen_before and amt > 0
        rec_issues = issues_by[recent_q].get(t, set())
        old_issues = set().union(*[issues_by[k].get(t, set()) for k in base_qs]) if base_qs else set()
        new_issues = sorted(label(c) for c in (rec_issues - old_issues)) if seen_before else []
        gone_issues = sorted(label(c) for c in (old_issues - rec_issues))
        bills = sorted(bills_by.get(t, set()))
        sc = score_row(accel, len(new_issues), new_entrant, len(bills), amt)
        bits = []
        if accel is not None and accel >= 2:
            bits.append(f"lobbying spend {accel:.1f}x its average of the {len(base_vals)} quarters before")
        elif accel is not None and accel < 0.5:
            bits.append(f"lobbying spend down to {accel:.2f}x its average")
        if new_entrant:
            bits.append("first lobbying in the quarters on file (new regulatory exposure)")
        if len(new_issues) >= 2:
            bits.append(f"{len(new_issues)} new issue areas")
        if bills:
            bits.append("bills named: " + ", ".join(bills[:3]))
        recs = sorted(recs_by.get(t, []), key=lambda r: -(r.get("a") or 0))
        rows.append({
            "ticker": t,
            "client": clients_by.get(t, ("", 0))[0],
            "score": sc,
            "recent_amount_usd": round(amt, 2),
            "baseline_amount_usd": round(baseline, 2),
            "acceleration_ratio": round(accel, 2) if accel is not None else None,
            "quarters_usd": {k: round(spend[k].get(t, 0.0), 2) for k in base_qs + [recent_q]},
            "n_recent_issues": len(rec_issues),
            "n_baseline_issues": len(old_issues),
            "new_issues": new_issues,
            "disappeared_issues": gone_issues,
            "is_new_entrant": new_entrant,
            "registrants": sorted(regs_by.get(t, set()))[:12],
            "bills_mentioned": bills,
            "n_records": len(recs),
            "first_filing": min((r.get("p") or "")[:10] for r in recs) if recs else None,
            "last_filing": max((r.get("p") or "")[:10] for r in recs) if recs else None,
            "sample_records": [{"date": (r.get("p") or "")[:10], "amount": r.get("a") or 0,
                                "issue": ", ".join(label(c) for c in (r.get("i") or [])[:3])[:80],
                                "registrant": (r.get("rn") or "")[:50], "specific": r.get("d") or ""}
                               for r in recs[:5]],
            "thesis": " · ".join(bits) if bits else "Steady lobbying",
        })
    rows.sort(key=lambda r: (-r["score"], -r["recent_amount_usd"]))

    # clusters: issue areas where more public companies lobby now than on average before
    def issue_tickers(k):
        out = defaultdict(set)
        for t, codes in issues_by[k].items():
            for c in codes:
                out[c].add(t)
        return out
    now_it = issue_tickers(recent_q)
    base_it = [issue_tickers(k) for k in base_qs]
    amt_by_issue, bills_by_issue, clients_by_issue, samples = defaultdict(float), defaultdict(Counter), \
        defaultdict(set), defaultdict(list)
    for r in recent:
        t = match(r["cn"])
        if not t:
            continue
        for c in r.get("i") or []:
            amt_by_issue[c] += r.get("a") or 0
            clients_by_issue[c].add(r["cn"][:60])
            for b in r.get("b") or []:
                bills_by_issue[c][b] += 1
            if len(samples[c]) < 5:
                samples[c].append({"date": (r.get("p") or "")[:10], "client": r["cn"][:60], "ticker": t,
                                   "amount": r.get("a") or 0})
    clusters = []
    for c, ts in now_it.items():
        before = (sum(len(b.get(c, ())) for b in base_it) / len(base_it)) if base_it else None
        if len(ts) < cluster_min_tickers or amt_by_issue[c] < cluster_min_amount:
            continue
        clusters.append({
            "issue": label(c), "issue_code": c,
            "n_clients": len(clients_by_issue[c]), "n_tickers": len(ts),
            "baseline_n_tickers": round(before, 1) if before is not None else None,
            "change_n_tickers": round(len(ts) - before, 1) if before is not None else None,
            "total_amount": round(amt_by_issue[c], 2),
            "top_tickers": [t for t, _ in sorted(((t, spend[recent_q].get(t, 0)) for t in ts),
                                                 key=lambda x: -x[1])][:8],
            "top_clients": sorted(clients_by_issue[c])[:8],
            "top_bills": [{"bill": b, "count": n} for b, n in bills_by_issue[c].most_common(5)],
            "sample_records": samples[c],
        })
    clusters.sort(key=lambda x: (-(x["change_n_tickers"] or 0), -x["total_amount"]))

    bills_tracked = defaultdict(lambda: {"clients": set(), "tickers": set(), "amount": 0.0})
    for row in rows:
        for b in row["bills_mentioned"]:
            bills_tracked[b]["clients"].add(row["client"] or row["ticker"])
            bills_tracked[b]["tickers"].add(row["ticker"])
            bills_tracked[b]["amount"] += row["recent_amount_usd"]
    bills_summary = sorted(({"bill": b, "n_clients": len(d["clients"]), "n_tickers": len(d["tickers"]),
                             "tickers": sorted(d["tickers"])[:10], "amount_usd": round(d["amount"], 2)}
                            for b, d in bills_tracked.items()), key=lambda x: (-x["n_tickers"], -x["amount_usd"]))

    return {
        "recent_quarter": recent_q, "baseline_quarters": base_qs, "counts": counts,
        "n_records_total": len(recent), "rows": rows, "clusters": clusters, "bills": bills_summary,
        "n_public_reports": sum(1 for r in recent if match(r["cn"])),
    }
