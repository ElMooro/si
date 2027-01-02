"""The two documents of the crisis alarm, from rows that are already here. Pure: no network, no clock."""
import ca_core as C
import ca_test as T
import copp_gate as G

START = "1996-01-02"
CASH = "Cash means Treasury bills: a fund that holds only those (SGOV or BIL), or a government money market fund. This is words on a screen. Nothing is sold or moved for you."
REPLAYS = ("2008-09-15", "2007-08-10", "2000-08-15", "1998-08-31", "2019-09-18", "2020-03-16")
SAY = ["The dollar isn't rising in Copp, so the alarm is off.", "The dollar is rising in Copp. No stock or ETF buys.",
       "The dollar and CCC bonds are both rising in Copp. The plumbing is starting to break. No stock or ETF buys.",
       "Repo spiked overnight while the dollar and CCC bonds rise. Go all in cash now."]
ENDS = ["", "It ends when the dollar's Copp turns down.", "It drops back when the dollar's Copp or the CCC bonds' Copp turns down.",
        "Red ends when the dollar's Copp or the CCC bonds' Copp turns down. Repo calming down alone doesn't end it."]


def pts(bp):
    """hundredths of a percent, said in percentage points"""
    return "%.2f" % (abs(bp or 0) / 100)


def _word(s):
    return {"r": "rising", "f": "falling"}.get(s, "missing")


def copp_reading(rows, today, turns=None, head=None):
    """one line's reading; head = the buy switch's own reading of the same line, used when it is as new"""
    q = G.reading(rows, today) if rows else {"s": None}
    if head and head.get("s") and (head.get("w") or "") >= (q.get("w") or ""):
        q = {k: head.get(k) for k in ("s", "since", "w", "v", "v4", "prev")}
    return q


def fresh(week, today, slack):
    return bool(week) and C.DN(today) - C.DN(week) <= slack


def reading_rows(today, dollar, ccc, oas, repo, iorb, last):
    """the three readings, always shown. last = {dollar: (day, value), ...}"""
    out = []
    for key, name, q, unit, slack, note in (("dollar", "Dollar index (DXY)", dollar, "", 12, ""), ("ccc", "CCC bonds: yield to worst", ccc, "%", 13, "")):
        ok = fresh(q.get("w"), today, slack)
        s = _word(q["s"]) if ok else "missing"
        out.append({"id": key, "name": name, "state": s, "bad": s == "rising", "ok": ok, "since": q.get("since") if ok else None, "copp": q.get("v"), "copp4": q.get("v4"), "week": q.get("w"),
                    "value": last[key][1] if last.get(key) else None, "unit": unit, "date": last[key][0] if last.get(key) else None,
                    "words": ("Copp is %s since %s." % (s, G._day(q["since"])) if ok else "No fresh Copp reading%s." % (": the last one is from " + G._day(q["w"]) if q.get("w") else ""))})
    out[1]["beside"] = {"name": "CCC spread over Treasuries", "state": _word(oas.get("s")), "since": oas.get("since"), "copp": oas.get("v"), "value": last["oas"][1] if last.get("oas") else None, "date": last["oas"][0] if last.get("oas") else None}
    x = repo[-1] if repo else None
    ok = bool(x) and C.DN(today) - x["d"] <= 6
    s = "missing" if not ok else "spike" if x["on"] else "calendar" if x["cal"] and (x["jump"] or 0) >= C.SPIKE_BP and x["over"] > 0 else "calm"
    r = {"id": "repo", "name": "Overnight repo (SOFR)", "state": s, "bad": s == "spike", "ok": ok, "since": None, "value": x["v"] if x else None, "unit": "%", "date": C.ISO(x["d"]) if x else None}
    if x:
        sp = C.spikes(repo)
        over = "%s points %s the top of the Fed's range" % (pts(x["over"]), "above" if x["over"] > 0 else "under") if round(x["over"]) else "right at the top of the Fed's range"
        r.update(jump=x["jump"], normal=x["normal"], over=x["over"], top=x["top"], low=x["low"], cal=x["cal"], iorb=iorb[1] if iorb else None, needs=C.SPIKE_BP,
                 last_spike=sp[-1] if sp else None, since=sp[-1]["from"] if s == "spike" else None)
        r["words"] = {"missing": "No fresh rate: the last one is from %s." % G._day(C.ISO(x["d"])), "spike": "Spiking: %s points above its normal, %s." % (pts(x["jump"]), over),
                      "calendar": "%s points above its normal, but it is a %s, when repo always jumps. It counts only if it lasts." % (pts(x["jump"]), x["cal"]),
                      "calm": "No spike: %s, %s." % ("%s points %s its normal" % (pts(x["jump"]), "above" if x["jump"] >= 0 else "below") if x["jump"] is not None else "no normal yet", over)}[s]
    else:
        r["words"] = "No rate read."
    out.append(r)
    return out


def decide(rows, was):
    """the level from the three readings as they stand now. was = the level the history ends on (it knows whether red is running)"""
    d, c, s = rows
    if not d["ok"]:
        return None
    if d["state"] != "rising":
        return 0
    if c["state"] != "rising":
        return 1
    return 3 if was == 3 or s["state"] == "spike" else 2


def notices(level, rows, day):
    d, c, s = rows
    out = []
    if not d["ok"]:
        out.append("The dollar has no fresh Copp reading, so stock and ETF buys stay closed until it is back.")
    if not c["ok"] and day < "1999-05-24":
        out.append("CCC bond figures start in December 1996, so their first Copp reading is from May 1999.")
    elif not c["ok"]:
        out.append("CCC bonds have no fresh Copp reading, so the alarm can't go past level 1 until it is back.")
    if not s["ok"]:
        out.append("The repo rate is late, so red can't start until it is back.")
    if c["state"] == "rising" and level == 0:
        out.append("CCC bonds are rising in Copp on their own: a notice, not a level.")
    if s["state"] == "spike" and level is not None and level < 2:
        out.append("Repo is spiking on its own: a warning by itself, but not red, because the dollar and CCC bonds aren't both rising.")
    if s["state"] == "calendar":
        out.append("Repo jumped on a %s. That happens for bookkeeping reasons and doesn't count unless it lasts." % s["cal"])
    return out


def head(today, made, level, since, rows, others=None, replay=None):
    doc = {"engine": "justhodl-crisis-alarm", "version": C.VERSION, "generated_at": made, "as_of": today, "level": level, "name": C.LEVELS[level] if level is not None else "No reading", "since": since,
           "say": SAY[level] if level is not None else "The dollar can't be read, so stock and ETF buys stay closed.", "buys_open": level == 0, "go_to_cash": level == 3,
           "ends": ENDS[level] if level is not None else "", "readings": rows, "notices": notices(level, rows, today), "cash": CASH}
    if others is not None:
        doc["others"] = others
    if replay:
        doc["replay"] = True
    return doc


def weekly_line(rows, today):
    c = G.copp(G.weekly(rows, today))
    return [G.iso(c[0][0] + 4), [round(v, 1) for _, v in c]] if c else None


def weekly_level(rows, since, n=2):
    w = [(a, v) for a, v in G.weekly(rows, None) if a >= since]
    return [G.iso(w[0][0] + 4), [round(v, n) for _, v in w]] if w and all(b[0] - a[0] == 7 for a, b in zip(w, w[1:])) else [[G.iso(a + 4) for a, _ in w], [round(v, n) for _, v in w]]


def build(today, made, D, gate=None, others=None, luck=300):
    """D = {dxy, ccc, oas, spx, total, bills: [(day, v)], rate, top, low: {day: v}, iorb: [(day, v)]}; gate = data/copp-gate.json"""
    m = (gate or {}).get("market") or {}
    repo = C.repo_line(D["rate"], D["top"], D["low"])
    dx_turns = (m.get("dxy") or {}).get("turns") or G.switches(D["dxy"], today)
    turns = {"dollar": dx_turns, "ccc": G.switches(D["ccc"], today), "oas": G.switches(D["oas"], today), "spx": G.switches(D["spx"], today)}
    days = [d for d, _ in D["spx"] if d >= C.DN(START)]
    now = C.DN(today)
    p = C.path(turns["dollar"], turns["ccc"], repo, days + ([now] if now > days[-1] else []))
    last = {k: (C.ISO(D[j][-1][0]), round(D[j][-1][1], 2)) for k, j in (("dollar", "dxy"), ("ccc", "ccc"), ("oas", "oas")) if D.get(j)}
    rows = reading_rows(today, copp_reading(D["dxy"], today, head=m.get("dxy")), copp_reading(D["ccc"], today), copp_reading(D["oas"], today), repo, D["iorb"][-1] if D.get("iorb") else None, last)
    level = decide(rows, p[-1][1])
    sp = C.spells(p)
    since = C.ISO(sp[-1][0]) if level == sp[-1][2] else today
    doc = head(today, made, level, since, rows, others)
    q = [x for x in p if x[0] <= days[-1]]
    mk = T.Market(D["spx"], D["total"], D["bills"])
    test = {"from": START, "to": C.ISO(days[-1]), "levels": [T.record(mk, q, n, luck) for n in (1, 2, 3)], "usual": T.usual(mk, days[0]), "red_then_his_rule": T.sell_and_wait(mk, q, turns["spx"]),
            "crises": T.crises(mk, q, repo, turns), "state": T.against(mk, q), "ccc_from": turns["ccc"][0][0], "repo_from": C.ISO(repo[0]["d"]), "sofr_from": "2018-04-03"}
    red = test["levels"][2]
    doc["record"] = {"red": len(red["starts"]), "red_right": red["right12"], "red_of": red["n12"], "missed": [c["id"] for c in test["crises"] if c["his"] and not c["most"]]}
    doc["spells"] = [[C.ISO(a), C.ISO(b) if b else None, v] for a, b, v in sp if (b or now) > now - 800]
    hist = {"engine": "justhodl-crisis-alarm", "version": C.VERSION, "generated_at": made, "as_of": today, "spells": [[C.ISO(a), C.ISO(b) if b else None, v] for a, b, v in sp], "turns": {k: [[w, s, v] for w, s, v in x] for k, x in turns.items()},
            "dollar": weekly_line(D["dxy"], today), "ccc": weekly_line(D["ccc"], today), "oas": weekly_line(D["oas"], today), "spx": weekly_level(D["spx"], days[0] - 400, 1), "dollar_px": weekly_level(D["dxy"], days[0] - 400), "ccc_y": weekly_level(D["ccc"], 0),
            "repo": {"d": [C.ISO(x["d"]) for x in repo], "v": [x["v"] for x in repo], "jump": [x["jump"] for x in repo], "over": [x["over"] for x in repo], "cal": [1 if x["cal"] else 0 for x in repo]},
            "spikes": C.spikes(repo), "test": test,
            "rule": {"levels": ["The dollar isn't rising in Copp.", "The dollar index is rising in Copp.", "The dollar index and the CCC bonds' yield to worst are both rising in Copp.", "Overnight repo spikes while both rise."],
                     "copp": (gate or {}).get("rule") or "Copp is rising once it stood higher than four weeks earlier on three Fridays in a row, and falling once it stood lower on three Fridays in a row.",
                     "spike": "An ordinary day %.2f points or more above repo's own normal (the middle of the last %d ordinary days) and above the top of the Fed's range." % (C.SPIKE_BP / 100, C.NORMAL_DAYS),
                     "calendar": "The last and first trading day of a month, two before and three after a quarter's end, and the mid-month Treasury settlement day are shown but never count.", "ends": ENDS[1:]},
            "replays": list(REPLAYS)}
    return doc, hist, {d: replay(d, made, D) for d in REPLAYS}


def replay(day, made, D):
    """the alarm as it stood on a past day, from what was known that morning"""
    n = C.DN(day)
    cut = {k: [x for x in D[k] if x[0] < n] for k in ("dxy", "ccc", "oas")}
    repo = C.repo_line({d: v for d, v in D["rate"].items() if d < n}, D["top"], D["low"])
    days = [d for d, _ in D["spx"] if C.DN(START) <= d <= n]
    p = C.path(G.switches(cut["dxy"], day), G.switches(cut["ccc"], day), repo, days)
    last = {k: (C.ISO(cut[j][-1][0]), round(cut[j][-1][1], 2)) for k, j in (("dollar", "dxy"), ("ccc", "ccc"), ("oas", "oas")) if cut[j]}
    empty = {"s": None}
    rows = reading_rows(day, *(G.reading(cut[k], day) if cut[k] else empty for k in ("dxy", "ccc", "oas")), repo, None, last)
    rows[2]["name"] = "Overnight repo (%s)" % ("SOFR" if day >= "2018-04-04" else "dealer survey")
    level = decide(rows, p[-1][1])
    return head(day, made, level, C.ISO(C.spells(p)[-1][0]), rows, None, True)


def others_from(docs):
    """what our other stress engines say today, beside the alarm; his alarm wins on buys"""
    out = []

    def put(name, href, say, worry, date):
        out.append({"name": name, "href": href, "say": say, "worry": worry, "date": (date or "")[:10]})
    d = docs.get("risk") or {}
    if d.get("call"):
        c = d["call"]
        put("Risk on and risk off", "/risk-on-off.html", "Risk %s since %s: %d of %d signs say risk on" % (c["state"], G._day(c["since"]), c["on"], c["of"]), c["state"] == "off", d.get("as_of"))
    d = docs.get("crisis") or {}
    if d.get("score") is not None:
        put("Crisis score", "/crisis-score.html", "%.0f of 100, %s. Its own alarm line is %d" % (d["score"], str(d.get("band", "")).lower(), d.get("alarm_at") or 85), d["score"] >= 75, d.get("as_of"))
    d = docs.get("money") or {}
    if d.get("now"):
        n = d["now"]
        put("Money markets", "/money-markets.html", "%s: %d of %d warning signs lit" % ("Calm" if not n["state"] else "Short of cash", n["lit"], n["n"]), bool(n["state"]), d.get("as_of"))
    d = docs.get("repo") or {}
    if d.get("repo_stress_score") is not None:
        put("Repo desk", "/repo.html", "Stress %.0f of 100, %s" % (d["repo_stress_score"], str(d.get("regime", "")).lower()), d["repo_stress_score"] >= 50, d.get("as_of"))
    d = docs.get("board") or {}
    b = next((x for x in d.get("blocks") or [] if x.get("id") in ("black_swan", "blackswan", "swan") or x.get("title") == "Black swan"), None)
    if b:
        put("Black swan signs", "/alarm-board.html", "%s: %s" % (str(b["band"]).capitalize(), (b.get("why") or [""])[0].rstrip(".")), b["level"] >= 2, d.get("as_of"))
    d = docs.get("plumb") or {}
    n = (d.get("headline") or {}).get("counts") or {}
    if n:
        bad = n.get("high", 0) + n.get("extreme", 0)
        put("Plumbing gauges", "/plumbing.html", "%d of %d gauges above normal, %d of them high" % (sum(n.values()) - n.get("normal", 0), sum(n.values()), bad), bad >= 3, d.get("generated_at"))
    return out
