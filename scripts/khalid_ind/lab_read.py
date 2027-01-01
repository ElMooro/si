"""lab only: every passage of the videos that speaks of trends, accumulation, distribution or tops, read by a free open model on this
machine. It answers with rules in its own words; a rule that repeats eight words of the passage in a row is thrown away. Counts are
printed, the rules leave only sealed to the working session."""
import hashlib, json, os, re, sys, time
import lab
SUBJ = ["start", "accumulation", "distribution", "top", "bottom", "trend_end", "trend_healthy", "false_break", "which_stock", "group", "volume", "exit", "other"]
SYS = """You read a passage from a video about trading and write down the RULES it teaches for reading a price chart. Go by the passage alone; never add what it does not say.

A rule names something that can be SEEN in prices, volume, time or other stocks, and what it means or what to do. Advice about feelings, discipline, money management or stories without a sign on the chart are not rules.

Write one line for each rule, at most six, the most exact first:
<subject> | <the rule in your own words, at most 35 words, with every number, length of time and order of events the passage gives>
Subjects: start (a big rise is beginning), accumulation (big buyers collect quietly), distribution (big holders sell into strength), top, bottom, trend_end (a trend is about to end or has turned), trend_healthy (a pause or pullback that is normal), false_break (a breakout or breakdown that fails), which_stock (which stock to pick), group (what the market, the sector or a sister stock must do), volume (what volume says), exit (when to sell), other.
Use your own words, do not copy sentences. If the passage teaches no such rule, write: none"""
def words(t): return re.findall(r"[a-z0-9$%.]+", t.lower())
def copied(rule, text, n=8):
    w, s = words(rule), " ".join(words(text))
    return any(" ".join(w[i:i + n]) in s for i in range(len(w) - n + 1))
def pieces(t, size=650):
    import reader as R
    out, now = [], []
    for s in re.split(r"(?<=[.!?;])\s+", re.sub(r"\s+", " ", re.sub("\u00a4[.!?;]*", " ", t))):
        w = s.split()
        while len(w) > size:
            if now: out.append(" ".join(now)); now = []
            out.append(" ".join(w[:size])); w = w[size - 40:]
        if len(now) + len(w) > size and now: out.append(" ".join(now)); now = []
        now += w
    if now: out.append(" ".join(now))
    return [p for p in out if len(p.split()) > 60]
SKIP = re.compile(r"Visual Page by Page|COMPLETE AUDIOBOOK - High|#STOCK MARKET AUDIO BOOKS|2,000,000", re.I)   # the same books twice
def chosen(V):
    out = []
    for k, v in V.items():
        ti = str(v["about"].get("title") or ""); ch = str(v["about"].get("channel") or "")
        if SKIP.search(ti): continue
        need = 3 if re.search("wyckoff", ti + ch, re.I) else 6
        for j, p in enumerate(pieces(" ".join(v["text"]))):
            n = {a: len(r.findall(p)) for a, r in lab.TOPIC.items()}
            s = sum(n.values()) - .5 * n["start"]
            if s >= need: out.append((k, j, p, round(s, 1)))
    return sorted(out, key=lambda x: hashlib.sha1(("%s%d" % x[:2]).encode()).hexdigest())
def go(i, of, minutes):
    t0 = time.time()
    V, total, whole = lab.videos()
    P = chosen(V); mine = P[i::of]
    print("videos", len(V), "passages", len(P), "words", sum(len(p[2].split()) for p in P), "mine", len(mine), flush=True)
    import reader as R
    rd = R.Reader("qwen36-35b", os.environ.get("CODE_AI_MODELS", "/tmp/models"), ctx=4096)
    out, thrown, done = [], 0, 0
    for k, j, p, s in mine:
        if time.time() - t0 > minutes * 60: break
        p = re.sub(r"<\|[^|]*\|>", " ", p)
        a = rd.ask([("system", SYS), ("user", "Passage:\n" + p + "\n\nRules:")], 420, ["\n\n"])
        rows = []
        for ln in a.split("\n"):
            m = re.match(r"\W*([a-z_]+)\W*\|\s*(.+)$", ln.strip())
            if m and m.group(1) in SUBJ:
                if copied(m.group(2), p): thrown += 1
                else: rows.append([m.group(1), m.group(2)[:330]])
        out.append([k, j, s, rows]); done += 1
        if done % 10 == 0: print("%5.0f s read %d of %d, rules %d, thrown away %d" % (time.time() - t0, done, len(mine), sum(len(r[3]) for r in out), thrown), flush=True)
    print("done", done, "of", len(mine), "rules", sum(len(r[3]) for r in out), "thrown", thrown)
    return json.dumps(out)
