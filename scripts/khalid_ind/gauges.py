"""gauges - the first indicators written from Khalid's notes: his ideas (the keys are the brain check's, each in our own words),
the parts that measure them, and the one thing each is asked to foresee, fixed before it was tested. Nothing here is tuned: spans
come from the note where it names one, otherwise 3 months for markets and a year for the economy."""
from __future__ import annotations


def P(x, op, want, n=None):
    p = {"x": x, "op": op, "want": want}
    if n:
        p["n"] = n
    return p


# every warning is asked the same two questions, every good sign the same two; both count as tries
ASK = {"danger": [{"of": "spx", "what": "fall5", "n": 63, "dir": 1}, {"of": "spx", "what": "fall10", "n": 126, "dir": 1}],
       "chance": [{"of": "spx", "what": "up", "n": 126, "dir": 1}, {"of": "spx", "what": "up", "n": 252, "dir": 1}]}
# the whole brain at once: nothing picked, every idea counts by how often he comes back to it
WHOLE = [
    {"id": "braindanger", "name": "Brain danger gauge", "kind": "danger", "of": "fall",
     "idea": "Every condition your notes call dangerous for stocks, read at once. The more often you come back to an idea, the more it counts."},
    {"id": "brainchance", "name": "Brain chance gauge", "kind": "chance", "of": "rise",
     "idea": "Every condition your notes call good for stocks, read at once. The more often you come back to an idea, the more it counts."}]
# readings of the later years looked at while these were being written (questions and variants), counted as tries that failed
SEEN_WHILE_WRITING = 84
G = [
    {"id": "crisis", "name": "Crisis signature", "kind": "danger", "how": "avg", "from": ["g5_001", "g5_002", "g5_003", "g2_003", "g3_080"],
     "idea": "A real crisis has a signature: the dollar jumps while oil and copper are dumped, short Treasury yields fall and company bonds are sold, all at the same time.",
     "parts": [P("dxy", "pct", 1, 63), P("oil", "pct", -1, 63), P("copper", "pct", -1, 63), P("y3m", "chg", -1, 63), P("baa", "chg", 1, 63)]},
    {"id": "three", "name": "Three alarms together", "kind": "danger", "how": "all", "from": ["g1_103", "g3_050"],
     "idea": "Credit, bond swings and currency swings each give false alarms alone. It counts when all three are stressed at once.",
     "parts": [P("baa", "vs_avg", 1, 252), P("bondvol", "level", 1), P("fxvol", "level", 1)]},
    {"id": "blood", "name": "Blood indicator", "kind": "danger", "how": "avg", "from": ["g5_032", "g3_031", "g3_034"],
     "idea": "Short bill yields falling away while junk bond spreads climb over their long average is money leaving risk for safety.",
     "parts": [P("y3m", "vs_avg", -1, 504), P("hy", "vs_avg", 1, 504), P("ccc", "vs_avg", 1, 504)]},
    {"id": "heart", "name": "Liquidity heartbeat", "kind": "chance", "how": "avg", "from": ["g1_018", "g1_019", "g1_026", "g1_140", "g2_008"],
     "idea": "Markets breathe with liquidity: the Fed's money left in markets growing, the dollar falling, company spreads narrowing and the money supply growing.",
     "parts": [P("netliq", "pct", 1, 63), P("dxy", "pct", -1, 126), P("baa", "chg", -1, 126), P("m2", "level", 1), P("y2", "chg", -1, 126)]},
    {"id": "cracks", "name": "Small cracks first", "kind": "danger", "how": "avg", "from": ["g1_038", "g1_039", "g5_077", "g5_080", "g7_035", "g2_051"],
     "idea": "Trouble travels down in size: emerging markets, small companies and banks lag first while the S&P 500 still sits near its high.",
     "parts": [P("eem/spx", "pct", -1, 126), P("small/spx", "pct", -1, 126), P("banks/spx", "pct", -1, 126), P("spx", "off_high", 1, 252)]},
    {"id": "easing", "name": "Fed rescue meter", "kind": "chance", "how": "avg", "from": ["g1_063", "g1_064", "g1_065", "g7_005", "g8_033"],
     "idea": "The Fed steps in when it hurts: junk spreads wide, bonds swinging, stocks far off their high and the 2-year yield already below the Fed's rate.",
     "parts": [P("baa", "level", 1), P("bondvol", "level", 1), P("spx", "off_high", -1, 252), P("y2-fed", "level", -1)]},
    {"id": "marketfed", "name": "Market against the Fed", "kind": "danger", "how": "avg", "from": ["g1_060", "g1_062", "g3_094", "g3_079"],
     "idea": "When the 2-year yield sinks well under the Fed's rate and long yields sit below short ones, the bond market says policy is too tight and cuts are coming because something breaks.",
     "parts": [P("y2-fed", "level", -1), P("y10-y3m", "level", -1), P("y2", "chg", -1, 63)]},
    {"id": "migrate", "name": "Volatility migration", "kind": "danger", "how": "avg", "from": ["g5_058", "g3_049", "g8_060"],
     "idea": "Swings move from bonds and currencies into stocks. Bonds and the dollar already swinging while the VIX is still calm is the early stage.",
     "parts": [P("bondvol", "level", 1), P("fxvol", "level", 1), P("vix", "level", -1)]},
    {"id": "spring", "name": "Coiled spring", "kind": "danger", "how": "avg", "from": ["g5_017", "g3_035", "g8_032"],
     "idea": "The market is riskiest when it looks safest: a very low VIX, very tight spreads and calm daily swings, with stocks far above their average.",
     "parts": [P("vix", "level", -1), P("baa", "level", -1), P("swings", "level", -1), P("spx", "vs_avg", 1, 252)]},
    {"id": "growth", "name": "Growth truth", "kind": "chance", "how": "avg", "from": ["g4_009", "g4_038", "g7_059", "g3_096"],
     "idea": "Copper against gold, cyclical stocks against staples and industrials against utilities say what growth is really doing before the data does.",
     "parts": [P("copper/gold", "pct", 1, 126), P("cyclical/staples", "pct", 1, 126), P("industry/utilities", "pct", 1, 126), P("semis/spx", "pct", 1, 126)]},
    {"id": "jobs", "name": "Jobs turn", "kind": "danger", "how": "avg", "from": ["g4_066", "g4_067", "g4_068", "g4_070", "g8_050"],
     "idea": "Once joblessness starts up from its low it keeps going: claims over a year ago, the jobless rate rising and hiring slowing.",
     "parts": [P("claims", "pct", 1, 252), P("claims", "off_low", 1, 252), P("jobless3", "level", 1), P("jobs", "level", -1)]},
    {"id": "inflation", "name": "Inflation light", "kind": "danger", "how": "avg", "from": ["g3_110", "g3_086", "g3_103", "g1_063"],
     "idea": "Inflation that is high and still pushed up by oil ties the Fed's hands and takes the cushion away from stocks.",
     "parts": [P("cpi", "level", 1), P("cpi", "chg", 1, 126), P("oil", "pct", 1, 252), P("y2", "chg", 1, 126)]},
    {"id": "housing", "name": "Housing and bonds first", "kind": "chance", "how": "avg", "from": ["g4_054", "g7_013", "g3_004", "g4_053"],
     "idea": "Recoveries start in the same order: bonds rally, building permits turn up, then stocks run.",
     "parts": [P("y10", "chg", -1, 126), P("permits", "chg", 1, 126), P("permits", "level", 1), P("baa", "chg", -1, 63)]},
    {"id": "squeeze", "name": "Dollar squeeze", "kind": "danger", "how": "avg", "from": ["g2_001", "g2_002", "g2_026", "g2_029", "g2_015"],
     "idea": "A dollar rising fast against everyone at once, the won and the Australian dollar first, with emerging markets sold, is a worldwide shortage of dollars.",
     "parts": [P("dxy", "pct", 1, 42), P("krw", "pct", 1, 63), P("aud", "pct", -1, 63), P("eem", "pct", -1, 63), P("dxy", "off_high", 1, 252)]},
    {"id": "carry", "name": "Carry unwind", "kind": "danger", "how": "avg", "from": ["g2_076", "g2_077", "g2_078", "g2_075", "g2_080"],
     "idea": "Trades paid for with borrowed yen end like a waterfall: the yen jumps, the Australian dollar and Japanese stocks drop and the VIX wakes up.",
     "parts": [P("jpy", "pct", -1, 21), P("aud", "pct", -1, 21), P("nikkei", "pct", -1, 21), P("vix", "chg", 1, 21)]},
    {"id": "bondfirst", "name": "Bond breakdown", "kind": "danger", "how": "avg", "from": ["g3_001", "g3_003", "g3_093", "g3_087"],
     "idea": "A weak bond market comes before a weak stock market: Treasuries far below their high, long yields jumping and bond swings rising.",
     "parts": [P("bond", "off_high", -1, 252), P("y10", "chg", 1, 126), P("bondvol", "chg", 1, 63), P("y30", "chg", 1, 126)]},
]
