"""Round 2 of the brain review (2026-12-21): every market idea from the brain notes and the TradingView notes, in our
own words (no note text). Generated from the private review catalog; edit only by regenerating.

RULES2: ideas with a history test, written in the bc_expr rule language.
WISDOM: ideas placed in an engine without a history test (buy checklist, sell rules, risk checks, weightings,
discipline) or waiting for data the system lacks. Page explanations, single-ticker views and set-aside notes stay in
the private catalog and are counted in REVIEW2 only.
"""

REVIEW2 = {
 "date": "2026-12-21",
 "brain_notes": 13075,
 "tradingview_notes": 3522,
 "tradingview_also_in_brain": 3071,
 "set_aside_before_reading": {
  "code": 253,
  "app_setup_text": 365,
  "one_placeholder_note_repeated": 324,
  "exact_repeats": 71
 },
 "read_in_context": 12379,
 "set_aside_while_reading": {
  "chat_or_setup_text": 2957,
  "code": 322,
  "fact_without_rule": 569,
  "duplicate_of_idea": 4,
  "company_profile": 228,
  "too_vague": 173,
  "other": 30
 },
 "ideas_found": 2100,
 "distinct_ideas": 880,
 "placed": {
  "tested_rule": 283,
  "weighting": 54,
  "risk_check": 197,
  "checklist": 107,
  "context": 140,
  "behavior": 60,
  "watchlist_note": 33,
  "set_aside": 6
 },
 "with_history_test": 446
}

RULES2 = [
 {
  "key": "g1_001",
  "theme": "Liquidity",
  "idea": "A deep fall in oil from its peak frees liquidity: the oil trade ties up less working capital, inflation eases and the dollar softens, so risk assets improve in the following months.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "from_hi(oil,12) < -30",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "% below 12m high",
  "line": -30
 },
 {
  "key": "g1_002",
  "theme": "Liquidity",
  "idea": "The year-over-year change in Fed securities holdings, bank securities holdings and reserve balances maps the liquidity cycle; when Fed holdings and reserves both turn negative y/y it marks crypto tops, both turning positive marks bottoms.",
  "stated": 19,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "fed_bs_shrink_btc",
  "expr": "(yoy(walcl) < 0) & (yoy(reserves) < 0)",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g1_003",
  "theme": "Liquidity",
  "idea": "Commercial bank lending is the bridge from Fed money to the real economy: banks starting to expand loans marks the start of a liquidity pump, peak loan growth marks the top.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(yoy(loans) > 0) & (chg(yoy(loans),6) > 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "loans % y/y",
  "line": 0
 },
 {
  "key": "g1_004",
  "theme": "Liquidity",
  "idea": "Fed QE mostly sits as bank reserves; the money that runs the economy comes from commercial bank lending (M2) and the eurodollar system, and every default destroys money many times over. Watch M2 and bank credit more than the Fed balance sheet.",
  "stated": 15,
  "investor": "",
  "engines": [
   "regime-verdict",
   "plumbing",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(yoy(m2) > 0) & (chg(yoy(m2),6) > 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "M2 % y/y",
  "line": 0
 },
 {
  "key": "g1_005",
  "theme": "Liquidity",
  "idea": "Bank reserves at the Fed are the best gauge of system liquidity (what liquidity really means); falling reserves, including nonborrowed reserves as in 2007-08, limit lending and tighten markets.",
  "stated": 37,
  "investor": "",
  "engines": [
   "brain-check",
   "plumbing",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "reserves_fall",
  "expr": "yoy(reserves) < -10",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "reserves % y/y",
  "line": -10
 },
 {
  "key": "g1_007",
  "theme": "Liquidity",
  "idea": "Rising risk-free overnight returns (RRP award rate, interest on reserves, 3-month bill) drain liquidity because cash parks at the Fed instead of lending; near-zero rates push money into risk assets.",
  "stated": 17,
  "investor": "",
  "engines": [
   "brain-check",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(tb3 > 1) & (lagm(tb3,12) < 0.5)",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "3m bill %",
  "line": 1
 },
 {
  "key": "g1_008",
  "theme": "Liquidity",
  "idea": "Liquidity matters more than earnings or multiples: as long as credit spreads stay narrow and keep narrowing, stocks can rise even while the Fed hikes.",
  "stated": 6,
  "investor": "",
  "engines": [
   "decision-desk",
   "credit-desk",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(chg(dff,12) > 0.5) & (chg(hy,6) < 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "HY OAS 6m change, pts",
  "line": 0
 },
 {
  "key": "g1_009",
  "theme": "Liquidity",
  "idea": "Liquidity, not earnings, moves prices (he weights it roughly 90/10): less liquidity means more risk and more liquidity less risk, and only a global liquidity reversal, usually a Fed rescue, ends a falling market.",
  "stated": 52,
  "investor": "Stanley Druckenmiller",
  "engines": [
   "decision-desk",
   "regime-verdict",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(from_hi(spx,12) < -20) & (pct(walcl,3) > 5)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "Fed assets % 3m",
  "line": 5
 },
 {
  "key": "g1_010",
  "theme": "Plumbing",
  "idea": "Funding spreads (TED-style: interbank or commercial funding rate minus the 3-month or 1-month bill; repo minus bill) near zero mean plenty of liquidity; widening means banks will lend less, so cut risk step by step as they widen and add cyclicals as they narrow. Interbank spikes have preceded black swans and been followed by QE.",
  "stated": 33,
  "investor": "",
  "engines": [
   "brain-check",
   "plumbing",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(ted,3) > 0.3",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "TED 3m change, pts",
  "line": 0.3
 },
 {
  "key": "g1_011",
  "theme": "Liquidity",
  "idea": "Bull and bear markets come from central bank policy, the liquidity cycle and the economy; ample liquidity with low or falling unemployment and easing inflation pushes cyclicals and the S&P 500 higher. The US tolerates tighter money than the rest of the world.",
  "stated": 7,
  "investor": "",
  "engines": [
   "decision-desk",
   "regime-verdict"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(yoy(m2) > 0) & (chg(unrate,12) <= 0) & (chg(yoy(cpi),6) < 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_012",
  "theme": "Liquidity",
  "idea": "Net liquidity (Fed assets minus the Treasury account minus reverse repo) is the Fed liquidity measure; cash in the TGA or RRP is sterilized. Use it as a conditioning variable, not a mechanical predictor (it decoupled in 2023-24).",
  "stated": 18,
  "investor": "",
  "engines": [
   "brain-check",
   "plumbing",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "net_liquidity_up",
  "expr": "pct(walcl - tga - rrp*1000,6) > 0",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "net liquidity % 6m",
  "line": 0
 },
 {
  "key": "g1_013",
  "theme": "Liquidity",
  "idea": "Crypto and risk assets dump as soon as liquidity just starts to drain: sell into strength when net liquidity rolls over from its high instead of waiting for price to break.",
  "stated": 6,
  "investor": "",
  "engines": [
   "sell-rules",
   "crypto",
   "brain-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(pct(walcl - tga - rrp*1000,3) < 0) & (from_hi(walcl - tga - rrp*1000,12) > -5)",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "net liquidity % 3m",
  "line": 0
 },
 {
  "key": "g1_014",
  "theme": "Liquidity",
  "idea": "Sell when liquidity growth goes flat and inflation starts spiking at the same time.",
  "stated": 1,
  "investor": "",
  "engines": [
   "sell-rules",
   "regime-verdict"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(absv(pct(walcl - tga - rrp*1000,3)) < 1) & (chg(yoy(cpi),3) > 0.5)",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_015",
  "theme": "Liquidity",
  "idea": "A Treasury cash account (TGA) build drains money like extra QT (about $300-500bn into the TGA hurts risk assets); TGA drawdowns inject liquidity.",
  "stated": 37,
  "investor": "",
  "engines": [
   "brain-check",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "net_liquidity_up",
  "expr": "chg(tga,3) > 300000",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "TGA 3m change, $mn",
  "line": 300000
 },
 {
  "key": "g1_016",
  "theme": "Liquidity",
  "idea": "Rising TGA, Treasury deposits at the Fed and reverse repo together (plus money fund cash) show money parked with the government instead of in markets: a liquidity drain and risk-off.",
  "stated": 19,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "net_liquidity_up",
  "expr": "chg(tga + rrp*1000, 3) > 300000",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "TGA+RRP 3m change, $mn",
  "line": 300000
 },
 {
  "key": "g1_017",
  "theme": "Liquidity",
  "idea": "A broad basket of liquidity-sensitive assets flags global liquidity turns: ex-US, EM and small-cap equity funds, EM and euro high yield, fallen angels, buyback achievers, Italy-core spreads, bank stocks, world PMI, Japan M3 and others; most turning together marks a global trend change.",
  "stated": 32,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "regime-verdict",
   "canary"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "((eem > avg(eem,10)) + (efa > avg(efa,10)) + (iwm > avg(iwm,10)) + (kre > avg(kre,10)) + (hy < avg(hy,10)) + (btp - bund < avg(btp - bund,10))) >= 4",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "members above 10m average",
  "line": 4
 },
 {
  "key": "g1_018",
  "theme": "Liquidity",
  "idea": "Weekly global-liquidity-turning-up checklist: Fed assets rising, RRP draining into markets, reserves rising, SOFR and repo calm, FRA-OIS falling, dollar falling, HY narrowing against IG, and HY, EM FX and small caps outperforming.",
  "stated": 40,
  "investor": "",
  "engines": [
   "buy-check",
   "plumbing",
   "regime-verdict"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "((pct(walcl,3) > 0) + (chg(rrp,3) < 0) + (pct(reserves,3) > 0) + (pct(broad,3) < 0) + (chg(hy,3) < 0) + (pct(ratio(iwm,spy),3) > 0)) >= 4",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "items improving",
  "line": 4
 },
 {
  "key": "g1_019",
  "theme": "Liquidity",
  "idea": "A composite liquidity pulse (global central bank balance sheets, dollar, RRP, curve, basis, credit spreads, TGA, ECB operations) turning up from a trough has marked major crypto bottoms and early bull runs; turning down marked tops.",
  "stated": 21,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto"
  ],
  "placement": "tested_rule",
  "same_as": "net_liquidity_up",
  "expr": "((pct(walcl,3) > 0) + (yoy(broad) < 0) + (chg(hy,3) < 0) + (chg(rrp,3) < 0) + (chg(tga,3) < 0)) >= 4",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "items easing",
  "line": 4
 },
 {
  "key": "g1_020",
  "theme": "Liquidity",
  "idea": "Broad hikes in interbank rates across countries (including Japan's 3-month rate) drain global liquidity; broad cuts pump it.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(tb3,6) > 0.5) & (chg(ea3m,6) > 0.5)",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "3m rates 6m change",
  "line": 0.5
 },
 {
  "key": "g1_022",
  "theme": "Liquidity",
  "idea": "A sharp jump in reverse repo balances has marked the end of crypto bull runs: money funds park cash at the Fed, draining speculative fuel.",
  "stated": 22,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(rrp,3) > 300",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "RRP 3m change, $bn",
  "line": 300
 },
 {
  "key": "g1_023",
  "theme": "Plumbing",
  "idea": "A spike in reverse repo pulls dollars out of markets and tends to push the dollar up and investors risk-off.",
  "stated": 24,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(rrp,3) > 300",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "RRP 3m change, $bn",
  "line": 300
 },
 {
  "key": "g1_024",
  "theme": "Plumbing",
  "idea": "Once the reverse repo cushion drains to near zero, further QT or a TGA rebuild drains bank reserves directly; repo stress (2019-style) follows and the Fed must slow or end QT and later add liquidity again. The Treasury can fund bills from RRP cash until then, not long bonds.",
  "stated": 45,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(rrp < 100) & (lagm(rrp,12) > 300) & (pct(walcl,6) < 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "RRP $bn",
  "line": 100
 },
 {
  "key": "g1_026",
  "theme": "Liquidity",
  "idea": "Track global liquidity first through central bank balance sheets (Fed, ECB, BOJ combined in dollars), then money supply in the US, euro area and Japan, then credit growth, asset prices and mood; one combined gauge is the system's heartbeat.",
  "stated": 14,
  "investor": "",
  "engines": [
   "regime-verdict",
   "plumbing",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(yoy(walcl) > 0) & (yoy(m2) > 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g1_031",
  "theme": "Liquidity",
  "idea": "Bond volatility (MOVE) and the 10-year high-quality corporate yield lead liquidity turns; the 30y-5y spread predicts the Fed balance sheet about a year ahead. High MOVE means low Treasury liquidity.",
  "stated": 12,
  "investor": "",
  "engines": [
   "brain-check",
   "bond-desk",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(move,6) < -20",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "MOVE 6m change",
  "line": -20
 },
 {
  "key": "g1_034",
  "theme": "Liquidity",
  "idea": "QE adds dollars, lowers US yields, weakens the dollar and fuels carry trades and EM and commodity rallies; QT does the reverse (2018 QT: DXY 89 to 97, lira -30%). Watch the Fed balance sheet and the dollar.",
  "stated": 39,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "fed_bs_shrink",
  "expr": "yoy(walcl) < 0",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "Fed assets % y/y",
  "line": 0
 },
 {
  "key": "g1_035",
  "theme": "Liquidity",
  "idea": "A Fed hike is a hike for the whole world: SOFR prices offshore dollars, foreign central banks must follow, dollar borrowers pay more and need more local currency, foreign-held Treasuries lose value, cross-border credit shrinks (Rey's global financial cycle); cuts work the other way.",
  "stated": 99,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "fed_hiking_em",
  "expr": "chg(dff,12) > 2",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "fed funds 12m change, pts",
  "line": 2
 },
 {
  "key": "g1_036",
  "theme": "Liquidity",
  "idea": "When the Fed is tightening and the dollar is rising almost nothing can rally (stocks, crypto, commodities, gold all fall).",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(dff,6) > 0.25) & (yoy(broad) > 0)",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_037",
  "theme": "Liquidity",
  "idea": "US risk assets need a Fed that is cutting or at least not hiking plus a soft dollar: lower rates lift Treasury and collateral values, foreign money flows in and crypto, gold, commodities and stocks rise together; easing eventually lifts inflation and forces the next tightening.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(dff,6) <= 0) & (broad < avg(broad,12))",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_038",
  "theme": "Liquidity",
  "idea": "Global liquidity drains in a set order: Pacific, Africa and frontier first, then EM small caps, developed markets, US micro and small caps, and the S&P 500 last; crashes in a levered system are sudden, so crypto holders should exit when global liquidity starts drying up.",
  "stated": 13,
  "investor": "",
  "engines": [
   "canary",
   "global-markets",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(eem,6) < -10) & (from_hi(spx,12) > -5)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "EM 6m %",
  "line": -10
 },
 {
  "key": "g1_039",
  "theme": "Liquidity",
  "idea": "Small caps crack first when global liquidity tightens because they carry the most leverage; the small-cap/S&P ratio breaking down while the S&P is near highs warns of broader weakness.",
  "stated": 9,
  "investor": "",
  "engines": [
   "canary",
   "leaders/strength",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(ratio(rut,spx),6) < -5) & (from_hi(spx,12) > -3)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "R2000/S&P 6m %",
  "line": -5
 },
 {
  "key": "g1_040",
  "theme": "Liquidity",
  "idea": "Risk-on is cheap money, abundant liquidity and confidence (falling yields, QE, weak dollar, low volatility); risk-off is tight money, a rising dollar, higher yields, QT and fear, with flows to Treasuries, cash, gold and defensives. Score the regime from where money flows (ETF flows, dollar, spreads, EM capital flows).",
  "stated": 63,
  "investor": "",
  "engines": [
   "regime-verdict",
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(dgs10,6) < 0) & (yoy(broad) < 0) & (vix < 20)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_044",
  "theme": "Plumbing",
  "idea": "EUR/HKD and EUR/SGD act as smoothed gauges of global dollar liquidity and carry flows into Asia (a sharp fall means dollar shortage and risk-off) and lead liquidity turns; short yields in Hong Kong, Singapore, Chile and Canada track the same, and crypto follows the inverted Hong Kong 3-year yield.",
  "stated": 13,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(eur,1) < -3",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "EUR/USD 1m %",
  "line": -3
 },
 {
  "key": "g1_046",
  "theme": "Liquidity",
  "idea": "The US monetary base (M0) and Japan M3 are global liquidity barometers because the dollar and yen are the two funding currencies; base money matters a lot for markets and little for the real economy, and Japan M3 growth peaks lined up with crypto tops.",
  "stated": 10,
  "investor": "",
  "engines": [
   "brain-check",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(yoy(mbase),6) > 0",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "base growth 6m change, pts",
  "line": 0
 },
 {
  "key": "g1_048",
  "theme": "Liquidity",
  "idea": "Stocks make their biggest gains not when the Fed first turns but when it sharply speeds up liquidity injection.",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(walcl,3) > 5",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "Fed assets % 3m",
  "line": 5
 },
 {
  "key": "g1_049",
  "theme": "Liquidity",
  "idea": "Right after a crisis forces heavy Fed money printing, the best buys are gold, silver and established crypto.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "crypto"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(walcl,3) > 15",
  "target": "gold_12m",
  "dir": 1,
  "window": 12,
  "unit": "Fed assets % 3m",
  "line": 15
 },
 {
  "key": "g1_050",
  "theme": "Liquidity",
  "idea": "A big plunge in the 30-year Treasury yield (with 2y swaps and the quality corporate yield) has always been followed by Fed QE, a coming liquidity turn.",
  "stated": 8,
  "investor": "",
  "engines": [
   "brain-check",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "yields_plunge",
  "expr": "chg(dgs30,3) < -1",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "30y 3m change, pts",
  "line": -1
 },
 {
  "key": "g1_051",
  "theme": "Liquidity",
  "idea": "Drivers of global liquidity: the business cycle, oil prices (exporter recycling), dollar weakness, low bond volatility, easy central banks, bank capital and cross-border credit. The dollar system must keep expanding; when the dollar and US rates rise and EM growth stalls together it freezes and the Fed must inject dollars.",
  "stated": 34,
  "investor": "",
  "engines": [
   "regime-verdict",
   "dollar-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(yoy(broad) > 5) & (chg(dgs2,6) > 0.5) & (pct(eem,6) < -10)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_055",
  "theme": "Liquidity",
  "idea": "A liquidity shortage feeds on itself: forced selling drains more liquidity and forces selling of everything until panic ends in capitulation, which is where bottoms form.",
  "stated": 27,
  "investor": "",
  "engines": [
   "bottom",
   "alarm-board",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(chg(move,3) > 20) & (chg(hy,3) > 1.5) & (from_hi(spx,6) < -15)",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_059",
  "theme": "Liquidity",
  "idea": "The most liquidity-sensitive asset classes are crypto, precious metals and tech; they move first and most when liquidity turns.",
  "stated": 1,
  "investor": "",
  "engines": [
   "decision-desk",
   "crypto",
   "commodities"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "pct(walcl,6) > 5",
  "target": "ndx_12m",
  "dir": 1,
  "window": 0,
  "unit": "Fed assets % 6m",
  "line": 5
 },
 {
  "key": "g1_060",
  "theme": "Liquidity",
  "idea": "Short yields lead the Fed: the 2-year (early warning), 1-year and 6-month (timing), fitted 1y/2y forward rates, the aggregate bond fund and the 1y-5y gap move a couple of months before policy changes; the curve un-inverting tends to coincide with the first cut. The gap between SOFR futures cut pricing and bill yields shows expected easing versus real funding cost.",
  "stated": 43,
  "investor": "",
  "engines": [
   "bond-desk",
   "regime-verdict",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "dgs2 - dff > 0.5",
  "target": "dgs10_chg6",
  "dir": 1,
  "window": 0,
  "unit": "2y minus fed funds, pts",
  "line": 0.5
 },
 {
  "key": "g1_061",
  "theme": "Liquidity",
  "idea": "When forward rates such as the 2-year signal coming hikes, exit risk assets and bonds into cash: once hiking starts liquidity shrinks month after month and the Fed won't reverse until stress hits. Near zero, watch the 2y and 6m yields for the first sign.",
  "stated": 3,
  "investor": "",
  "engines": [
   "sell-rules",
   "bond-desk",
   "brain-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(dgs2 - dff > 0.5) & (dff < 1)",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "2y minus fed funds, pts",
  "line": 0.5
 },
 {
  "key": "g1_062",
  "theme": "Liquidity",
  "idea": "In risk-off the 2-year yield falls below fed funds as money hides in safety and the market prices cuts.",
  "stated": 3,
  "investor": "",
  "engines": [
   "bond-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "dgs2 - dff < -0.5",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "2y minus fed funds, pts",
  "line": -0.5
 },
 {
  "key": "g1_063",
  "theme": "Liquidity",
  "idea": "The Fed is reactive, not anticipatory: it will not rescue stocks after 5-20% falls, but pivots when funding breaks (weak auctions, collateral strain, repo, a frozen Treasury market) or the MOVE index spikes. It fixes Treasury and repo breaks within days, credit within weeks, and would save the bond market before the currency.",
  "stated": 34,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk",
   "regime-verdict"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "z(move,36) > 2",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "MOVE z-score 3y",
  "line": 2
 },
 {
  "key": "g1_064",
  "theme": "Liquidity",
  "idea": "The Fed tolerates a few percent of market drop to fight inflation but its unofficial third mandate is a working system: it usually steps in once stocks fall more than about 20% if inflation is low, but waits until about 30% if inflation is high.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk",
   "bottom"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "((from_hi(spx,12) < -20) & (yoy(cpi) < 3)) | ((from_hi(spx,12) < -30) & (yoy(cpi) >= 3))",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "% below 12m high",
  "line": -20
 },
 {
  "key": "g1_065",
  "theme": "Liquidity",
  "idea": "High-yield spreads are the Fed's pain point because they set the cost of capital: when credit cracks and contagion spreads, the Fed is forced to cut or restart QE quickly.",
  "stated": 10,
  "investor": "",
  "engines": [
   "credit-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(hy,3) > 2",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "HY OAS 3m change, pts",
  "line": 2
 },
 {
  "key": "g1_066",
  "theme": "Liquidity",
  "idea": "Whether the Fed steps in decides the shape of a selloff: with an emergency facility or QE it is a 3-4 month blip and assets recover (2020, plumbing accidents of 2019, 2022 gilts, 2023 SVB); without it a 12-18 month bear with a hope rally before the real bottom.",
  "stated": 9,
  "investor": "",
  "engines": [
   "bottom",
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(spx,6) < -15) & ((chg(dff,2) < -0.4) | (pct(walcl,2) > 5))",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_067",
  "theme": "Liquidity",
  "idea": "When the Fed pivots to cutting after a hiking cycle it often signals panic: a big flush (up to about 50% in the worst cases) usually comes around the first cuts before the real rally, and the first cut is often too small to plug the hole. Exceptions are the 1995 and 1998 'mission accomplished' insurance cuts. Cutting cycles rarely stop at one or two moves.",
  "stated": 49,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk",
   "sell-rules"
  ],
  "placement": "tested_rule",
  "same_as": "first_cut",
  "expr": "(chg(dff,1) < -0.2) & (lagm(chg(dff,12),1) > 0.5)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_068",
  "theme": "Liquidity",
  "idea": "When eurodollar (now SOFR) futures finish falling and turn up, i.e. the market starts pricing cuts after a hiking cycle, the S&P 500 has gone on to drop sharply (he cites about 50%); the SOFR futures curve can flag repo trouble and a big selloff weeks or months ahead.",
  "stated": 8,
  "investor": "",
  "engines": [
   "brain-check",
   "bond-desk",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(dgs2 < hi(dgs2,12) - 1) & recent(chg(dff,12) > 1, 6)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "2y below 12m high, pts",
  "line": -1
 },
 {
  "key": "g1_069",
  "theme": "Liquidity",
  "idea": "When the Fed cuts with the S&P 500 within 2% of its all-time high, the index has been higher a year later every time (20 of 20, about +14% on average).",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(dff,1) < -0.1) & (from_hi(spx,240) > -2)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "% below 20y high",
  "line": -2
 },
 {
  "key": "g1_070",
  "theme": "Liquidity",
  "idea": "A strong economy beats rate cuts: many fast cuts mean the economy is crashing, so wishing for lots of cuts is wishing for trouble.",
  "stated": 9,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(dff,12) < -1.5",
  "target": "unrate_12m",
  "dir": 1,
  "window": 0,
  "unit": "fed funds 12m change, pts",
  "line": -1.5
 },
 {
  "key": "g1_071",
  "theme": "Liquidity",
  "idea": "Stocks usually dip early in a hiking cycle and recover toward its end as a pivot is priced, while long bonds are crushed (1977-81, 2015-18, 2022-23); rising rates alone are not a reason to sell stocks.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(dff,12) > 1) & (lagm(chg(dff,12),12) < 0.25)",
  "target": "tlt_12m",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_072",
  "theme": "Liquidity",
  "idea": "Judge tightening by the percentage change of the policy rate, not its level: 0.25% to 5.25% is a 20-fold jump and a far bigger shock than the level suggests.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "quant-tools"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(dff > 2 * lagm(dff,12)) & (lagm(dff,12) > 0.1)",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_074",
  "theme": "Liquidity",
  "idea": "Soros' imperial circle: relatively tight US money (rates above other countries) with heavy government spending is a recipe for an asset melt-up, as high rates draw capital in while fiscal spending lifts the economy.",
  "stated": 11,
  "investor": "George Soros",
  "engines": [
   "brain-check",
   "decision-desk",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(dff - ea3m > 1) & (chg(debt_gdp,12) > 2)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_075",
  "theme": "Liquidity",
  "idea": "Very high real rates held for long make the system fragile: over-borrowed firms choke, banks stop lending and something breaks, followed by a big correction; keep cash ready to buy then.",
  "stated": 12,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "regime-verdict"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "held(dff - yoy(core_cpi) > 2, 12)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "real fed funds %",
  "line": 2
 },
 {
  "key": "g1_076",
  "theme": "Liquidity",
  "idea": "Fast, steep hiking (several points within about 1-2 years) ends in a crisis within a few years because every crisis is a refinancing crisis; hikes bite as debt rolls (about 18 months later), banks holding old low-yield bonds lose deposits to bills and money funds (SVB 2023), and soft landings turn into crash landings.",
  "stated": 11,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "chg(dff,24) > 3",
  "target": "rec18",
  "dir": 1,
  "window": 0,
  "unit": "fed funds 24m change, pts",
  "line": 3
 },
 {
  "key": "g1_078",
  "theme": "Liquidity",
  "idea": "QE moves risk assets far more than rate cuts: cuts are steady fuel in a slowing economy and weaken near zero, while QE is the crisis bazooka, and growth stocks and crypto respond most.",
  "stated": 23,
  "investor": "",
  "engines": [
   "decision-desk",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "pct(walcl,6) > 10",
  "target": "ndx_12m",
  "dir": 1,
  "window": 0,
  "unit": "Fed assets % 6m",
  "line": 10
 },
 {
  "key": "g1_079",
  "theme": "Liquidity",
  "idea": "QT hurts risk assets more than hikes: hikes are a slow squeeze, QT pulls money out directly and hits hardest when large or sudden (over $50bn a month).",
  "stated": 22,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "fed_bs_shrink",
  "expr": "chg(walcl,3) < -150000",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "Fed assets 3m change, $mn",
  "line": -150000
 },
 {
  "key": "g1_080",
  "theme": "Liquidity",
  "idea": "When the Fed is predictable and the economy is sound, stocks and bitcoin can rise with hikes and a flat balance sheet (2015-17); active shrinking and surprises are what hurt.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(dff,12) > 0.5) & (absv(pct(walcl,12)) < 3)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_081",
  "theme": "Plumbing",
  "idea": "Every QT episode has ended in a repo or funding crisis: banks need far more reserves than the Fed thinks, so as reserves dwindle under QT plus heavy issuance, overnight cash gets dearer and something breaks within months (2019 repo, 2023 regional banks).",
  "stated": 46,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "reserves_fall",
  "expr": "(pct(walcl,6) < 0) & (pct(reserves,6) < -10)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "reserves % 6m",
  "line": -10
 },
 {
  "key": "g1_082",
  "theme": "Liquidity",
  "idea": "Signs the Fed is about to stop QT or restart QE: balance sheet stops shrinking, reserves near about $3T, repo/SOFR spikes without hikes, standing repo use rising, weak auctions, Treasury buybacks, stress indexes jumping.",
  "stated": 80,
  "investor": "",
  "engines": [
   "plumbing",
   "regime-verdict",
   "alarm-board"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(pct(walcl,6) < 0) & (reserves < 3000) & (sofr_max - effr > 0.15)",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_083",
  "theme": "Liquidity",
  "idea": "Rule of thumb: $1 trillion of balance sheet change is worth about 1 point of fed funds; hiking plus QT tightens more than the rate shows, cutting plus QE is mega easing.",
  "stated": 3,
  "investor": "",
  "engines": [
   "quant-tools",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(dff,12) - chg(walcl,12)/1000000 > 2",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "combined tightening, pts",
  "line": 2
 },
 {
  "key": "g1_088",
  "theme": "Liquidity",
  "idea": "When the Fed and ECB ease together, and a rising share of world central banks is cutting, the global equity tailwind is strongest (an earnings-revision index rebounding from a low adds to it).",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(dff,6) < 0) & (chg(ea3m,6) < 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_090",
  "theme": "Liquidity",
  "idea": "If the Fed is doing QE while long yields keep rising, the endgame for fiat is near (he names DXY 150 as that endgame).",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(walcl,6) > 5) & (chg(dgs10,6) > 0.5)",
  "target": "gold_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_092",
  "theme": "Liquidity",
  "idea": "Cuts work first through money liquidity, pushing sidelined money-fund cash into risk assets; the Fed also wants CEO confidence back (ISM above 50) and a narrower mortgage-to-10-year spread.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(dff,6) < 0) & (mort30 - dgs10 < avg(mort30 - dgs10,12))",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_093",
  "theme": "Plumbing",
  "idea": "A repo/SOFR spike above fed funds or the top of the target range (Sept 2019: 2% to about 10%) means banks lack cash and the Fed must inject; more than about 50bp over fed funds is a flashpoint, and quarter-end gaps of 20-28bp over the RRP rate in 2024-25 resembled the 2019 run-up. The standing repo facility now caps spikes.",
  "stated": 113,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "sofr_spike",
  "expr": "sofr_max - effr > 0.5",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "SOFR max minus EFFR, pts",
  "line": 0.5
 },
 {
  "key": "g1_100",
  "theme": "Plumbing",
  "idea": "Rickards' global liquidity crisis checklist: inverted eurodollar/SOFR futures curve, inverted Treasury curve, negative swap spreads and bills clearing below what the Fed pays overnight, all at once.",
  "stated": 8,
  "investor": "Jim Rickards",
  "engines": [
   "crisis-scorecard",
   "alarm-board",
   "plumbing"
  ],
  "placement": "risk_check",
  "same_as": "bills_below_ff",
  "expr": "(t10y2y < 0) & (tb3 < dff - 0.2)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_101",
  "theme": "Plumbing",
  "idea": "Leveraged Treasury basis trades (cash vs futures, roughly $1tn, on near-zero repo haircuts) are the likely accelerant of the next shock: a sudden yield spike or repo jump forces unwinds, everything gets sold, and the Fed has to step in.",
  "stated": 28,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "yield_spike",
  "expr": "(chg(dgs10,1) > 0.4) & (move > avg(move,12))",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "10y 1m change, pts",
  "line": 0.4
 },
 {
  "key": "g1_103",
  "theme": "Plumbing",
  "idea": "Read plumbing in three parts: credit (worst-rated spreads, repo), fixed income (MOVE, BTP-Bund) and currencies (DXY); stress in all three at once is the real crisis.",
  "stated": 3,
  "investor": "",
  "engines": [
   "crisis-scorecard",
   "plumbing",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(chg(hy,3) > 1) & ((chg(move,3) > 20) | (chg(btp - bund,3) > 0.5)) & (pct(dxy,3) > 3)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_104",
  "theme": "Plumbing",
  "idea": "Repo stress and a dollar surge together are the high-conviction crisis combo.",
  "stated": 3,
  "investor": "",
  "engines": [
   "crisis-scorecard",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(sofr_max - effr > 0.5) & (pct(dxy,1) > 2)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_107",
  "theme": "Plumbing",
  "idea": "Systemic stress dashboard: ECB CISS, euro sovereign stress, China and US systemic stress, OFR financial stress index and dealer fails; a sharp rise flags plumbing trouble.",
  "stated": 6,
  "investor": "",
  "engines": [
   "crisis-scorecard",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "chg(stlfsi,3) > 1",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "St. Louis stress 3m change",
  "line": 1
 },
 {
  "key": "g1_111",
  "theme": "Plumbing",
  "idea": "EM corporate and public-sector bond yields and spreads (and euro high yield) gauge eurodollar liquidity: a spike warns of an offshore dollar shortage, has come before eurodollar futures drops and marked ends of crypto runs.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "credit-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(em_oas,3) > 1",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "EM OAS 3m change, pts",
  "line": 1
 },
 {
  "key": "g1_114",
  "theme": "Plumbing",
  "idea": "Offshore dollar funding is a pawnshop run on collateral (often short JGBs, little haircut); borrowers are short the dollar and US rates, positions roll daily, and when lenders demand more margin or better collateral, banks sell yen for dollars, so the dollar spikes. USD/JPY breaking out of a long range is the warning.",
  "stated": 23,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "jpy > lagm(hi(jpy,120),1)",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "yen per dollar vs 10y high",
  "line": None
 },
 {
  "key": "g1_115",
  "theme": "Plumbing",
  "idea": "A shrinking US current account deficit or better terms of trade sends fewer dollars abroad, starving the eurodollar system and pushing the dollar up.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(trade,12) > 0",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "trade balance 12m change",
  "line": 0
 },
 {
  "key": "g1_116",
  "theme": "Plumbing",
  "idea": "Global dollar shortage spiral: new dollars come only from credit or the Fed; when world growth falters, dollar borrowers default, dollar supply shrinks and the dollar and VIX spike as everyone scrambles for scarce base dollars (musical chairs: about $5T base under $100T of dollar credit).",
  "stated": 38,
  "investor": "",
  "engines": [
   "dollar-desk",
   "alarm-board",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(yoy(dxy) > 8) & (chg(em_oas,6) > 1)",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_117",
  "theme": "Plumbing",
  "idea": "A rising dollar acts like a rate hike for everyone with dollar debt: when the dollar and US rates rise together during a global slowdown, FX-swap carry blows up and dollar borrowers abroad (e.g. Chinese developers) crack.",
  "stated": 19,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "dollar_surge_em",
  "expr": "(yoy(dxy) > 5) & (chg(dgs2,12) > 1)",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_118",
  "theme": "Plumbing",
  "idea": "The Japan minus US 2-year gap is the world's biggest carry trade and stands in for the old eurodollar futures chart; a fast compression or a volatility jump forces carry liquidations.",
  "stated": 12,
  "investor": "",
  "engines": [
   "dollar-desk",
   "global-markets",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "chg(dgs3mo - jp3m,3) < -1",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "US-Japan 3m gap 3m change, pts",
  "line": -1
 },
 {
  "key": "g1_120",
  "theme": "Plumbing",
  "idea": "FX swap costs follow the gap between US and foreign policy rates: when the Fed hikes while others stand still the cost of swapping into dollars jumps and eurodollar liquidity drains.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(dff - ea3m,12) > 1",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "US minus euro rate 12m change, pts",
  "line": 1
 },
 {
  "key": "g1_121",
  "theme": "Plumbing",
  "idea": "Eurodollar crisis signature: dollar surging, Korean won and Indian rupee dumping, Hong Kong, Japan, Chile, Peru and Finland stocks falling, repo fails rising, oil crashing, China and Europe weakening; five or more at once is the crisis.",
  "stated": 15,
  "investor": "",
  "engines": [
   "crisis-scorecard",
   "alarm-board",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "((pct(dxy,3) > 5) + (pct(krw,3) > 5) + (pct(hsi,3) < -10) + (pct(nikkei,3) < -10) + (pct(oil,3) < -20) + (pct(copper,3) < -15)) >= 4",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "signs active",
  "line": 4
 },
 {
  "key": "g1_122",
  "theme": "Plumbing",
  "idea": "Dollar-shortage dashboard: TED (fed funds or 3m rate minus bills), CP minus fed funds, EUR/USD cross-currency basis, BTP-Bund, MOVE and eurodollar/SOFR futures; widening together means dollar shortage, and the worst mix for the world is that plus a rising dollar.",
  "stated": 14,
  "investor": "",
  "engines": [
   "dollar-desk",
   "crisis-scorecard",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(chg(ted,3) > 0.2) & (chg(btp - bund,3) > 0.3)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_125",
  "theme": "Plumbing",
  "idea": "Short bill yields falling below fed funds while policy is unchanged (a 20bp drop is a big warning, 2008-style) show a scramble for top collateral; dealers even pay up for auction bills yielding less than the Fed's RRP because auction bills can be re-pledged.",
  "stated": 40,
  "investor": "",
  "engines": [
   "brain-check",
   "plumbing",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "bills_below_ff",
  "expr": "tb3 < dff - 0.2",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "3m bill minus fed funds, pts",
  "line": -0.2
 },
 {
  "key": "g1_126",
  "theme": "Plumbing",
  "idea": "The dollar's strength comes from collateral demand: about $1 quadrillion of derivatives must be collateralized and in a crisis banks accept only short dollar bills, so they bid bills below what the Fed pays and scramble for dollars; this collateral scramble drives dollar spikes despite weak US fundamentals.",
  "stated": 38,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "bills_below_ff",
  "expr": "tb3 < dff - 0.2",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "3m bill minus fed funds, pts",
  "line": -0.2
 },
 {
  "key": "g1_127",
  "theme": "Plumbing",
  "idea": "Japanese short bill yields collapsing (with the US 1-month) signal dollar collateral shortage: firms that cannot roll bill-backed dollar funding swap yen collateral, bidding up Japanese bills; it shows stress in the yen carry trade.",
  "stated": 11,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(jp3m,3) < -0.2",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "Japan 3m 3m change, pts",
  "line": -0.2
 },
 {
  "key": "g1_128",
  "theme": "Plumbing",
  "idea": "The Hang Seng is the best stock-index proxy for eurodollar liquidity: offshore dollars flow through Hong Kong and Singapore into Asian assets, so a deep Hang Seng fall signals global liquidity drying up.",
  "stated": 8,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "hang_seng",
  "expr": "pct(hsi,12) < -20",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "Hang Seng % y/y",
  "line": -20
 },
 {
  "key": "g1_130",
  "theme": "Plumbing",
  "idea": "A government bond selloff shrinks the collateral pool while rising rate volatility raises haircuts, so dealers lend less; both together cut liquidity.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "bond-desk",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(dgs10,3) > 0.5) & (chg(move,3) > 20)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_131",
  "theme": "Plumbing",
  "idea": "When collateral gets scarce (high MOVE, strong dollar) dealers raise haircuts and the leverage AAA collateral supports collapses (e.g. 30-to-1 to 3-to-1), so a small re-rating of weak collateral forces a scramble for Treasuries.",
  "stated": 7,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(move,3) > 20) & (pct(dxy,3) > 3)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g1_138",
  "theme": "Plumbing",
  "idea": "Italian BTPs back nearly half of euro repo; when the BTP-Bund spread blows out (toward 250bp) Italy shifts from core to periphery collateral, stressing European funding.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "bond-desk",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "btp_bund",
  "expr": "btp - bund > 2.5",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "BTP-Bund, pts",
  "line": 2.5
 },
 {
  "key": "g1_139",
  "theme": "Liquidity",
  "idea": "The Fed balance sheet (its Treasury holdings, y/y) growing adds liquidity and shrinking drains it; the y/y change crossing zero marks liquidity trend reversals. Watch it weekly because the Fed sometimes eases quietly without announcing it.",
  "stated": 17,
  "investor": "",
  "engines": [
   "brain-check",
   "plumbing",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "fed_bs_shrink",
  "expr": "cross_dn(yoy(walcl), 0)",
  "target": "spx_12m",
  "dir": -1,
  "window": 12,
  "unit": "Fed assets % y/y",
  "line": 0
 },
 {
  "key": "g1_140",
  "theme": "Liquidity",
  "idea": "Liquidity composite: a low dollar, low fed funds, low MOVE and low corporate spreads mean abundant liquidity; high readings mean scarce liquidity.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "plumbing",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "((z(dxy,36) < 0) + (z(dff,36) < 0) + (z(move,36) < 0) + (z(ig,36) < 0)) >= 3",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "components below 3y average",
  "line": 3
 },
 {
  "key": "g2_001",
  "theme": "Dollar",
  "idea": "A broad dollar up strongly over a year (more than about 5%) acts like global QT: it tightens dollar funding everywhere, squeezes dollar debtors and commodities, and comes before weaker stocks, crypto and other risk assets; a falling dollar works like QE.",
  "stated": 49,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "dollar_surge",
  "expr": "pct(broad,12) > 5",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 5
 },
 {
  "key": "g2_002",
  "theme": "Dollar",
  "idea": "Speed matters more than level for the dollar: a dollar rise of about 7% within two months is a serious global warning, and a dollar that goes parabolic usually keeps rising until stocks crash and something breaks (2008, March 2020); one of the failed leveraged carry trades is usually inside.",
  "stated": 28,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "pct(dxy,2) >= 7",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "% over 2 months",
  "line": 7
 },
 {
  "key": "g2_003",
  "theme": "Dollar",
  "idea": "A sudden dollar jump together with a sudden slump in commodities marks a worldwide financial crisis and contraction.",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "commodities"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(dxy,3) > 5) & (pct(oil,3) < -20)",
  "target": "rec12",
  "dir": 1,
  "window": 6,
  "unit": "% over 3 months",
  "line": 5
 },
 {
  "key": "g2_004",
  "theme": "Dollar",
  "idea": "When the Fed drains liquidity (shrinking balance sheet or rates high and rising) while the dollar rises, almost nothing can rally - stocks, commodities, gold and crypto fall together; favour cash and quality. When the Fed injects and the dollar falls, everything rallies.",
  "stated": 18,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk",
   "plumbing",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(dxy,12) > 5) & ((pct(walcl,12) < 0) | (chg(dff,12) > 1))",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 5
 },
 {
  "key": "g2_005",
  "theme": "Dollar",
  "idea": "Dollar levels as a stress line: DXY around 110-115 would blow up global markets; a move toward 120-140 means risk-off where nearly every asset but the dollar falls, and with far more debt now about 130 could break the world (the Plaza Accord came near 150); DXY falling toward 80 is risk-on. A dollar at multi-decade highs with stretched US valuations tends to end in a deliberate devaluation or a crash.",
  "stated": 14,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "dollar_surge",
  "expr": "dxy >= 110",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "DXY",
  "line": 110
 },
 {
  "key": "g2_006",
  "theme": "Dollar",
  "idea": "The dollar drives crypto: DXY above about 104 and rising is risk-off for crypto; dollar tops mark crypto bottoms (2020 dollar low started the bull, 2022 spike to 114 crushed crypto). The inverted dollar (1/DXY) reads liquidity: more dollars in circulation means a falling DXY and rising bitcoin.",
  "stated": 33,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(dxy > 104) & (pct(dxy,3) > 0)",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "DXY",
  "line": 104
 },
 {
  "key": "g2_007",
  "theme": "Dollar",
  "idea": "A spiking dollar index marks the end of crypto bull runs and risk-on: it tightens dollar funding, raises dollar debt burdens and unwinds carry trades.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(dxy,12) > 8",
  "target": "btc_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 8
 },
 {
  "key": "g2_008",
  "theme": "Dollar",
  "idea": "A falling dollar (for example down 5% over a year) means global liquidity is rising and financial conditions ease, especially for emerging markets; it is one of the strongest signals for a crypto bull run.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "dollar_surge_em",
  "expr": "pct(dxy,12) < -5",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": -5
 },
 {
  "key": "g2_009",
  "theme": "Dollar",
  "idea": "A strong dollar hurts US growth stocks and risk assets; a weak dollar lifts them.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "dollar_surge",
  "expr": "pct(dxy,12) > 5",
  "target": "ndx_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 5
 },
 {
  "key": "g2_010",
  "theme": "Dollar",
  "idea": "Interest-rate gaps drive the dollar: Fed hikes and a wider US rate gap over Europe, Japan and China pull money into dollars (paid more to hold what the world already needs for trade) and hikes also slow dollar loan creation; the dollar follows the 2-year yield with a couple of months' lag.",
  "stated": 68,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "rate_gap_dollar",
  "expr": "chg(dgs2,6) > 1",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "pts over 6 months",
  "line": 1
 },
 {
  "key": "g2_011",
  "theme": "Dollar",
  "idea": "The 10-year Treasury yield and the dollar move together: a Treasury selloff turbo-charges the dollar (and pressures gold, which pays nothing), while falling yields and cut expectations weaken it; a rising dollar during a bond selloff means money is coming into the US, not leaving. A total bond fund topping and turning down warns the dollar has bottomed.",
  "stated": 15,
  "investor": "Brent Johnson",
  "engines": [
   "brain-check",
   "dollar-desk",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(dgs10,6) > 1",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "pts over 6 months",
  "line": 1
 },
 {
  "key": "g2_012",
  "theme": "Dollar",
  "idea": "The US-Germany (and US-China) yield gap reflects who is growing faster: a widening US-Germany 10-year spread means the US is outperforming and the dollar rises against the euro.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "rate_gap_dollar",
  "expr": "chg(dgs10 - bund, 6) > 0.5",
  "target": "eur_3m",
  "dir": -1,
  "window": 0,
  "unit": "pts over 6 months",
  "line": 0.5
 },
 {
  "key": "g2_013",
  "theme": "Dollar",
  "idea": "Fast Fed hikes create rate volatility that sinks the leveraged global bond market, triggering a risk-off where everything is sold for dollars; a global bond selloff means deleveraging and a rising DXY.",
  "stated": 8,
  "investor": "",
  "engines": [
   "brain-check",
   "bond-desk",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "move > 130",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "MOVE",
  "line": 130
 },
 {
  "key": "g2_014",
  "theme": "Dollar",
  "idea": "Dollar turns can be read from assets that move opposite it on monthly charts: a copper top marks a dollar bottom and a copper bottom a dollar top; EM local bonds, German stocks, euro-area PMI, the Fed's foreign-currency assets and the real broad dollar also lead DXY turns, and the 1y-10y / 2y-10y spreads flag coming dollar surges.",
  "stated": 27,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "commodities"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(copper,12) < -10) & recent(from_hi(copper,12) > -1, 6)",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "% below 12m high",
  "line": -10
 },
 {
  "key": "g2_015",
  "theme": "Dollar",
  "idea": "The dollar rising while bond yields fall is a bad combination: it marks eurodollar collateral stress or a global flight to safety and a weakening world economy, worst for EM.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "global-markets"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(dxy,3) > 2) & (chg(dgs10,3) < -0.25)",
  "target": "eem_6m",
  "dir": -1,
  "window": 0,
  "unit": "% over 3 months",
  "line": 2
 },
 {
  "key": "g2_016",
  "theme": "Dollar",
  "idea": "The dollar falling while Treasury yields jump and stocks fall is unusual for the US: it means foreigners are dumping US assets and confidence is fading, and it can send the VIX toward 50 quickly.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(dxy,3) < -3) & (chg(dgs10,3) > 0.5) & (pct(spx,3) < 0)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "% over 3 months",
  "line": -3
 },
 {
  "key": "g2_017",
  "theme": "Dollar",
  "idea": "Money that flows into the dollar on inflows (not a crash) eventually lands in US assets, pushing US stocks to new highs with a lag of a couple of months; rising yields push money from bonds into stocks.",
  "stated": 7,
  "investor": "Brent Johnson",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(dxy,6) > 5) & (vix < 20)",
  "target": "spx_6m",
  "dir": 1,
  "window": 0,
  "unit": "% over 6 months",
  "line": 5
 },
 {
  "key": "g2_018",
  "theme": "Dollar",
  "idea": "Dollar milkshake: high US rates over a weak, fragile world suck global capital into US Treasuries and stocks (yen carry included), lifting the dollar and US assets even as the world slows; the US goes bankrupt last, foreign bond markets break first (2022: China, gilts, Italy, Japan).",
  "stated": 45,
  "investor": "Brent Johnson",
  "engines": [
   "brain-check",
   "decision-desk",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "milkshake",
  "expr": "(dff - ea3m > 2) & (pct(dxy,12) > 0)",
  "target": "spx_vs_eem_6m",
  "dir": 1,
  "window": 0,
  "unit": "pts gap",
  "line": 2
 },
 {
  "key": "g2_019",
  "theme": "Dollar",
  "idea": "Soros's imperial circle: relatively tight money plus heavy government spending in an attractive economy pulls in foreign capital, so the dollar, US stocks and Treasuries rise together in a self-reinforcing loop (1982-85, 2023-24) until the strain on the world forces a coordinated reversal and a crash (Plaza 1985, October 1987).",
  "stated": 39,
  "investor": "George Soros",
  "engines": [
   "dollar-desk",
   "decision-desk",
   "regime-verdict"
  ],
  "placement": "weighting",
  "same_as": "milkshake",
  "expr": "(dff - ea3m > 2) & (pct(dxy,12) > 5) & (pct(spx,12) > 10)",
  "target": "spx_vs_eem_6m",
  "dir": 1,
  "window": 0,
  "unit": "pts gap",
  "line": 2
 },
 {
  "key": "g2_021",
  "theme": "Dollar",
  "idea": "In any global turmoil, even turmoil that starts in the US, money runs to the dollar and Treasuries because nothing else is deep and liquid enough (Prasad's dollar trap); a Treasury selloff that forces foreign easing makes the dollar rally self-reinforcing.",
  "stated": 38,
  "investor": "Eswar Prasad",
  "engines": [
   "brain-check",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "vix > 30",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "VIX",
  "line": 30
 },
 {
  "key": "g2_022",
  "theme": "Dollar",
  "idea": "The dollar is counter-cyclical and relative: it falls when the world economy does well and rips higher in downturns, crises and dollar shortages because fewer loans and more defaults destroy dollars; when the rest of the world is in trouble there is nowhere to hide but the dollar. Never be short the dollar into a recession or crisis.",
  "stated": 18,
  "investor": "",
  "engines": [
   "dollar-desk",
   "sell-rules",
   "decision-desk",
   "brain-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "pct(indpro,12) < 0",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g2_023",
  "theme": "Dollar",
  "idea": "The dollar is the single most important variable in a macro portfolio and the first gauge to check: global indexes are priced in dollars, so a strong dollar breaks them and a weak dollar is the biggest engine of global liquidity; get the dollar call before any other asset call.",
  "stated": 22,
  "investor": "",
  "engines": [
   "decision-desk",
   "dollar-desk",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "pct(dxy,12) < -5",
  "target": "efa_12m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": -5
 },
 {
  "key": "g2_024",
  "theme": "Dollar",
  "idea": "The dollar is a relative game: it can rise without Fed hikes when other central banks ease faster or foreign growth weakens (2014-19, mid-2023), so watch the ECB, BoJ, PBoC and BoE as closely as the Fed; repeated foreign stimulus and bailouts signal struggling economies.",
  "stated": 7,
  "investor": "Brent Johnson",
  "engines": [
   "dollar-desk",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(chg(ea3m,6) < -0.5) & (chg(dff,6) > -0.25)",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "pts over 6 months",
  "line": -0.5
 },
 {
  "key": "g2_025",
  "theme": "Dollar",
  "idea": "Rising commodities plus a rising dollar squeeze the rest of the world twice because commodities are priced in dollars (10% + 10% is about 20% in local money): offshore credit crunch, recession pressure on importers and an even stronger dollar.",
  "stated": 29,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "commodities",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "dollar_oil_em",
  "expr": "(pct(dxy,12) > 10) & (pct(oil,12) > 10)",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 10
 },
 {
  "key": "g2_026",
  "theme": "Dollar",
  "idea": "Signs of a global dollar shortage tend to appear together: currencies falling against the dollar, rising dollar interbank and offshore borrowing costs, wider cross-currency basis, FX volatility, EM debt stress, falling FX reserves, swap-line use, a rush into Treasuries and dollar-debtor defaults; a composite gauge should sum them.",
  "stated": 35,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "plumbing",
   "dollar-desk",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(dxy,3) > 3) & (chg(em_oas,3) > 0.5)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "% over 3 months",
  "line": 3
 },
 {
  "key": "g2_029",
  "theme": "Dollar",
  "idea": "Every currency losing value against the dollar at once warns that a storm has already gathered abroad (Asia 1997-98); the won and rupee falling hard are clean early warnings (2008). Mass devaluations by China, Europe, Japan and EM make the dollar rise too fast and crash markets until the Fed prints and cuts.",
  "stated": 18,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "global-markets",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(krw,3) > 5) & (pct(aud,3) < -5) & (pct(eur,3) < -3)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% over 3 months",
  "line": 5
 },
 {
  "key": "g2_032",
  "theme": "Dollar",
  "idea": "DXY reflects foreign demand for dollar assets: foreigners buying US stocks and Treasuries lifts the dollar; a multi-year dollar slide (2001-2008) warned that the US was in trouble.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(dxy,24) < -15",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "% over 24 months",
  "line": -15
 },
 {
  "key": "g2_034",
  "theme": "Dollar",
  "idea": "Floating currencies move in large multi-year waves (dollar bull and bear markets last about 5-7 years) with symmetric upside and downside, so follow the established trend rather than fade it; central banks moving reserves from dollars to gold could start a multi-year dollar bear.",
  "stated": 6,
  "investor": "George Soros",
  "engines": [
   "brain-check",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(dxy,12) > 0",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g2_035",
  "theme": "Dollar",
  "idea": "Currency indexes trade well on simple 3-month momentum (long if above the level 3 months ago, short if below): about S&P-like returns over 40 years, uncorrelated, and it gained in 2008 via the yen and dollar; combine uncorrelated signals and size modestly.",
  "stated": 9,
  "investor": "",
  "engines": [
   "quant-tools",
   "brain-check",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(eur,3) > 0",
  "target": "eur_3m",
  "dir": 1,
  "window": 0,
  "unit": "% over 3 months",
  "line": 0
 },
 {
  "key": "g2_036",
  "theme": "Dollar",
  "idea": "Major currencies trade in bands and mean-revert from the top back to support over time (unlike crypto, penny stocks or commodities); developed economies grow alike, so their FX stays range-bound; strong-fundamental currencies revert, crisis currencies keep falling. Trade them on the 3-month chart.",
  "stated": 14,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "quant-tools"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "rank(eur,60) < 10",
  "target": "eur_3m",
  "dir": 1,
  "window": 0,
  "unit": "percentile in 5 years",
  "line": 10
 },
 {
  "key": "g2_037",
  "theme": "Dollar",
  "idea": "Get cautious as the dollar nears the top of its trading range, even before it breaks out; a breakout above the range means eurodollar lenders are charging a higher risk premium, and a sideways dollar means the global economy is undecided.",
  "stated": 1,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules",
   "dollar-desk",
   "brain-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "from_hi(dxy,24) > -2",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "% below 24m high",
  "line": -2
 },
 {
  "key": "g2_039",
  "theme": "Dollar",
  "idea": "QE and Fed swap lines add dollar supply and push DXY down short term, QT shrinks it and pushes DXY up; swap loans must be repaid with interest, so every fix builds more dollar demand and the dollar tends to rise long term.",
  "stated": 10,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(walcl,12) < 0",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g2_045",
  "theme": "Global",
  "idea": "Money flows into emerging markets under Fed QE and good times and back to the US under QT and turmoil; EM is at the mercy of Fed policy, and energy-independent countries keep stronger currencies.",
  "stated": 17,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "fed_bs_shrink",
  "expr": "pct(walcl,12) < 0",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g2_046",
  "theme": "Dollar",
  "idea": "Fast rate rises in the US raise EM borrowing costs and pull hot money out: other currencies get sold for dollars, FX reserves drain, pegs strain, and foreign central banks cannot defend their currencies with hikes or intervention until the Fed eases; EMs with strong growth, low inflation and big reserves hold up best.",
  "stated": 17,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "fed_hiking_em",
  "expr": "chg(dff,12) > 2",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "pts over 12 months",
  "line": 2
 },
 {
  "key": "g2_047",
  "theme": "Global",
  "idea": "Emerging-market stocks mimic global liquidity because they depend on dollar inflows: a growing Fed balance sheet with a low reverse repo lifts EEM, tightening sinks it.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "net_liquidity_up",
  "expr": "pct(walcl - rrp*1000 - tga, 12) > 0",
  "target": "eem_12m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g2_048",
  "theme": "Dollar",
  "idea": "A strong dollar starves the rest of the world of capital: the global economy contracts, other currencies sink and crises build outside the US; a weak dollar boosts global growth.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "dollar_surge_em",
  "expr": "pct(dxy,12) > 5",
  "target": "efa_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 5
 },
 {
  "key": "g2_049",
  "theme": "Global",
  "idea": "Emerging markets are the best gauge of global liquidity, risk appetite and growth: the system needs EM as the growth engine while the US supplies dollars; when EM growth peaks, defaults shrink money and liquidity vanishes, and simultaneous recessions in major EMs have always led to a global financial crisis.",
  "stated": 10,
  "investor": "",
  "engines": [
   "global-markets",
   "decision-desk",
   "canary",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "pct(eem,6) < -10",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "% over 6 months",
  "line": -10
 },
 {
  "key": "g2_050",
  "theme": "Global",
  "idea": "The MSCI EM Asia index tracks global liquidity and has lined up with every crypto top and bottom.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(eem,6) < -10",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "% over 6 months",
  "line": -10
 },
 {
  "key": "g2_051",
  "theme": "Global",
  "idea": "Crises start in the periphery and roll to the US last: weakness shows first in frontier and Pacific markets, then EM and developed markets; a strong dollar and rising US yields break foreign sovereigns first. EM breaking down while the S&P 500 is still strong warns US stocks will follow with a lag.",
  "stated": 16,
  "investor": "",
  "engines": [
   "brain-check",
   "canary",
   "global-markets",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(from_hi(eem,12) < -15) & (from_hi(spx,12) > -5)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% below 12m high",
  "line": -15
 },
 {
  "key": "g2_052",
  "theme": "Global",
  "idea": "When US markets have trouble, markets outside the US get hit even harder; the US stays the preferred home for capital even in crises.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "from_hi(spx,12) < -10",
  "target": "spx_vs_eem_6m",
  "dir": 1,
  "window": 0,
  "unit": "% below 12m high",
  "line": -10
 },
 {
  "key": "g2_053",
  "theme": "Global",
  "idea": "EM indexes are something to rent, not own: dollar-denominated, full of failed economies, with extreme losses in risk-off; fast GDP growth does not mean high stock returns (China, India vs the US). Own EM only tactically when the dollar is weakening, and judge EM returns in dollars because currency depreciation, inflation and geopolitics eat them.",
  "stated": 21,
  "investor": "",
  "engines": [
   "buy-check",
   "decision-desk",
   "global-markets",
   "brain-check"
  ],
  "placement": "checklist",
  "same_as": "dollar_surge_em",
  "expr": "pct(dxy,6) < -3",
  "target": "eem_12m",
  "dir": 1,
  "window": 0,
  "unit": "% over 6 months",
  "line": -3
 },
 {
  "key": "g2_054",
  "theme": "Global",
  "idea": "Plant and harvest: the US weakens the dollar and capital floods EM; later it tightens, the dollar turns up, EM bull markets end and capital returns to the US, with the S&P 500 making new highs a few months later.",
  "stated": 4,
  "investor": "Yanis Varoufakis",
  "engines": [
   "brain-check",
   "decision-desk",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(eem,12) > 20) & (pct(dxy,3) > 2)",
  "target": "spx_vs_eem_6m",
  "dir": 1,
  "window": 0,
  "unit": "% over 3 months",
  "line": 2
 },
 {
  "key": "g2_055",
  "theme": "Global",
  "idea": "Capital flight sign: a country's stock market falling while the dollar rises against its currency, confirmed by falling bank deposits and rising local yields. Checklist: sudden currency slide, worse balance of payments, falling reserves, rush into gold, abrupt hikes or yield spikes, bank runs, capital controls.",
  "stated": 6,
  "investor": "",
  "engines": [
   "global-markets",
   "alarm-board",
   "sell-rules",
   "brain-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "((pct(kospi,3) < -10) & (pct(krw,3) > 5)) | ((pct(bvsp,3) < -10) & (pct(brl,3) > 5))",
  "target": "eem_6m",
  "dir": -1,
  "window": 0,
  "unit": "% over 3 months",
  "line": -10
 },
 {
  "key": "g2_056",
  "theme": "Dollar",
  "idea": "A currency falling even while the country's yields spike means crisis: in Europe or EM, stocks down with yields up marks a currency crisis; normally higher yields strengthen a currency.",
  "stated": 22,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "((pct(gbp,1) < -3) & (chg(gilt10,1) > 0.5)) | ((pct(eur,1) < -3) & (chg(btp,1) > 0.5))",
  "target": "efa_12m",
  "dir": -1,
  "window": 0,
  "unit": "% in a month",
  "line": -3
 },
 {
  "key": "g2_057",
  "theme": "Dollar",
  "idea": "A country's report card is its dollar pair: when USD/local (or gold in that currency) breaks to a new all-time high, or moves about 40% in 2-3 years, that economy has blown up and its assets fall in dollars; gold usually rallies afterwards. Fast, volatile depreciation hurts confidence more than size.",
  "stated": 20,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "commodities"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(jpy >= hi(jpy,120)) | (krw >= hi(krw,120)) | (brl >= hi(brl,120)) | (mxn >= hi(mxn,120))",
  "target": "gold_12m",
  "dir": 1,
  "window": 0,
  "unit": "10-year high",
  "line": None
 },
 {
  "key": "g2_059",
  "theme": "Global",
  "idea": "Weak yuan plus strong dollar is the worst case for EM: a big devaluation in China (or Japan, Korea, Taiwan) forces competitive devaluations, exports deflation and drains global liquidity (August 2015 brought about a month of chaos); a stronger yuan does the reverse.",
  "stated": 21,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "pct(cny,3) > 3",
  "target": "eem_6m",
  "dir": -1,
  "window": 0,
  "unit": "% over 3 months",
  "line": 3
 },
 {
  "key": "g2_060",
  "theme": "Dollar",
  "idea": "A too-weak yen pushes China to weaken the yuan (Japanese and Chinese exports compete, and yen weakness preceded the 2013 and 2015 yuan devaluations); the yen and yuan tend to move together; a weaker yuan raises China's import costs and hurts its dollar-indebted property sector.",
  "stated": 17,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "pct(jpy,12) > 15",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 15
 },
 {
  "key": "g2_061",
  "theme": "Global",
  "idea": "The worst mix for the rest of the world: a dollar shortage, expensive oil and energy, slow global growth and a weak yen that pushes Asian exporters into devaluations; local inflation plus a strong dollar is the EM nightmare, and non-oil importers fall into a death spiral of shortages, inflation, layoffs, an IMF loan and a forced float.",
  "stated": 29,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "dollar_oil_em",
  "expr": "(pct(dxy,12) > 5) & (pct(oil,12) > 20) & (pct(jpy,12) > 10)",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 5
 },
 {
  "key": "g2_063",
  "theme": "Global",
  "idea": "Countries that borrowed in dollars suffer when the dollar rises and exports slow: debt service grows with the exchange rate, so they print local currency to buy dollars and the dollar both responds to and worsens the crisis; every crisis in 50 years had a currency component. Chinese developers with dollar debt were hit three ways.",
  "stated": 10,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "credit-desk"
  ],
  "placement": "risk_check",
  "same_as": "dollar_surge_em",
  "expr": "(pct(dxy,12) > 5) & (pct(copper,12) < 0)",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 5
 },
 {
  "key": "g2_072",
  "theme": "Global",
  "idea": "Yuan direction leads risk assets: a rising yuan against the dollar has gone with rising equities and crypto, and EM equity futures and EM small caps tend to turn before the yuan.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(cny,3) < -1.5",
  "target": "spx_6m",
  "dir": 1,
  "window": 0,
  "unit": "% over 3 months",
  "line": -1.5
 },
 {
  "key": "g2_075",
  "theme": "Dollar",
  "idea": "The dollar and yen are the two funding currencies and biggest liquidity providers: both rallying together while the euro and others fall is the worst setup for risk assets (dotcom, 2008), especially with Japanese yields rising; the Fed and BoJ tightening together would make liquidity vanish.",
  "stated": 26,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "yen_surge",
  "expr": "(pct(dxy,3) > 3) & (pct(jpy,3) < -3)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "% over 3 months",
  "line": 3
 },
 {
  "key": "g2_076",
  "theme": "Global",
  "idea": "A sharp yen surge alone is risk-off and the FX canary: carry traders forced to buy back yen (a BoJ hike, a war or oil inflation shock, a growth scare) liquidate the most crowded trades together (August 2024: yen +15% in weeks, Nikkei -12% in a day); a stronger yen or Singapore dollar drains eurodollar liquidity.",
  "stated": 26,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "crypto"
  ],
  "placement": "risk_check",
  "same_as": "yen_surge",
  "expr": "pct(jpy,1) < -4",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "% in a month",
  "line": -4
 },
 {
  "key": "g2_077",
  "theme": "Dollar",
  "idea": "Carry trades grind up slowly then collapse like a waterfall: the first big shock in yen crosses (AUDJPY dropping hard, Nikkei down, VIX up) is the signal to exit, because it accelerates rather than reverses (Oct 1998, July 2007, 2008 when AUDJPY halved); AUDJPY trades like a risk asset and tracks the S&P 500.",
  "stated": 8,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "pct(aud*jpy,1) < -6",
  "target": "spx_dd6",
  "dir": -1,
  "window": 3,
  "unit": "% in a month",
  "line": -6
 },
 {
  "key": "g2_078",
  "theme": "Global",
  "idea": "Carry depends on the rate gap, not the level: carry survives while the US-Japan gap stays wide (the March 2024 BoJ hike did no damage with a 5-point gap), and the enemy is yield volatility - when the gap compresses (JGB yields up or foreign yields down) margin calls force liquidations; volatility-adjusted carry falling warns too.",
  "stated": 29,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "plumbing"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "chg(dff - jp3m, 6) < -1",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "pts over 6 months",
  "line": -1
 },
 {
  "key": "g2_079",
  "theme": "Global",
  "idea": "No indicator has predicted the next global recession better than the Bank of Japan starting to raise rates: hikes lift the yen and unwind the carry trade (early 2007: Japan's 2-year yield up about 50% in 6 months before the crisis).",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(jp3m,6) > 0.2) & (lagm(jp3m,6) < 1)",
  "target": "rec18",
  "dir": 1,
  "window": 12,
  "unit": "pts over 6 months",
  "line": 0.2
 },
 {
  "key": "g2_080",
  "theme": "Dollar",
  "idea": "Safe-haven currencies show risk appetite: in risk-off money runs to the dollar and Swiss franc and out of high-yield and EM currencies (Aussie, kiwi, rupee); a franc breakout against the dollar is flight to safety.",
  "stated": 7,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(aud,3) < -5) & (pct(chf,3) < 0)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "% over 3 months",
  "line": -5
 },
 {
  "key": "g2_081",
  "theme": "Dollar",
  "idea": "USD/JPY is the most important carry pair and the FX canary for Asian stress: its moves show where DXY goes a few months later, and around 160 the Fed is forced to offer dollar liquidity.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(jpy,3) > 5",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "% over 3 months",
  "line": 5
 },
 {
  "key": "g2_082",
  "theme": "Global",
  "idea": "The yen losing about 40% against the dollar in about 18 months shows something is deeply wrong in the global plumbing; such instability in the dollar-yen rate eventually forces a Fed response.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "plumbing"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "pct(jpy,18) > 30",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% over 18 months",
  "line": 30
 },
 {
  "key": "g2_087",
  "theme": "Dollar",
  "idea": "A strengthening Taiwan dollar (and similarly the won and real) after a weak spell flags returning global liquidity, Asia's chip upcycle and hot money into EM, often at the start of risk-on runs in Nasdaq, semis, crypto and EM.",
  "stated": 21,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(krw,3) < -4",
  "target": "ndx_12m",
  "dir": 1,
  "window": 0,
  "unit": "% over 3 months",
  "line": -4
 },
 {
  "key": "g2_097",
  "theme": "Global",
  "idea": "The Nikkei priced in dollars is the key market for bitcoin and risk assets because Japan funds the world: its tops and bottoms have marked crypto tops and bottoms, and a monthly rejection candle has ended crypto bulls.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "chart"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "from_hi(nikkei/jpy,12) < -15",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "% below 12m high",
  "line": -15
 },
 {
  "key": "g2_100",
  "theme": "Global",
  "idea": "Nikkei mega-dumps have pre-warned global financial crises because Japan is a key node circulating eurodollar liquidity.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "global-markets"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "pct(nikkei,1) < -10",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "% in a month",
  "line": -10
 },
 {
  "key": "g2_102",
  "theme": "Global",
  "idea": "Japanese savers are the world's yield buyers: their foreign bond buying acts like unofficial yield-curve control worldwide, but hedging costs wipe out the US pickup, so even a small JGB yield rise pulls money home; a JGB 10-year breakout above its multi-year range would trigger yield breakouts worldwide and a heavy risk-asset dump; forced repatriation of Japan's ~$3tn foreign assets would hit Western bonds and stocks.",
  "stated": 11,
  "investor": "",
  "engines": [
   "brain-check",
   "bond-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(jgb10 >= hi(jgb10,36)) & (chg(jgb10,6) > 0.25)",
  "target": "dgs10_chg6",
  "dir": 1,
  "window": 0,
  "unit": "% JGB 10y",
  "line": None
 },
 {
  "key": "g2_104",
  "theme": "Global",
  "idea": "Under US dollar collateral stress Japanese firms switch to dollar-yen swaps and JGB bills become substitute collateral, so Japan's 3-month bill yield drops sharply - a global liquidity stress tell.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "plumbing",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "chg(jp3m,3) < -0.15",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "pts over 3 months",
  "line": -0.15
 },
 {
  "key": "g2_111",
  "theme": "Global",
  "idea": "The Hang Seng, Hong Kong being Asia's banking hub, is the most useful stock index as a proxy for eurodollar liquidity and global risk appetite; Hong Kong small caps in dollars show global investors' risk appetite.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "canary",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "hang_seng",
  "expr": "pct(hsi,12) < -20",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": -20
 },
 {
  "key": "g2_115",
  "theme": "Global",
  "idea": "China is the world's factory: a China slowdown hits European equities, especially German exporters and luxury makers.",
  "stated": 2,
  "investor": "",
  "engines": [
   "global-markets",
   "decision-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(sse,6) < -15",
  "target": "efa_12m",
  "dir": -1,
  "window": 0,
  "unit": "% over 6 months",
  "line": -15
 },
 {
  "key": "g2_119",
  "theme": "Global",
  "idea": "The Italy-Germany (BTP-Bund) spread gauges euro collateral and liquidity stress and moves before EUR/USD; a double top in the spread warns of a big euro drop.",
  "stated": 18,
  "investor": "",
  "engines": [
   "brain-check",
   "bond-desk",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "btp_bund",
  "expr": "chg(btp - bund, 3) > 0.5",
  "target": "eur_3m",
  "dir": -1,
  "window": 0,
  "unit": "pts over 3 months",
  "line": 0.5
 },
 {
  "key": "g2_120",
  "theme": "Global",
  "idea": "Italian bonds back nearly half of euro repo, so a BTP-Bund spread heading toward 250bp (May 2018) turns euro collateral stress into a global dollar-funding problem, since European dollar providers swap back into euro collateral.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "plumbing",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "btp_bund",
  "expr": "btp - bund > 2.5",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "pts",
  "line": 2.5
 },
 {
  "key": "g2_121",
  "theme": "Global",
  "idea": "Europe feels rate hikes far more than the US: about 80% of euro-area company funding is bank loans (versus about 19% in the US, where 70% comes from bonds), with floating-rate mortgages and a faster refinancing wall, so credit stress travels through banks and fast hiking hurts Europe most.",
  "stated": 17,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(ea3m,12) > 2",
  "target": "efa_12m",
  "dir": -1,
  "window": 0,
  "unit": "pts over 12 months",
  "line": 2
 },
 {
  "key": "g3_001",
  "theme": "Rates",
  "idea": "Bonds price the macro picture and stocks the company picture, so a hard sell-off in government bonds is a major warning that the economy is turning worse; a weak bond market means a weak stock market.",
  "stated": 19,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "yield_spike",
  "expr": "pct(ief, 6) < -5",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% 6m change, IEF",
  "line": -5
 },
 {
  "key": "g3_002",
  "theme": "Rates",
  "idea": "When the total bond market (AGG/BND) tops and falls together with a global bond sell-off, leveraged holders deleverage and the dollar index jumps.",
  "stated": 4,
  "investor": "",
  "engines": [
   "dollar-desk",
   "bond-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(ief, 12) < -5) & (chg(move, 3) > 0)",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "% below 12m high, IEF",
  "line": -5
 },
 {
  "key": "g3_003",
  "theme": "Rates",
  "idea": "The government bond market runs on heavy repo leverage, so sudden yield explosions are forced deleveraging: a deep bond drawdown with bond volatility (MOVE) rising is the highest-stress state (UK gilts 2022, banks -40% in 2022), feeding a volatility-illiquidity doom loop under QT; failures mark the end of such a move.",
  "stated": 31,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "plumbing",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(from_hi(ief, 24) < -8) & (move > avg(move, 12))",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% below 24m high, IEF",
  "line": -8
 },
 {
  "key": "g3_004",
  "theme": "Rates",
  "idea": "Bonds rally first: a big fall in yields comes before stock and crypto rallies, and the risk run starts once the bond rally tops and yields turn back up.",
  "stated": 9,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "recent(chg(dgs10, 6) < -0.75, 6) & (dgs10 > lo(dgs10, 6) + 0.25)",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "pts off the 6m low, 10y yield",
  "line": 0.25
 },
 {
  "key": "g3_006",
  "theme": "Rates",
  "idea": "The starting yield is the bond holder's cushion: with yields near 5% a 5% price drop is roughly breakeven, while 2022 was the worst year because coupons were near zero.",
  "stated": 1,
  "investor": "",
  "engines": [
   "bond-desk",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "dgs10 > 4",
  "target": "tlt_12m",
  "dir": 1,
  "window": 0,
  "unit": "% 10y yield",
  "line": 4
 },
 {
  "key": "g3_007",
  "theme": "Rates",
  "idea": "Buy long Treasuries (TLT, EDV, ZROZ) only when Fed cuts are near; in deep cutting cycles long bonds have gained around 50%, and falling inflation helps. EDV acts like about 1.5x TLT on duration without leveraged-fund decay.",
  "stated": 15,
  "investor": "",
  "engines": [
   "decision-desk",
   "bond-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(dff, 6) < -0.5",
  "target": "tlt_12m",
  "dir": 1,
  "window": 0,
  "unit": "pts, 6m change in fed funds",
  "line": -0.5
 },
 {
  "key": "g3_008",
  "theme": "Rates",
  "idea": "Long Treasuries hedge stock crashes only while inflation is low; with CPI above about 2.5-3% the stock-bond correlation turns positive (2022), so gold and cash diversify better and T-bills are the safer parking place.",
  "stated": 6,
  "investor": "",
  "engines": [
   "decision-desk",
   "bond-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(yoy(cpi) > 3) & (from_hi(spx, 12) < -10)",
  "target": "tlt_12m",
  "dir": -1,
  "window": 0,
  "unit": "% CPI y/y",
  "line": 3
 },
 {
  "key": "g3_009",
  "theme": "Rates",
  "idea": "Long bonds should pay a term premium over bills, larger when deficits are big (with 6-month bills at 5.5% the 30y should be near 7.5%); a 30y yield below bill yields is unusual and points to long yields rising.",
  "stated": 10,
  "investor": "",
  "engines": [
   "bond-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "dgs30 < tb3",
  "target": "dgs10_chg6",
  "dir": 1,
  "window": 0,
  "unit": "pts, 30y minus 3m bill",
  "line": 0
 },
 {
  "key": "g3_010",
  "theme": "Rates",
  "idea": "There are no bad bonds, only bad prices: when Treasury supply grows (bigger deficits, the Fed running off its holdings) yields climb until buyers come, pulling money out of stocks, property and savings.",
  "stated": 20,
  "investor": "",
  "engines": [
   "bond-desk",
   "plumbing",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(walcl, 12) < 0) & (chg(debt_gdp, 12) > 0)",
  "target": "dgs10_chg6",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_013",
  "theme": "Rates",
  "idea": "Judge a yield spike by its cause and country: US yields rising in a Fed tightening with strong auctions pull capital in, while a non-US yield spike with the currency falling signals distress and default risk; rising yields can mean growth hopes, falling ones a flight to safety.",
  "stated": 20,
  "investor": "",
  "engines": [
   "global-markets",
   "bond-desk",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(gilt10, 3) > 0.75) & (pct(gbp, 3) < -5)",
  "target": "efa_12m",
  "dir": -1,
  "window": 0,
  "unit": "pts, 3m change UK 10y",
  "line": 0.75
 },
 {
  "key": "g3_014",
  "theme": "Rates",
  "idea": "Weak dollar plus sharply rising Treasury yields (bonds and currency falling together) signals capital flight and loss of confidence and can push VIX toward 50 fast.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "dollar-desk",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(dxy, 3) < -3) & (chg(dgs10, 3) > 0.5)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_015",
  "theme": "Rates",
  "idea": "Government bond markets move together worldwide: a 50 bp jump in Japanese 10y yields should pull US yields up by a similar amount.",
  "stated": 5,
  "investor": "",
  "engines": [
   "bond-desk",
   "global-markets",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(jgb10, 3) > 0.5",
  "target": "dgs10_chg6",
  "dir": 1,
  "window": 0,
  "unit": "pts, 3m change JGB 10y",
  "line": 0.5
 },
 {
  "key": "g3_023",
  "theme": "Rates",
  "idea": "The real policy put sits in the bond market, not stocks: governments protect their bond market first and will sacrifice the currency to do it (gilts 2022); in 2025 a 30% stock fall did not move policy but the 10y jumping from 3.86% to 4.86% did. The 10y yield is the most important number on the screen.",
  "stated": 19,
  "investor": "",
  "engines": [
   "bond-desk",
   "alarm-board",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "yield_spike",
  "expr": "chg(dgs10, 2) >= 1",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "pts, 2m change 10y",
  "line": 1
 },
 {
  "key": "g3_025",
  "theme": "Rates",
  "idea": "The US-Germany 10y spread tracks US economic outperformance over the euro area; a widening spread favours the dollar over the euro.",
  "stated": 1,
  "investor": "",
  "engines": [
   "dollar-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "milkshake",
  "expr": "chg(dgs10 - bund, 6) > 0.5",
  "target": "eur_3m",
  "dir": -1,
  "window": 0,
  "unit": "pts, 6m change US-Germany 10y",
  "line": 0.5
 },
 {
  "key": "g3_027",
  "theme": "Rates",
  "idea": "When long-term bonds beat short-term bonds strongly, a recession or major financial problem is near.",
  "stated": 3,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "pct(ratio(tlt, ief), 6) > 5",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% 6m change, TLT/IEF",
  "line": 5
 },
 {
  "key": "g3_031",
  "theme": "Credit",
  "idea": "Credit spreads are the best liquidity gauge and warn before stocks: high-yield spreads and junk-bond prices breaking down mean money is fleeing risk and liquidity is drying up; watch them first, because the big danger nearly always starts in credit.",
  "stated": 39,
  "investor": "",
  "engines": [
   "credit-desk",
   "alarm-board",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "hy_widen",
  "expr": "chg(hy, 3) > 1",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "pts, 3m change HY OAS",
  "line": 1
 },
 {
  "key": "g3_032",
  "theme": "Credit",
  "idea": "A fast blow-out in junk spreads (about 100 bp within weeks, CCC yields jumping, HY fund price dropping) means credit smells fear before stocks.",
  "stated": 16,
  "investor": "",
  "engines": [
   "credit-desk",
   "alarm-board",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "hy_widen",
  "expr": "chg(hy, 1) >= 1",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "pts, 1m change HY OAS",
  "line": 1
 },
 {
  "key": "g3_033",
  "theme": "Credit",
  "idea": "A big narrowing of junk spreads (about a point in three months) means default fears are fading and a bull market is ahead.",
  "stated": 13,
  "investor": "",
  "engines": [
   "credit-desk",
   "decision-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(hy, 3) < -1",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "pts, 3m change HY OAS",
  "line": -1
 },
 {
  "key": "g3_034",
  "theme": "Credit",
  "idea": "High-yield spread levels: below about 350 bp is complacency, a break above 400-450 bp is the first real warning, 500-600 bp is stress and above 800 bp is recession-grade; above the long-run average (~5%) and rising means real systemic risk. No widening is a strong all-clear.",
  "stated": 10,
  "investor": "",
  "engines": [
   "credit-desk",
   "alarm-board",
   "crisis-scorecard",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "cross_up(hy, 4.5)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "% HY OAS",
  "line": 4.5
 },
 {
  "key": "g3_035",
  "theme": "Credit",
  "idea": "Very tight spreads mean investors believe nothing can go wrong and are not paid for default risk (Treasuries beat junk then); the best time to sell risk is when junk yields sit at the bottom of their channel, since a fall follows in time.",
  "stated": 13,
  "investor": "",
  "engines": [
   "sell-rules",
   "credit-desk",
   "brain-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "hy < 3.5",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% HY OAS",
  "line": 3.5
 },
 {
  "key": "g3_036",
  "theme": "Credit",
  "idea": "Order of a crisis: credit and funding break first, the dollar spikes second, and stocks crash last; in a credit crunch Treasuries and the dollar rally together, and a spread blow-out is the Fed's breaking point that forces it to act.",
  "stated": 15,
  "investor": "",
  "engines": [
   "credit-desk",
   "dollar-desk",
   "alarm-board",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "credit_first",
  "expr": "hy - avg(hy, 6) > 0.5",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "pts above 6m average, HY OAS",
  "line": 0.5
 },
 {
  "key": "g3_037",
  "theme": "Credit",
  "idea": "A VIX spike with high-yield spreads staying tight is a short-lived volatility event, not a crisis; VIX and spreads widening together is real risk-off. Never rely on one indicator.",
  "stated": 6,
  "investor": "",
  "engines": [
   "alarm-board",
   "credit-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "vix_high",
  "expr": "(vix > 30) & (chg(hy, 3) < 0.5)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_038",
  "theme": "Credit",
  "idea": "The CCC-and-lower spread is the best gauge of US corporate credit liquidity: when it turns up from its low (above its 6-month average) liquidity is turning; CCC turns mark US liquidity inflection points.",
  "stated": 8,
  "investor": "",
  "engines": [
   "credit-desk",
   "alarm-board",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "ccc - avg(ccc, 6) > 1",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "pts above 6m average, CCC OAS",
  "line": 1
 },
 {
  "key": "g3_039",
  "theme": "Credit",
  "idea": "The system's leverage hides in the weakest credits (CCC and about $1T of fallen angels), funded by shadow banks; it survives while profits grow, but a profit shock makes CCC spreads widen faster than HY and can make the recession as bad as 2008.",
  "stated": 7,
  "investor": "",
  "engines": [
   "credit-desk",
   "crisis-scorecard",
   "earnings-growth"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(chg(ccc - hy, 6) > 1) & (yoy(profits) < 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_040",
  "theme": "Credit",
  "idea": "BBB is the bulk of US corporate debt, one notch above junk; in recessions falling profits bring downgrades that force IG funds to sell fallen angels, spreads overshoot (even investment grade widens) and contagion hits sound firms and stocks.",
  "stated": 18,
  "investor": "",
  "engines": [
   "credit-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "baa_widen",
  "expr": "(chg(ig, 3) > 0.5) & (yoy(profits) < 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_041",
  "theme": "Credit",
  "idea": "A rising net share of banks tightening C&I standards (loan officer survey, e.g. above 20%) means banks are draining liquidity, moves with CCC spreads, precedes slowdowns and always pushes unemployment up; falling shares add liquidity.",
  "stated": 19,
  "investor": "",
  "engines": [
   "credit-desk",
   "regime-verdict",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "sloos > 20",
  "target": "unrate_12m",
  "dir": 1,
  "window": 0,
  "unit": "% banks tightening",
  "line": 20
 },
 {
  "key": "g3_042",
  "theme": "Credit",
  "idea": "Credit crunch dashboard: CCC spreads jumping, a very high net share of banks tightening (above about 40%), funding spreads widening, issuance dropping and delinquencies rising; a crunch works like 3-4 extra rate hikes and tends to arrive around banking crises.",
  "stated": 16,
  "investor": "",
  "engines": [
   "crisis-scorecard",
   "credit-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(sloos > 40) & (ccc > 10)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_043",
  "theme": "Credit",
  "idea": "Bank stocks lagging the S&P 500 (more than about 5% in a month), banks falling despite good earnings, euro banks sinking and bank CDS widening signal credit contraction and systemic risk; when lenders rather than borrowers show distress it is a funding problem.",
  "stated": 21,
  "investor": "",
  "engines": [
   "alarm-board",
   "credit-desk",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "banks_lag",
  "expr": "pct(ratio(xlf, spy), 1) < -5",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "% 1m change, XLF/SPY",
  "line": -5
 },
 {
  "key": "g3_044",
  "theme": "Credit",
  "idea": "Regional and small banks are the main lenders to small firms; when their stocks are hit they stop lending, causing a credit crunch and a jump in unemployment.",
  "stated": 4,
  "investor": "",
  "engines": [
   "credit-desk",
   "regime-verdict",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(ratio(kre, spy), 3) < -15",
  "target": "unrate_12m",
  "dir": 1,
  "window": 0,
  "unit": "% 3m change, KRE/SPY",
  "line": -15
 },
 {
  "key": "g3_049",
  "theme": "Credit",
  "idea": "Do not enter the market while MOVE is rising or while US high-yield, CCC and euro junk spreads are moving higher; wait until all are flat or falling.",
  "stated": 2,
  "investor": "",
  "engines": [
   "buy-check",
   "decision-desk",
   "brain-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(chg(move, 3) <= 0) & (chg(hy, 3) <= 0) & (chg(ccc, 3) <= 0)",
  "target": "spx_6m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_050",
  "theme": "Credit",
  "idea": "Credit spreads widening in the US, Europe, Asia and EM at the same time is a global risk-off that can become a global financial problem; watch spreads region by region (a ~80 bp HY jump in a week is an alert), they improve recession models.",
  "stated": 12,
  "investor": "",
  "engines": [
   "global-markets",
   "credit-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(chg(hy, 3) > 0.5) & (chg(em_oas, 3) > 0.5)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_051",
  "theme": "Credit",
  "idea": "The 7-10y corporate yield minus the 10y Treasury climbing (above its 3-month average) is an early sign of plumbing stress and liquidity drains, leads the dollar by a couple of months and is a cue to trim risk.",
  "stated": 4,
  "investor": "",
  "engines": [
   "plumbing",
   "dollar-desk",
   "credit-desk",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "credit_first",
  "expr": "ig > avg(ig, 3)",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "pts, IG OAS vs 3m average",
  "line": 0
 },
 {
  "key": "g3_052",
  "theme": "Credit",
  "idea": "The 10-year high-quality corporate yield foreshadows liquidity and interest-rate turning points and leads the MOVE index.",
  "stated": 10,
  "investor": "",
  "engines": [
   "credit-desk",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(ig + dgs10) > lo(ig + dgs10, 6) + 0.5",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "pts off 6m low, corporate yield",
  "line": 0.5
 },
 {
  "key": "g3_053",
  "theme": "Credit",
  "idea": "Credit risk appetite times the crypto cycle: CCC total return breaking to a new high has started manias; junk yield-to-worst turning up from its low, short-term corporate bonds (VCSH), short TIPS (VTIP) and ex-US junk rolling over, and spikes in corporate effective yields have marked crypto tops.",
  "stated": 17,
  "investor": "",
  "engines": [
   "crypto",
   "credit-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(hy + dgs10) - lo(hy + dgs10, 12) > 1",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "pts off 12m low, HY yield",
  "line": 1
 },
 {
  "key": "g3_054",
  "theme": "Credit",
  "idea": "Defaults start about 12 months after hikes begin, and the pace of change matters more than the level (0 to 1% hurts far more than 8 to 10%); higher rates feed a spiral of refinancing costs, defaults and wider spreads.",
  "stated": 3,
  "investor": "",
  "engines": [
   "credit-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(lagm(dff, 12), 12) > 1.5",
  "target": "hy_chg6",
  "dir": 1,
  "window": 0,
  "unit": "pts, fed funds rise in the year ending 12m ago",
  "line": 1.5
 },
 {
  "key": "g3_056",
  "theme": "Credit",
  "idea": "'Credit death cross': the curve leads credit; spreads follow the inverse of the 5y-10y curve with about a 12-month lag, and the 2s10s leads credit and the economy by about six months, so a flat or inverted curve means spreads blow out 6-12 months later.",
  "stated": 6,
  "investor": "",
  "engines": [
   "credit-desk",
   "bond-desk",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "lagm(t10y2y, 12) < 0",
  "target": "hy_chg6",
  "dir": 1,
  "window": 0,
  "unit": "pts, 10y-2y 12 months ago",
  "line": 0
 },
 {
  "key": "g3_057",
  "theme": "Credit",
  "idea": "Bank loan growth tends to surge just ahead of recessions.",
  "stated": 1,
  "investor": "",
  "engines": [
   "regime-verdict",
   "credit-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "yoy(loans) > 10",
  "target": "rec18",
  "dir": 1,
  "window": 0,
  "unit": "% y/y bank loans",
  "line": 10
 },
 {
  "key": "g3_058",
  "theme": "Credit",
  "idea": "Debt-based credit systems must keep growing; a sharp slowdown in credit growth causes dramatic problems.",
  "stated": 2,
  "investor": "",
  "engines": [
   "regime-verdict",
   "credit-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(yoy(loans), 12) < -5",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "pts, 12m change in loan growth",
  "line": -5
 },
 {
  "key": "g3_063",
  "theme": "Credit",
  "idea": "Chicago Fed financial conditions (NFCI) tightening foreshadows credit market conditions.",
  "stated": 2,
  "investor": "",
  "engines": [
   "credit-desk",
   "plumbing",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(nfci, 3) > 0.3",
  "target": "hy_chg6",
  "dir": 1,
  "window": 0,
  "unit": "pts, 3m change NFCI",
  "line": 0.3
 },
 {
  "key": "g3_064",
  "theme": "Credit",
  "idea": "Liquidity matters more than rates or earnings: as long as credit spreads stay tight and markets liquid, stocks do well even with high rates and a hiking Fed; deep liquidity is why US stocks beat the world.",
  "stated": 10,
  "investor": "",
  "engines": [
   "decision-desk",
   "credit-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(hy < 4) & (dff > 4)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_065",
  "theme": "Rates",
  "idea": "Curve inversions are reliably followed by rising unemployment, and the longer the inversion lasts the more damage follows.",
  "stated": 3,
  "investor": "",
  "engines": [
   "regime-verdict",
   "bond-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "curve_inverted",
  "expr": "held(t10y3m < 0, 6)",
  "target": "unrate_12m",
  "dir": 1,
  "window": 0,
  "unit": "months inverted, 10y-3m",
  "line": 0
 },
 {
  "key": "g3_066",
  "theme": "Rates",
  "idea": "When the Treasury curve, the SOFR (eurodollar) futures strip and the German curve are all inverted at once it is the best single recession signal (last seen 2007), about a year ahead; the acute stage of crises came about a year after first symptoms.",
  "stated": 19,
  "investor": "",
  "engines": [
   "regime-verdict",
   "bond-desk",
   "canary",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "curve_inverted",
  "expr": "(t10y3m < 0) & (bund - ea3m < 0)",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_068",
  "theme": "Rates",
  "idea": "Every time the German 10y-2y curve inverted, a global financial crisis followed.",
  "stated": 2,
  "investor": "",
  "engines": [
   "global-markets",
   "bond-desk",
   "canary",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "bund - ea3m < 0",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "pts, Bund 10y minus euro 3m",
  "line": 0
 },
 {
  "key": "g3_069",
  "theme": "Rates",
  "idea": "Stocks often make new highs late in an inversion, a blow-off top before the crash; the crash can come up to about 30 months after the first inversion (recession 3-36 months later), so selling the moment the curve inverts has been wrong.",
  "stated": 15,
  "investor": "",
  "engines": [
   "sell-rules",
   "canary",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "curve_inverted_stocks",
  "expr": "recent(t10y2y < 0, 30) & (spx >= hi(spx, 12))",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_070",
  "theme": "Rates",
  "idea": "The 10y-2y curve re-steepening after an inversion predicts turning points in unemployment; when it un-inverts the Fed starts cutting and the recession usually starts after (6 of 7 recessions, ~15-month median lead), though some read a sudden steepening as a policy pivot and a risk rally. 2022-24 gave no recession, so use it as a conditioner.",
  "stated": 14,
  "investor": "",
  "engines": [
   "regime-verdict",
   "bond-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "resteepen",
  "expr": "cross_up(t10y2y, 0) & recent(t10y2y < 0, 12)",
  "target": "unrate_12m",
  "dir": 1,
  "window": 12,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_071",
  "theme": "Rates",
  "idea": "An inverted curve signals dollar shortage; when the 2y-10y (or 1y-10y) curve un-inverts the dollar is about to rally; the 1y-5y spread predicts rate cuts.",
  "stated": 4,
  "investor": "",
  "engines": [
   "dollar-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "cross_up(t10y2y, 0) & recent(t10y2y < 0, 12)",
  "target": "dollar_6m",
  "dir": 1,
  "window": 6,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_076",
  "theme": "Rates",
  "idea": "The 30y yield falling below the 10y signals total collapse (2008: it preceded everything crashing, gold included, with rates heading to zero).",
  "stated": 1,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "dgs30 < dgs10",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "pts, 30y minus 10y",
  "line": 0
 },
 {
  "key": "g3_077",
  "theme": "Rates",
  "idea": "Use a panel of yield curves worldwide (US, Germany, China, Brazil, Korea, Mexico, India, Australia, Turkey) as liquidity barometers: steepening = easing and risk-on, flattening/inversion = tightening and dollar strength; large inversions in places like Turkey precede capital flight. Combine with funding spreads, EM flows, copper/oil, the dollar, real yields and MOVE.",
  "stated": 38,
  "investor": "",
  "engines": [
   "global-markets",
   "bond-desk",
   "dollar-desk"
  ],
  "placement": "context",
  "same_as": "",
  "expr": "((t10y3m < 0) + (bund - ea3m < 0) + (jgb10 - jp3m < 0)) >= 2",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "count of inverted curves (US, Germany, Japan)",
  "line": 2
 },
 {
  "key": "g3_078",
  "theme": "Rates",
  "idea": "A flat curve with a hump in the middle (belly yields above both the short and long ends) is worse than a plain inversion.",
  "stated": 1,
  "investor": "",
  "engines": [
   "bond-desk",
   "canary"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(dgs2 > dgs3mo) & (dgs2 > dgs10)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_079",
  "theme": "Rates",
  "idea": "Deep inversion (2s10s or 3m10s below -50 bp) followed by long yields crashing while stocks fall marks recession pricing and a flight to safety.",
  "stated": 9,
  "investor": "",
  "engines": [
   "regime-verdict",
   "alarm-board",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "recent(t10y3m < -0.5, 12) & (chg(dgs10, 3) < -0.5) & (pct(spx, 3) < -5)",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_080",
  "theme": "Rates",
  "idea": "A waterfall drop in Treasury yields, too big and fast for the data, means big money is scared; yields crashing together with stocks, oil and copper signals crisis and recession pricing (big 10y drops happen in recessions); a sudden 10y dump with retail money-fund inflows is a flight to safety.",
  "stated": 35,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk",
   "regime-verdict",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "yields_plunge",
  "expr": "(chg(dgs10, 3) < -1) & (pct(spx, 3) < 0) & (pct(oil, 3) < 0)",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_081",
  "theme": "Rates",
  "idea": "When the bond market prices disaster (yields collapsing) while stocks stay calm, the gap itself is a warning.",
  "stated": 3,
  "investor": "",
  "engines": [
   "alarm-board",
   "canary",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(chg(dgs10, 3) < -0.75) & (from_hi(spx, 12) > -5)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_082",
  "theme": "Rates",
  "idea": "Fast rate rises (e.g. the 10y up 0.75 pt in three months) hurt long-duration growth, momentum and small-cap stocks most, because their cash flows lie far ahead (Nasdaq in 2022).",
  "stated": 12,
  "investor": "",
  "engines": [
   "decision-desk",
   "leaders",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "yield_spike",
  "expr": "chg(dgs10, 3) > 0.75",
  "target": "ndx_12m",
  "dir": -1,
  "window": 0,
  "unit": "pts, 3m change 10y",
  "line": 0.75
 },
 {
  "key": "g3_083",
  "theme": "Rates",
  "idea": "The Nasdaq 100 and mega-cap tech are the highest-duration assets; falling rates favour tech.",
  "stated": 4,
  "investor": "",
  "engines": [
   "decision-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(dgs10, 6) < -0.75",
  "target": "ndx_12m",
  "dir": 1,
  "window": 0,
  "unit": "pts, 6m change 10y",
  "line": -0.75
 },
 {
  "key": "g3_084",
  "theme": "Rates",
  "idea": "Crypto bull runs have ended with surges in the 10y (and 2y) yield and started with 10y drops.",
  "stated": 10,
  "investor": "",
  "engines": [
   "crypto",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "yield_spike",
  "expr": "chg(dgs10, 3) > 0.75",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "pts, 3m change 10y",
  "line": 0.75
 },
 {
  "key": "g3_085",
  "theme": "Rates",
  "idea": "Rising Treasury yields pull global liquidity into the US and starve foreign governments and companies, risking crises abroad; falling yields send it back out (the Fed as the world's central bank).",
  "stated": 1,
  "investor": "",
  "engines": [
   "global-markets",
   "dollar-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(dgs10, 6) > 1",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "pts, 6m change 10y",
  "line": 1
 },
 {
  "key": "g3_086",
  "theme": "Rates",
  "idea": "An inflation burst in the US triggers a Treasury sell-off that spreads to stocks, corporate bonds and commercial paper worldwide, because Treasuries are the benchmark asset.",
  "stated": 3,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "yield_spike",
  "expr": "(chg(dgs10, 3) > 0.75) & (chg(yoy(cpi), 6) > 1)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_087",
  "theme": "Rates",
  "idea": "The 5% 10y yield is the load-bearing level: rising yields below it mean money moving into risk, but at 5% the risk-free return drains capital from everything (CCC spreads blow out); a failed push through 5% (double top) has sparked a blow-off rally before a major crash (2000, 2007). A quick move to 6-7% would blow up projects financed for a 4% world.",
  "stated": 20,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk",
   "decision-desk",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "dgs10 >= 5",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "% 10y yield",
  "line": 5
 },
 {
  "key": "g3_089",
  "theme": "Rates",
  "idea": "Higher short rates (3-month bills, CDs) give savers a risk-free return and drain money from stocks; near-zero short rates push money into equities. The bond market decides how much liquidity leaves stocks.",
  "stated": 6,
  "investor": "",
  "engines": [
   "plumbing",
   "decision-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(tb3, 12) > 2",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "pts, 12m change 3m bill",
  "line": 2
 },
 {
  "key": "g3_091",
  "theme": "Rates",
  "idea": "Buffett (1999): secular bull and bear markets are driven by interest rates (and profit share), not GDP; 1964-81 went nowhere, 1981-98 soared on falling rates, 2009-21 boomed on near-zero rates.",
  "stated": 28,
  "investor": "Warren Buffett",
  "engines": [
   "decision-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(dgs10, 60) < -1",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "pts, 5-year change 10y",
  "line": -1
 },
 {
  "key": "g3_092",
  "theme": "Rates",
  "idea": "A normal stance is a policy rate about 1 point above inflation and a 10y yield about 2 points above inflation; the gap from those norms shows whether policy and yields are loose or tight.",
  "stated": 6,
  "investor": "",
  "engines": [
   "regime-verdict",
   "bond-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "dff - yoy(cpi) > 1",
  "target": "rec18",
  "dir": 1,
  "window": 0,
  "unit": "pts, fed funds minus CPI y/y",
  "line": 1
 },
 {
  "key": "g3_093",
  "theme": "Rates",
  "idea": "A 10y real yield above about 2% pressures all risk assets, and fast rises in real yields de-rate long-duration assets (mega-cap tech, unprofitable growth, AI capex) first and hardest; ~2.4% in mid-2026 was an 18-year high.",
  "stated": 6,
  "investor": "",
  "engines": [
   "decision-desk",
   "bond-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(real10 > 2) | (chg(real10, 6) > 0.75)",
  "target": "ndx_12m",
  "dir": -1,
  "window": 0,
  "unit": "% 10y TIPS yield",
  "line": 2
 },
 {
  "key": "g3_094",
  "theme": "Rates",
  "idea": "The 2y yield front-runs policy: the US 2y above fed funds means hikes ahead, below means cuts ahead; Germany's 2y shows where the ECB goes.",
  "stated": 3,
  "investor": "",
  "engines": [
   "bond-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "dgs2 < dff",
  "target": "dgs10_chg6",
  "dir": -1,
  "window": 0,
  "unit": "pts, 2y minus fed funds",
  "line": 0
 },
 {
  "key": "g3_095",
  "theme": "Rates",
  "idea": "Rates are a relative game: a Fed holding high while the ECB and BOJ cut pulls world capital into US assets and can push them to overvaluation.",
  "stated": 14,
  "investor": "",
  "engines": [
   "dollar-desk",
   "global-markets",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "rate_gap_dollar",
  "expr": "dff - ea3m > 2",
  "target": "spx_vs_eem_6m",
  "dir": 1,
  "window": 0,
  "unit": "pts, fed funds minus euro 3m",
  "line": 2
 },
 {
  "key": "g3_096",
  "theme": "Rates",
  "idea": "The copper/gold ratio leads the 10y yield by about a year and flags risk appetite; a hard fall means fear of a system-wide shock.",
  "stated": 2,
  "investor": "",
  "engines": [
   "bond-desk",
   "commodities",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "pct(ratio(copper, gold), 12) > 10",
  "target": "dgs10_chg6",
  "dir": 1,
  "window": 0,
  "unit": "% 12m change, copper/gold",
  "line": 10
 },
 {
  "key": "g3_097",
  "theme": "Rates",
  "idea": "Bond yields should not rise while CPI and PPI collapse toward deflation; if they do, the bond market itself is under stress.",
  "stated": 1,
  "investor": "",
  "engines": [
   "bond-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(chg(dgs10, 3) > 0.3) & (chg(yoy(ppi), 3) < -3)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_098",
  "theme": "Rates",
  "idea": "If stocks fall more than 10% but long yields refuse to fall (or rise), an inflation/stagflation problem or a currency crisis is holding rates up and the usual bond cushion is gone.",
  "stated": 8,
  "investor": "",
  "engines": [
   "alarm-board",
   "decision-desk",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(spx, 6) < -10) & (chg(dgs10, 6) > 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_099",
  "theme": "Rates",
  "idea": "When yields move sharply one way over six months they usually reverse over the next six; the 10y almost always moves at least 50 bp within any six months.",
  "stated": 2,
  "investor": "",
  "engines": [
   "bond-desk",
   "quant-tools",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(dgs10, 6) > 1",
  "target": "dgs10_chg6",
  "dir": -1,
  "window": 0,
  "unit": "pts, 6m change 10y",
  "line": 1
 },
 {
  "key": "g3_101",
  "theme": "Rates",
  "idea": "Falling long yields (from QE, yield control or growth fears that are not a crisis) push investors out the risk curve: bonds to stocks to crypto to meme coins; bitcoin moves first and small coins follow hardest until liquidity reverses.",
  "stated": 31,
  "investor": "",
  "engines": [
   "crypto",
   "decision-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(dgs10, 3) < -0.3) & (chg(hy, 3) < 0.5)",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_103",
  "theme": "Inflation",
  "idea": "Oil and commodities drive bond yields: a fast oil or commodity spike over a few months drains liquidity and eventually lifts yields.",
  "stated": 4,
  "investor": "",
  "engines": [
   "bond-desk",
   "commodities",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(oil, 3) > 30",
  "target": "dgs10_chg6",
  "dir": 1,
  "window": 0,
  "unit": "% 3m change, WTI",
  "line": 30
 },
 {
  "key": "g3_109",
  "theme": "Inflation",
  "idea": "Sustained TIPS breakeven inflation above 2% means the Fed will hike (risk-off), below 2% means cuts (risk-on); the TIP/IEF ratio shows the inflation vs deflation trend, and inflation expectations matter more than measured inflation.",
  "stated": 11,
  "investor": "",
  "engines": [
   "regime-verdict",
   "decision-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "held(bei10 > 2, 6)",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "% 10y breakeven",
  "line": 2
 },
 {
  "key": "g3_110",
  "theme": "Inflation",
  "idea": "Inflation above 3% is orange and above 5% red: when it accelerates above 3% the Fed slows the economy and stocks and crypto fall; inflation is the single largest risk to any economy, so get out when it starts skyrocketing.",
  "stated": 8,
  "investor": "",
  "engines": [
   "alarm-board",
   "regime-verdict",
   "decision-desk",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(yoy(cpi) > 3) & (chg(yoy(cpi), 6) > 0)",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "% CPI y/y",
  "line": 3
 },
 {
  "key": "g3_111",
  "theme": "Inflation",
  "idea": "Stocks, bonds and crypto fall while inflation runs hot and rally hard once it peaks and falls, especially with liquidity growing; stocks are fine while inflation is stable and grinding lower.",
  "stated": 3,
  "investor": "",
  "engines": [
   "decision-desk",
   "regime-verdict",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(hi(yoy(cpi), 12) > 4) & (yoy(cpi) < hi(yoy(cpi), 12) - 1)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_112",
  "theme": "Inflation",
  "idea": "Recessions follow high inflation and an overheated economy: very low unemployment with high inflation raises recession risk over the next one to two years (Phillips curve: low unemployment pushes inflation up).",
  "stated": 3,
  "investor": "",
  "engines": [
   "regime-verdict",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(unrate < 4) & (yoy(cpi) > 4)",
  "target": "rec18",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_113",
  "theme": "Inflation",
  "idea": "Supply-driven inflation (energy shocks) cures itself by destroying demand: the Fed can only crush demand with hikes, so an energy spike plus a hiking Fed is a recession setup; once tightening ends oil falls back and the Fed cuts. Cost-push can turn into demand-pull via expectations (1970s).",
  "stated": 10,
  "investor": "",
  "engines": [
   "regime-verdict",
   "commodities",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "oil_spike",
  "expr": "(pct(oil, 12) > 50) & (chg(dff, 12) > 1)",
  "target": "rec18",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g3_114",
  "theme": "Inflation",
  "idea": "Financial assets do well in low inflation and tangible assets (property, gold, crude, commodities) in high inflation; real estate is a reliable long-run inflation hedge.",
  "stated": 5,
  "investor": "",
  "engines": [
   "decision-desk",
   "commodities",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "yoy(cpi) > 4",
  "target": "gold_12m",
  "dir": 1,
  "window": 0,
  "unit": "% CPI y/y",
  "line": 4
 },
 {
  "key": "g3_119",
  "theme": "Inflation",
  "idea": "Oil shocks stay benign only while long-run inflation expectations stay anchored; a sustained shock that un-anchors them puts risk assets in a 1970s-style regime, the key tail risk.",
  "stated": 3,
  "investor": "",
  "engines": [
   "alarm-board",
   "commodities",
   "regime-verdict",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(oil, 12) > 30) & (chg(bei10, 6) > 0.5)",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g4_002",
  "theme": "Growth",
  "idea": "Business surveys of manufacturing (ISM PMI) lead S&P 500 earnings growth by about a year; when orders turn up, earnings and stocks follow.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "earnings-growth",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "cross_up(yoy(neworder), 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 12,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g4_003",
  "theme": "Growth",
  "idea": "A boom turns into a bubble only when spending stops producing income: shrinking profit margins or corporate debt growing faster than revenue mark late cycle; expanding margins without a leverage build-up mean the cycle is not late.",
  "stated": 1,
  "investor": "",
  "engines": [
   "earnings-growth",
   "regime-verdict",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "yoy(profits) < 0",
  "target": "rec18",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g4_004",
  "theme": "Growth",
  "idea": "Profits drive share prices: an index selloff while earnings keep growing tends to reverse quickly (the 2025 tariff selloff reversed because earnings never wavered).",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "earnings-growth",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(spx, 12) < -10) & (yoy(profits) > 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "% below 12m high",
  "line": -10
 },
 {
  "key": "g4_007",
  "theme": "Growth",
  "idea": "Commodity indices and global industrial-materials ETFs (DBC, EXI) track the world economy: a rising trend means global expansion, a falling one a slowdown that hits EAFE/EM and cyclicals.",
  "stated": 9,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "global-markets",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(yoy(copper) < 0) & (yoy(oil) < 0)",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g4_009",
  "theme": "Growth",
  "idea": "Copper-to-gold ratio (best on 3-month bars) gauges global growth and confidence: rising means growth and risk-on, falling means slowdown and risk-off.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(ratio(copper, gold), 6) > 0",
  "target": "spx_6m",
  "dir": 1,
  "window": 0,
  "unit": "% 6m change",
  "line": 0
 },
 {
  "key": "g4_011",
  "theme": "Growth",
  "idea": "Chile and Peru terms of trade (copper exporters) are the best barometer of one synchronized world economy and its turns; their turns lined up with bitcoin tops and bottoms, and a sudden contraction in Chile's GDP is an early global warning. Other small open economies (Finland, Japan, Sweden, Netherlands) also lead.",
  "stated": 12,
  "investor": "",
  "engines": [
   "brain-check",
   "global-markets",
   "crypto",
   "commodities"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "yoy(copper) < 0",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g4_018",
  "theme": "Growth",
  "idea": "Manufacturing and industrial production are the main engine of global growth and lead the economy by months; cheap energy matters far more to manufacturing than cheap labour.",
  "stated": 10,
  "investor": "",
  "engines": [
   "regime-verdict",
   "decision-desk",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "cross_dn(yoy(indpro), 0)",
  "target": "unrate_12m",
  "dir": 1,
  "window": 12,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g4_019",
  "theme": "Growth",
  "idea": "Manufacturing-cycle gauges (retail, transport, trade, industrial output) work best for manufacturing-heavy emerging markets rather than service economies like the US.",
  "stated": 8,
  "investor": "",
  "engines": [
   "global-markets",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "yoy(indpro) < 0",
  "target": "spx_vs_eem_6m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g4_020",
  "theme": "Growth",
  "idea": "US industrial production is a strong indicator of global growth turns and flags recessions well ahead; risk assets eventually converge to it, so weigh it heavily for the risk-on/risk-off call.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "yoy(indpro) < 0",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g4_021",
  "theme": "Growth",
  "idea": "Manufacturing leads the cycle: new orders contract first, firms work down backlogs, then lay people off, unemployment rises, spending falls and services follow, never the other way round.",
  "stated": 29,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "orders_to_jobs",
  "expr": "(yoy(neworder) < 0) & (chg(hours, 6) < 0)",
  "target": "unrate_12m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g4_022",
  "theme": "Growth",
  "idea": "Falling capacity utilization and collapsing unfilled orders with a rising inventory-to-sales ratio warn of a big manufacturing slump; utilization, IP y/y and retail sales tell in real time whether a country is growing or in recession.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(tcu, 12) < -2",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "pts 12m change",
  "line": -2
 },
 {
  "key": "g4_024",
  "theme": "Growth",
  "idea": "Total capital expenditure turning is a growth trend-reversal signal.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "cross_dn(yoy(neworder), 0)",
  "target": "rec12",
  "dir": 1,
  "window": 12,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g4_027",
  "theme": "Growth",
  "idea": "A falling manufacturing PMI means contracting liquidity: crypto, high-volatility and risk assets do badly and only cash (and the dollar) does well; a rising PMI means expanding liquidity, when holding cash is the mistake. Under Fed tightening almost nothing but cash works.",
  "stated": 17,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk",
   "crypto",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(avg(cfnai, 3), 3) < 0",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "CFNAI 3m avg, 3m change",
  "line": 0
 },
 {
  "key": "g4_028",
  "theme": "Growth",
  "idea": "Every crypto bull run ended when the manufacturing cycle / global PMI diffusion topped and turned down.",
  "stated": 3,
  "investor": "",
  "engines": [
   "crypto",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(avg(cfnai, 3), 3) < 0) & (lagm(chg(avg(cfnai, 3), 3), 1) >= 0)",
  "target": "btc_12m",
  "dir": -1,
  "window": 6,
  "unit": "CFNAI 3m avg, 3m change",
  "line": 0
 },
 {
  "key": "g4_029",
  "theme": "Growth",
  "idea": "Very low unemployment together with high inflation (overheated economy, Fed forced to tighten) raises recession risk over the next one to two years.",
  "stated": 9,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(unrate < 4.5) & (yoy(cpi) > 4)",
  "target": "rec18",
  "dir": 1,
  "window": 0,
  "unit": "CPI % y/y",
  "line": 4
 },
 {
  "key": "g4_030",
  "theme": "Growth",
  "idea": "US real GDP growth year over year moves with the S&P 500 and helps anticipate its direction.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(yoy(gdp), 3) > 0",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "pts change in GDP y/y",
  "line": 0
 },
 {
  "key": "g4_031",
  "theme": "Growth",
  "idea": "The stock market leads the real economy by about six months, and stocks bottom about five months before GDP turns up.",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "cross_dn(yoy(spx), 0)",
  "target": "rec12",
  "dir": 1,
  "window": 6,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g4_032",
  "theme": "Growth",
  "idea": "Don't buy into disappointing economic data or weakening nominal growth: growth surprises drive stocks both ways and equities are a nominal-growth asset, so let the weakness play out and buy lower.",
  "stated": 11,
  "investor": "",
  "engines": [
   "buy-check",
   "decision-desk",
   "brain-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "yoy(retail) < lagm(yoy(retail), 6)",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "retail sales % y/y",
  "line": None
 },
 {
  "key": "g4_033",
  "theme": "Growth",
  "idea": "Economic expansions don't die of old age; they are killed by suffocating interest rates, an oil supply shock or a financial crisis.",
  "stated": 1,
  "investor": "",
  "engines": [
   "regime-verdict",
   "alarm-board",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(chg(dff, 12) > 2) | (yoy(oil) > 50) | (stlfsi > 1)",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g4_034",
  "theme": "Growth",
  "idea": "The S&P 500's fate rests on three things: liquidity, joblessness and inflation; while liquidity grows, inflation eases and unemployment stays low, cyclicals and the index keep rising.",
  "stated": 1,
  "investor": "",
  "engines": [
   "decision-desk",
   "brain-check",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(yoy(m2) > 0) & (chg(yoy(cpi), 6) < 0) & (chg(unrate, 6) <= 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g4_035",
  "theme": "Growth",
  "idea": "Place both the economic cycle (PMIs) and the interest-rate cycle (fed funds) before picking assets; each must run its course and each combined stage favours different assets. Growth slowing while the Fed is still hiking is the worst stage for stocks.",
  "stated": 12,
  "investor": "",
  "engines": [
   "decision-desk",
   "regime-verdict"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(chg(avg(cfnai, 3), 3) < 0) & (chg(dff, 6) > 0)",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g4_036",
  "theme": "Growth",
  "idea": "Three drivers of higher equity prices: solid growth data, a Fed that is easing or at least neutral, and reasonable tech valuations.",
  "stated": 1,
  "investor": "",
  "engines": [
   "decision-desk",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(avg(cfnai, 3) > 0) & (chg(dff, 6) <= 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g4_037",
  "theme": "Growth",
  "idea": "Financial conditions feed back into the economy: Chicago Fed NFCI below zero is loose; a sharp tightening (Goldman: 100bp FCI tightening subtracts ~1 point of GDP over the next year) slows growth.",
  "stated": 2,
  "investor": "",
  "engines": [
   "plumbing",
   "regime-verdict",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(nfci, 6) > 0.5",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "NFCI 6m change",
  "line": 0.5
 },
 {
  "key": "g4_038",
  "theme": "Growth",
  "idea": "Consumer discretionary relative to consumer staples (world, or XLY/XLP; also consumer-cyclical momentum like PEZ) shows whether the economy is expanding or contracting, and stocks and crypto follow.",
  "stated": 7,
  "investor": "",
  "engines": [
   "brain-check",
   "leaders",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(ratio(xly, xlp), 6) < 0",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "% 6m change",
  "line": 0
 },
 {
  "key": "g4_039",
  "theme": "Growth",
  "idea": "Deflation / demand-destruction score: CPI falling across regions with goods CPI below zero, PPI below zero or below CPI, freight crashes, global PMI new orders under 45, export slumps with rising inventories, collapsing China credit impulse, falling real incomes and real retail sales, 10y breakevens under 1.5%, sharp oil/copper drops.",
  "stated": 21,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "commodities",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(bei10 < 1.5) & (yoy(ppi) < 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "10y breakeven %",
  "line": 1.5
 },
 {
  "key": "g4_041",
  "theme": "Growth",
  "idea": "Global trend-reversal dashboard: DXY, fed funds, Chile terms of trade, Hong Kong, eurodollar and carry gauges, US monetary base, Japan M3, 3-year yields, currency risk on/off, sovereign bond selloffs, OECD CLI, global and euro PMIs, EM and ex-US small caps, Taiwan exports, euro/ex-US HY spreads, Japan leading index and Tankan, retail money funds, floating-rate loans, fallen angels, frontier ETFs, China materials and container shipping; broad agreement signals a global reversal.",
  "stated": 3,
  "investor": "",
  "engines": [
   "regime-verdict",
   "decision-desk",
   "global-markets"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "((yoy(dxy) > 0) + (chg(dff, 6) > 0) + (yoy(hsi) < 0) + (yoy(mbase) < 0) + (yoy(copper) < 0) + (chg(hy, 6) > 0)) >= 4",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "count of 6",
  "line": 4
 },
 {
  "key": "g4_042",
  "theme": "Growth",
  "idea": "Judge a country's economic strength on five legs: jobs, consumption, industrial output, real estate prices and the stock market (Jim Rickards adds housing starts, global trade, ISM and inventories).",
  "stated": 3,
  "investor": "",
  "engines": [
   "regime-verdict",
   "decision-desk"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "((yoy(payems) > 0) + (yoy(retail) > 0) + (yoy(indpro) > 0) + (yoy(caseshiller) > 0) + (yoy(spx) > 0)) <= 2",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "legs growing (of 5)",
  "line": 2
 },
 {
  "key": "g4_047",
  "theme": "Growth",
  "idea": "The Conference Board leading index (yield curve, ISM new orders, factory orders, stock prices, credit index, 10y minus fed funds, claims, permits, expectations, factory hours) is a recession guide: falling y/y with a 6-month annualized rate below -4% means high recession risk.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "((t10y3m < 0) + (yoy(neworder) < 0) + (yoy(spx) < 0) + (yoy(claims) > 0) + (yoy(permit) < 0) + (chg(hours, 6) < 0)) >= 4",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "components negative (of 6)",
  "line": 4
 },
 {
  "key": "g4_053",
  "theme": "Growth",
  "idea": "Soros's imperial circle: a country with relatively high rates (pulling in foreign capital) and heavy deficit spending gets a broad melt-up in its asset prices and a stronger currency; it explains why US stocks held up in 2023-24 despite Fed hikes. Watch big spending bills.",
  "stated": 8,
  "investor": "George Soros",
  "engines": [
   "dollar-desk",
   "decision-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(dff - ea3m > 1) & (chg(debt_gdp, 12) > 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "fed funds minus euro 3m, pts",
  "line": 1
 },
 {
  "key": "g4_054",
  "theme": "Growth",
  "idea": "No bull market has happened without housing and bonds rallying first: housing turning up after a decline, together with a bond rally, confirms a new equity (and crypto) bull market; fighting housing is riskier than fighting the Fed.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "bottom",
   "canary",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(houst, 24) < -20) & (pct(houst, 6) > 0) & (chg(dgs10, 6) < 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g4_055",
  "theme": "Growth",
  "idea": "Housing is the most reliable early leading sector: falling permits, new home sales and builder sentiment warn 6-12 months ahead, and unemployment lags real estate by about a year.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict",
   "canary"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "yoy(permit) < -10",
  "target": "unrate_12m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": -10
 },
 {
  "key": "g4_058",
  "theme": "Growth",
  "idea": "The gap between the 30-year mortgage rate and the 30-year Treasury reads housing stress: narrow or negative means cheap mortgages and strong housing; wide or widening means weaker housing and a slowing economy.",
  "stated": 3,
  "investor": "",
  "engines": [
   "bond-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(mort30 - dgs30, 12) > 0.5",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "pts 12m change",
  "line": 0.5
 },
 {
  "key": "g4_060",
  "theme": "Growth",
  "idea": "Real estate booms are reflexive credit booms (Soros): cheaper, easier credit lifts property values, defaults fall and standards loosen; at the peak credit is maximal and the reversal forces liquidation. Controlling bubbles needs variable credit controls, not just money supply.",
  "stated": 7,
  "investor": "George Soros",
  "engines": [
   "credit-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "cross_up(sloos, 0)",
  "target": "rec18",
  "dir": 1,
  "window": 12,
  "unit": "% banks tightening",
  "line": 0
 },
 {
  "key": "g4_063",
  "theme": "Growth",
  "idea": "Falling home prices (in places like Florida) are a warning that deflation and a slowdown are coming.",
  "stated": 1,
  "investor": "",
  "engines": [
   "alarm-board",
   "canary"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "yoy(caseshiller) < 0",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g4_064",
  "theme": "Growth",
  "idea": "Real-estate booms drive inflation, lift copper and push rates up through higher money demand.",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "bond-desk",
   "commodities"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "yoy(houst) > 20",
  "target": "dgs10_chg6",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 20
 },
 {
  "key": "g4_065",
  "theme": "Growth",
  "idea": "The NAHB housing index leads the economy, S&P 500 and crypto by about a year: they top roughly a year after NAHB peaks; after the peak, wait for the interbank rate to bottom, then use the copper/gold ratio rolling over for the exit.",
  "stated": 2,
  "investor": "",
  "engines": [
   "sell-rules",
   "brain-check",
   "crypto"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(from_hi(permit, 24) < -15) & (pct(ratio(copper, gold), 3) < 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g4_066",
  "theme": "Jobs",
  "idea": "US unemployment makes or breaks the US and global economy: once the unemployment rate turns up from its cycle low the momentum is very hard to reverse, recession and lower stocks follow; exit markets and don't buy the first sign of labor weakness.",
  "stated": 16,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk",
   "sell-rules"
  ],
  "placement": "tested_rule",
  "same_as": "sahm",
  "expr": "unrate - lo(unrate, 12) >= 0.5",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "pts above 12m low",
  "line": 0.5
 },
 {
  "key": "g4_067",
  "theme": "Jobs",
  "idea": "When the Sahm rule rolls over after firing the recession is ending and liquidity returns.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "bottom",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "sahm",
  "expr": "(recent(avg(unrate, 3) - lo(avg(unrate, 3), 12) >= 0.5, 6)) & (chg(avg(unrate, 3) - lo(avg(unrate, 3), 12), 2) < 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "Sahm value",
  "line": 0.5
 },
 {
  "key": "g4_068",
  "theme": "Jobs",
  "idea": "A big, fast rise in unemployment marks the panic phase of bear markets: the deepest falls hit every market and major equity bottoms do not come until unemployment has spiked; passive 401k flows flip from steady buying to selling, so drops get fast and deep until the Fed injects liquidity. That spike is where aggressive buying opportunities appear.",
  "stated": 10,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "bottom"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "unrate - lo(unrate, 12) >= 1",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "pts above 12m low",
  "line": 1
 },
 {
  "key": "g4_069",
  "theme": "Jobs",
  "idea": "When the unemployment rate crosses above its 24-month moving average a correction or crisis has always followed.",
  "stated": 7,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "cross_up(unrate - avg(unrate, 24), 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 12,
  "unit": "pts vs 24m average",
  "line": 0
 },
 {
  "key": "g4_070",
  "theme": "Jobs",
  "idea": "The labor market drives consumer spending (about 75% of GDP), so spending needs no watching until jobs crack; business layoffs start waves of defaults that carry through to the banks.",
  "stated": 7,
  "investor": "",
  "engines": [
   "credit-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "unrate - lo(unrate, 12) >= 0.5",
  "target": "hy_chg6",
  "dir": 1,
  "window": 0,
  "unit": "pts above 12m low",
  "line": 0.5
 },
 {
  "key": "g4_071",
  "theme": "Jobs",
  "idea": "Temporary help jobs are a great recession signal: firms cut pay, hours, openings and temps before permanent staff, so falling temp employment and rising claims come before big rises in unemployment, which starts slowly and then accelerates.",
  "stated": 14,
  "investor": "",
  "engines": [
   "brain-check",
   "canary",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "yoy(temp_help) < 0",
  "target": "unrate_12m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g4_072",
  "theme": "Jobs",
  "idea": "Leading signals for the unemployment rate: California unemployment rises first, then the national rate; also banks tightening credit, Black and Hispanic unemployment, Challenger job cuts, temp help, quits and openings falling, more permanent job losers, falling participation, shorter factory hours and the KC Fed labor momentum index.",
  "stated": 12,
  "investor": "",
  "engines": [
   "brain-check",
   "canary"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "ca_ur - lo(ca_ur, 12) >= 0.5",
  "target": "unrate_12m",
  "dir": 1,
  "window": 0,
  "unit": "pts above 12m low",
  "line": 0.5
 },
 {
  "key": "g4_073",
  "theme": "Jobs",
  "idea": "Black and Hispanic unemployment act as the canary for the overall unemployment rate.",
  "stated": 4,
  "investor": "",
  "engines": [
   "canary",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "black_ur - lo(black_ur, 12) >= 1",
  "target": "unrate_12m",
  "dir": 1,
  "window": 0,
  "unit": "pts above 12m low",
  "line": 1
 },
 {
  "key": "g4_075",
  "theme": "Jobs",
  "idea": "Initial jobless claims: a 4-week average rising decisively toward ~300k and more than 20% y/y leads recessions by 3-6 months; low, stable claims are a strong all-clear.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "canary"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "yoy(claims) > 20",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 20
 },
 {
  "key": "g4_076",
  "theme": "Jobs",
  "idea": "Regional banks are the main lenders to small businesses (the biggest employers), so a big regional-bank hit causes a credit crunch and an unemployment spike.",
  "stated": 2,
  "investor": "",
  "engines": [
   "credit-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "from_hi(kre, 12) < -30",
  "target": "unrate_12m",
  "dir": 1,
  "window": 0,
  "unit": "% below 12m high",
  "line": -30
 },
 {
  "key": "g4_078",
  "theme": "Jobs",
  "idea": "Strong payroll prints lift stocks, raise expected rates and inflation and push the dollar up; very rapid payroll growth fuels inflation and rate fears that are bad for risk assets, while consumer spending runs on the labor market.",
  "stated": 3,
  "investor": "",
  "engines": [
   "bond-desk",
   "dollar-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(payems, 3) > 0.5",
  "target": "dgs10_chg6",
  "dir": 1,
  "window": 0,
  "unit": "% 3m change",
  "line": 0.5
 },
 {
  "key": "g4_082",
  "theme": "Valuation",
  "idea": "For huge global assets (Treasuries, the S&P 500, gold, the dollar) mean reversion is a helpful guide: prices far above their long-run mean tend to revert.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "quant-tools",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "z(spx, 120) > 2",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "z-score vs 10y",
  "line": 2
 },
 {
  "key": "g4_085",
  "theme": "Valuation",
  "idea": "The 10-year Treasury is the world's risk-free rate: when it rises every discounted value falls, which is how Fed tightening brings asset prices and inflation down.",
  "stated": 4,
  "investor": "",
  "engines": [
   "bond-desk",
   "decision-desk"
  ],
  "placement": "context",
  "same_as": "",
  "expr": "chg(dgs10, 6) > 1",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "pts 6m change",
  "line": 1
 },
 {
  "key": "g4_086",
  "theme": "Valuation",
  "idea": "When stock-market optimism is high and the real economy is weak, they eventually converge and reality wins: stocks fall.",
  "stated": 1,
  "investor": "",
  "engines": [
   "alarm-board",
   "regime-verdict"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(from_hi(spx, 12) > -5) & (avg(cfnai, 3) < -0.35)",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g5_001",
  "theme": "Crisis",
  "idea": "Global crisis signature: the dollar spikes while oil and the broad commodity complex dump and short bill yields drop as money runs to the safest collateral; the speed of the dollar's rise matters most, and big dollar spikes rarely stop until something breaks.",
  "stated": 21,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "dollar-desk",
   "commodities"
  ],
  "placement": "risk_check",
  "same_as": "dollar_oil_em",
  "expr": "(pct(dxy,3) > 5) & (pct(oil,3) < -15) & (chg(tb3,3) < 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "% 3m",
  "line": 5
 },
 {
  "key": "g5_002",
  "theme": "Crisis",
  "idea": "Ultimate risk-off: the dollar rises while ex-US stocks, EM currencies, oil, copper and US yields all fall over the same 1-3 months, a sign of a eurodollar retreat and sharp global slowdown (as in 2001).",
  "stated": 4,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "global-markets",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(dxy,3) > 3) & (pct(efa,3) < -10) & (chg(dgs10,3) < -0.5) & (pct(copper,3) < -10)",
  "target": "rec12",
  "dir": 1,
  "window": 6,
  "unit": "% 3m",
  "line": None
 },
 {
  "key": "g5_003",
  "theme": "Crisis",
  "idea": "Chaos signature: Treasury yields crash at the same time as stocks, oil and copper all fall hard; know why yields move (rate expectations versus flight to safety).",
  "stated": 6,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "yields_plunge",
  "expr": "(chg(dgs10,3) < -0.75) & (pct(spx,3) < -15) & (pct(oil,3) < -15) & (pct(copper,3) < -15)",
  "target": "rec12",
  "dir": 1,
  "window": 12,
  "unit": "pts 3m",
  "line": -0.75
 },
 {
  "key": "g5_004",
  "theme": "Crisis",
  "idea": "A sharp simultaneous collapse in copper, oil and the commodity index warns of a black-swan growth shock; he treats it as a reason to leave risk at once, and it has marked starts and ends of global bull and bear markets.",
  "stated": 8,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "commodities"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(copper,3) < -15) & (pct(oil,3) < -15)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "% 3m",
  "line": -15
 },
 {
  "key": "g5_005",
  "theme": "Crisis",
  "idea": "Long yields plunging across the curve (TLT spiking) is a rush to safety that warns of a crisis or black swan; he holds TLT as insurance and buys it when he expects something to break.",
  "stated": 9,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk",
   "decision-desk"
  ],
  "placement": "risk_check",
  "same_as": "yields_plunge",
  "expr": "(chg(dgs30,3) < -0.5) & (chg(dgs2,3) < -0.5)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "pts 3m",
  "line": -0.5
 },
 {
  "key": "g5_006",
  "theme": "Crisis",
  "idea": "Gold and the dollar spiking together means panic: foreign banks scramble for dollars to buy short T-bills, the only collateral everyone takes, while gold rises on flight to quality.",
  "stated": 5,
  "investor": "",
  "engines": [
   "alarm-board",
   "dollar-desk",
   "commodities"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(gold,1) > 4) & (pct(dxy,1) > 2)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 3,
  "unit": "% 1m",
  "line": None
 },
 {
  "key": "g5_007",
  "theme": "Crisis",
  "idea": "Every financial crisis lines up with a dollar spike: when credit stops circulating the large stock of dollar debt scrambles for scarce real dollars, the dollar and VIX jump until the Fed or Treasury add base money; every crisis of the last 50 years had a currency-versus-currency component, and big fast currency swings are a danger sign in themselves.",
  "stated": 8,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "dollar_surge",
  "expr": "(pct(dxy,3) > 5) & (vix > 25)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "% 3m",
  "line": 5
 },
 {
  "key": "g5_008",
  "theme": "Crisis",
  "idea": "In a crisis the dollar often dips first (about 5% in two weeks in 2008 and 2020) as countries draw down their US savings, then reverses and spikes hard.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(dxy,1) < -4) & (chg(hy,1) > 0.5)",
  "target": "dollar_6m",
  "dir": 1,
  "window": 3,
  "unit": "% 1m",
  "line": -4
 },
 {
  "key": "g5_009",
  "theme": "Crisis",
  "idea": "Stocks and long Treasuries (and even gold) falling hard together means the plumbing is breaking: there is no safe asset left, markets sell what they can, and every weak point fails at once as one meta black swan; expect a central-bank response. Hedgers who bought gold early in 2008 got hurt.",
  "stated": 13,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "plumbing"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(spx,1) < -3) & (pct(tlt,1) < -3) & (pct(gold,1) < -3)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "% 1m",
  "line": -3
 },
 {
  "key": "g5_010",
  "theme": "Crisis",
  "idea": "Developed-market currency and long bonds crashing together (UK gilts 2022: fiscal stimulus amid ~10% inflation, 30y toward 5%, LDI margin calls) forces leveraged funds to dump bonds and the central bank to reverse course and buy within days.",
  "stated": 4,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk",
   "global-markets"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(chg(gilt10,3) > 1) & (pct(gbp,3) < -5)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 3,
  "unit": "pts 3m",
  "line": 1
 },
 {
  "key": "g5_011",
  "theme": "Crisis",
  "idea": "Stress combination: the yen collapsing while Treasury yields surge and oil and food prices spike.",
  "stated": 1,
  "investor": "",
  "engines": [
   "alarm-board",
   "dollar-desk",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(jpy,3) > 5) & (chg(dgs10,3) > 0.5) & (pct(oil,3) > 20)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "% 3m",
  "line": None
 },
 {
  "key": "g5_012",
  "theme": "Crisis",
  "idea": "Flight-to-quality spread blowouts mark systemic deleveraging: on-the-run versus off-the-run Treasury gaps jumping from 5-10 bp to 60-100 bp, EM sovereign spreads from ~600 to 1500+ bp and swap spreads doubling (1998).",
  "stated": 44,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "credit-desk",
   "global-markets"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "em_oas > 2 * lagm(em_oas,3)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "% OAS",
  "line": None
 },
 {
  "key": "g5_013",
  "theme": "Crisis",
  "idea": "OFR, St. Louis Fed and ECB CISS financial stress indexes spiking (above zero and rising fast) flag systemic stress and often come before global equity dumps.",
  "stated": 3,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(stlfsi > 0) & (chg(stlfsi,3) > 1)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "index",
  "line": 0
 },
 {
  "key": "g5_014",
  "theme": "Crisis",
  "idea": "Composite stress gauge: VIX, MOVE, a funding spread, repo spikes, CDS, HY spreads and curve inversion combined into one green/yellow/red score with a plain reason line; one signal alone is not a crash call, but when several sit in their top decile together the odds of a dump jump (most meltdowns began with a dollar shortage and leverage unwinds). Also flag clusters of statistical outliers, 10y daily moves of 30-50 bp, loan-fund outflows and postponed IPOs.",
  "stated": 33,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "plumbing",
   "quant-tools"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "((rank(vix,120) > 90) + (rank(move,120) > 90) + (rank(hy,120) > 90) + (rank(stlfsi,120) > 90) + (t10y3m < 0)) >= 3",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "count of 5",
  "line": 3
 },
 {
  "key": "g5_015",
  "theme": "Crisis",
  "idea": "Crisis checklist with set thresholds (daily): DXY up >2% in a week, SOFR >50 bp over fed funds, HY spreads +100 bp, bank stocks lagging the S&P by >5%, 2s10s below -50 bp, oil and copper down >10% in a week, EM currencies down >5% in a week, VIX >30; red alert when several fire together, VIX >40, or Treasuries rally while stocks fall.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "((pct(dxy,1) > 2) + (chg(hy,1) > 1) + ((pct(xlf,1) - pct(spx,1)) < -5) + (t10y2y < -0.5) + ((pct(oil,1) < -10) & (pct(copper,1) < -10)) + (vix > 30)) >= 3",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "count of 6",
  "line": 3
 },
 {
  "key": "g5_016",
  "theme": "Crisis",
  "idea": "Core US black-swan dashboard: Chicago Fed NFCI above zero, the leading economic index falling, credit spreads widening and Treasury settlement fails spiking, all together.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "credit-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(nfci > 0) & (chg(hy,6) > 1)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "index",
  "line": 0
 },
 {
  "key": "g5_017",
  "theme": "Crisis",
  "idea": "Calm-but-fragile configuration: ample liquidity, crowded leverage and carry, low VIX and MOVE, tight spreads, low fund-manager cash and a restrictive real yield form a coiled spring. Read the configuration, not the trigger. A related tell: prices and leverage rising while volatility keeps falling is a short-volatility pump that reverses hard. In a crash, judge whether it is a positioning flush that round-trips in weeks (Aug 2024) or a funding or plumbing failure that lasts months (2008, March 2020).",
  "stated": 11,
  "investor": "",
  "engines": [
   "alarm-board",
   "regime-verdict",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(vix < 15) & (rank(hy,120) < 20) & (real10 > 1.5)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "VIX",
  "line": 15
 },
 {
  "key": "g5_020",
  "theme": "Crisis",
  "idea": "Major crises come in two waves with a quiet lull between (Asia 1997 then Russia/LTCM 1998; subprime 2007 then Lehman 2008); super liquidity crises take about a year to unfold, so do not relax when the first scare calms.",
  "stated": 7,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "recent(chg(hy,3) > 1.5, 12) & (chg(hy,3) < 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "pts",
  "line": None
 },
 {
  "key": "g5_021",
  "theme": "Crisis",
  "idea": "Rate hikes that are too big and fast leave banks holding low-coupon bonds they can only sell at a loss while depositors leave for bills and money funds; every financial crisis is a funding crisis, and stress shows up when lenders rather than borrowers are in distress (2023 regional banks).",
  "stated": 15,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "credit-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "chg(dff,18) > 3",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "pts 18m",
  "line": 3
 },
 {
  "key": "g5_022",
  "theme": "Crisis",
  "idea": "Financial crises start when banks shrink their balance sheets: sooner or later a big player misses a collateral call or a run starts and failures cascade.",
  "stated": 1,
  "investor": "",
  "engines": [
   "alarm-board",
   "credit-desk",
   "plumbing"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "yoy(loans) < 0",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g5_025",
  "theme": "Sentiment",
  "idea": "Margin debt surging (e.g. +26% y/y to a record ~$1.02T in July 2025) shows rising leverage; fast run-ups followed by a rollover came before 2000, 2008 and 2020, and high balances mean bigger forced selling if markets turn. Relative to market cap it can look moderate and may be coincident.",
  "stated": 19,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "smart-money"
  ],
  "placement": "risk_check",
  "same_as": "margin_surge",
  "expr": "recent(yoy(margin) > 40, 6) & (yoy(margin) < lagm(yoy(margin),3))",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "% y/y",
  "line": 40
 },
 {
  "key": "g5_026",
  "theme": "Sentiment",
  "idea": "Broker-dealer margin receivables (loans to customers) gauge system liquidity and turning up after a decline has marked the start of every bull market.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "smart-money"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "recent(yoy(margin) < -10, 6) & (yoy(margin) > lagm(yoy(margin),3))",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "% y/y",
  "line": -10
 },
 {
  "key": "g5_032",
  "theme": "Crisis",
  "idea": "'Blood indicator': the 3-month Treasury yield divided by the high-yield spread crossing below its 100-week average has flagged black-swan events and early turns in global liquidity.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "brain-check",
   "credit-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "cross_dn(ratio(dgs3mo,hy) - avg(ratio(dgs3mo,hy),23), 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 12,
  "unit": "ratio",
  "line": None
 },
 {
  "key": "g5_034",
  "theme": "Crisis",
  "idea": "Silver breaking out above multi-year resistance has warned that a big negative event is near.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "commodities"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "silver >= hi(silver,60)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "$",
  "line": None
 },
 {
  "key": "g5_036",
  "theme": "Crisis",
  "idea": "When the Fed cuts into a strong US economy to rescue the world (1927 for Britain, autumn 1998 after Asia/Russia/LTCM) it fuels a melt-up (1929, Nasdaq 1999-2000) and then a bust; foreign carry lending (British call money at ~20% then, yen carry now) feeds the boom.",
  "stated": 8,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(chg(dff,3) < -0.25) & (unrate < 5) & (from_hi(spx,12) > -5)",
  "target": "spx_12m",
  "dir": 1,
  "window": 12,
  "unit": "pts",
  "line": None
 },
 {
  "key": "g5_039",
  "theme": "Crisis",
  "idea": "Assets that hold up in a global liquidity crisis are real ones (land, gold, silver, energy and oil producers such as Exxon and Chevron), while ordinary stocks, banks and money funds get hit.",
  "stated": 1,
  "investor": "",
  "engines": [
   "decision-desk",
   "commodities"
  ],
  "placement": "context",
  "same_as": "",
  "expr": "pct(spx,6) < -15",
  "target": "gold_12m",
  "dir": 1,
  "window": 0,
  "unit": "% 6m",
  "line": -15
 },
 {
  "key": "g5_041",
  "theme": "Crisis",
  "idea": "US crashes go global: margin calls, forced selling, a dollar rush and herding spread a US drop to the world, and export economies (Japan, Taiwan, Korea) are hit hardest (1987, 2000, 2008, 2020, 2022).",
  "stated": 50,
  "investor": "",
  "engines": [
   "global-markets",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "pct(spx,3) < -10",
  "target": "eem_6m",
  "dir": -1,
  "window": 0,
  "unit": "% 3m",
  "line": -10
 },
 {
  "key": "g5_042",
  "theme": "Volatility",
  "idea": "Rising rates and volatility around the world feed currency volatility through rate gaps; rate volatility plus FX volatility together unwind carry trades and FX swaps (track via the Japan-US 2y gap and USD/JPY), force derivative liquidations and make liquidity vanish. With the Fed high, a strong dollar and falling liquidity, volatility has to show up somewhere.",
  "stated": 22,
  "investor": "",
  "engines": [
   "alarm-board",
   "plumbing",
   "dollar-desk",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "yen_surge",
  "expr": "(rank(move,60) > 80) & (absv(pct(jpy,3)) > 5)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "% 3m",
  "line": 5
 },
 {
  "key": "g5_044",
  "theme": "Sentiment",
  "idea": "The S&P 500 / gold ratio reads risk-on when rising and risk-off when falling.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(ratio(spx,gold),12) < 0",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g5_045",
  "theme": "Sentiment",
  "idea": "Global risk-on/off gauges: Hang Seng, high-yield currencies (AUD, NZD) against havens (USD, CHF), the 1-3y Treasury yield, junk bonds and EM high yield, EM FX and equities, copper, and curve steepness (US 10y-5y, euro 30y-5y; the US 10y-5y leads junk). When most fall together it is risk-off; EM is the purest read of global liquidity.",
  "stated": 22,
  "investor": "",
  "engines": [
   "regime-verdict",
   "global-markets",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "hang_seng",
  "expr": "(pct(hsi,3) < -10) & (chg(hy,3) > 0.5) & (pct(aud,3) < -5)",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "% 3m",
  "line": None
 },
 {
  "key": "g5_046",
  "theme": "Sentiment",
  "idea": "Reflexivity: markets drive the economy more than the reverse; because most spending comes from wealthy asset owners, a sharp stock fall quickly cuts spending and investment.",
  "stated": 5,
  "investor": "George Soros",
  "engines": [
   "regime-verdict",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "pct(spx,6) < -15",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "% 6m",
  "line": -15
 },
 {
  "key": "g5_053",
  "theme": "Volatility",
  "idea": "MOVE (Treasury option volatility) is a better liquidity read than VIX: high MOVE means bigger repo haircuts on Treasuries, wider dealer spreads, thin depth and less lending, so liquidity tightens and risk assets weaken; with BTP-Bund it forms a global funding gauge. Realized vol of SHY/IEF/TLT is a proxy.",
  "stated": 30,
  "investor": "",
  "engines": [
   "alarm-board",
   "plumbing",
   "bond-desk",
   "quant-tools"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "move > 120",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "MOVE",
  "line": 120
 },
 {
  "key": "g5_054",
  "theme": "Volatility",
  "idea": "MOVE above ~150 means credit and liquidity seize up and the Fed is losing control; rising bond vol forces margin calls on leveraged bond holders and the resulting dysfunction pushes the Fed to cut or buy bonds within weeks to months.",
  "stated": 6,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk",
   "plumbing"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "move > 150",
  "target": "dgs10_chg6",
  "dir": -1,
  "window": 0,
  "unit": "MOVE",
  "line": 150
 },
 {
  "key": "g5_055",
  "theme": "Crisis",
  "idea": "Outsized moves, a very volatile Treasury market and mounting bond losses from surging yields mean something in the financial system is about to break.",
  "stated": 3,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(move > 120) & (chg(dgs10,3) > 0.5)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "MOVE",
  "line": 120
 },
 {
  "key": "g5_056",
  "theme": "Volatility",
  "idea": "MOVE tiers for crypto and eurodollar liquidity: every crypto bull market ran with MOVE below ~60; its mean is ~80, above 100 is panic with higher margins, above 150 is pre-crisis. EM high-yield spreads tell the same story.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "move < 60",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "MOVE",
  "line": 60
 },
 {
  "key": "g5_057",
  "theme": "Volatility",
  "idea": "MOVE and the dollar surging together to 2-3 year highs means liquidity is gone and an accident may be near; low MOVE with a soft dollar means abundant liquidity.",
  "stated": 3,
  "investor": "",
  "engines": [
   "alarm-board",
   "plumbing",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(move >= hi(move,24)) & (dxy >= hi(dxy,24))",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g5_058",
  "theme": "Volatility",
  "idea": "Volatility starts in bonds or currencies and then migrates into equities; recession is the ultimate trigger for the biggest VIX surges.",
  "stated": 5,
  "investor": "",
  "engines": [
   "alarm-board",
   "regime-verdict"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(rank(move,60) > 80) & (rank(vix,60) < 50)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "pct rank",
  "line": None
 },
 {
  "key": "g5_061",
  "theme": "Volatility",
  "idea": "Volatility mean-reverts: VIX is the fear gauge and a core risk-on/off input (above 30 confirms stress, panic above 40-50, below 20 healthy). Lean against spikes in steps: start above 20, add above 30, more above 40/50, most above 70; buy options when vol is low, sell them when high.",
  "stated": 26,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict",
   "buy-check"
  ],
  "placement": "tested_rule",
  "same_as": "vix_high",
  "expr": "vix > 30",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "VIX",
  "line": 30
 },
 {
  "key": "g5_062",
  "theme": "Volatility",
  "idea": "When VIX has been above 60 and then closes back below 30, the market low has been in every time.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "bottom",
   "buy-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "cross_dn(vix,30) & recent(vix > 60, 12)",
  "target": "spx_12m",
  "dir": 1,
  "window": 12,
  "unit": "VIX",
  "line": 30
 },
 {
  "key": "g5_063",
  "theme": "Volatility",
  "idea": "VIX below ~15 near historic lows is the time to lighten up or buy puts automatically: protection is cheapest (VIX ~13 in Dec 2024 was the cheapest hedge in 20 years), especially with a very low put/call ratio and universal bullishness. Not a crash call.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "sell-rules",
   "quant-tools"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "vix < 15",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "VIX",
  "line": 15
 },
 {
  "key": "g5_064",
  "theme": "Volatility",
  "idea": "A VIX that has been held down and then starts rising off a multi-month low signals big money de-risking.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "regime-verdict"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(lo(vix,6) < 15) & (vix > 1.3 * lo(vix,6))",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "VIX",
  "line": None
 },
 {
  "key": "g5_066",
  "theme": "Volatility",
  "idea": "The dollar falling while Treasury yields jump (e.g. DXY -2% and 10y +0.4 pt in 1-4 weeks) is the mix that sends VIX toward 50 quickly.",
  "stated": 7,
  "investor": "",
  "engines": [
   "alarm-board",
   "dollar-desk",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(dxy,1) < -2) & (chg(dgs10,1) > 0.4)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 3,
  "unit": "",
  "line": None
 },
 {
  "key": "g5_077",
  "theme": "Breadth",
  "idea": "Small caps lead the big index: microcaps top first, then the Russell 2000, then the S&P 500; small caps are the most leveraged stocks and crack first when liquidity tightens, so the Russell 2000 testing lows while the S&P holds near highs means the market is weaker than it looks.",
  "stated": 17,
  "investor": "",
  "engines": [
   "brain-check",
   "leaders",
   "canary"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(ratio(rut,spx) <= lo(ratio(rut,spx),12)) & (from_hi(spx,12) > -5)",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "ratio",
  "line": None
 },
 {
  "key": "g5_078",
  "theme": "Breadth",
  "idea": "Narrow leadership is late-cycle: index highs carried by a few mega caps (top 10 near 40% of the S&P, Magnificent 7 ~60-75% of gains, 400 of 500 can fall while the index rises) with equal weight lagging and fewer stocks above their 200-day; it can run months to a year or two, but when the leaders lose momentum the whole market drops (late 1960s, 1973, 2000). A healthy rally must broaden, which needs falling rates and rising jobs and growth; equal weight starting to win means broadening.",
  "stated": 53,
  "investor": "",
  "engines": [
   "alarm-board",
   "leaders",
   "canary",
   "decision-desk"
  ],
  "placement": "risk_check",
  "same_as": "breadth_narrow",
  "expr": "(pct(ratio(rsp,spy),12) < -5) & (from_hi(spx,12) > -5)",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": -5
 },
 {
  "key": "g5_080",
  "theme": "Breadth",
  "idea": "Cyclical canary panel: small caps, transports, semis, copper/gold, homebuilders, regional banks and HYG/IEF all rolling over together (below their 200-day) is a high-conviction top warning; one alone is not.",
  "stated": 2,
  "investor": "",
  "engines": [
   "canary",
   "alarm-board",
   "leaders"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(iwm < avg(iwm,10)) & (sox < avg(sox,10)) & (ratio(copper,gold) < avg(ratio(copper,gold),10)) & (xhb < avg(xhb,10)) & (kre < avg(kre,10)) & (ratio(hyg,ief) < avg(ratio(hyg,ief),10))",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g5_081",
  "theme": "Breadth",
  "idea": "Risk-appetite ratios IWM/SPY, RSP/SPY, ARKK/SPY and XBI/SPY bottoming and rising together mark the turn from a narrow rally into a broad speculative phase where many stocks make 2-10x (2009, late 2020).",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "leaders",
   "buy-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "cross_up(pct(ratio(iwm,spy),6), 0) & (pct(ratio(rsp,spy),6) > 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "% 6m",
  "line": 0
 },
 {
  "key": "g6_001",
  "theme": "Commodities",
  "idea": "Oil doubling within a year has come before US recessions; oil is the biggest driver of inflation and bond yields, which tend to follow it.",
  "stated": 7,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk",
   "commodities",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "oil_spike",
  "expr": "pct(oil,12) > 100",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 100
 },
 {
  "key": "g6_002",
  "theme": "Commodities",
  "idea": "A fast oil spike drains liquidity, lifts inflation expectations and cuts earnings hopes; a war-driven spike can also set off a yen carry-trade unwind. A big oil drop does the reverse and frees cash for markets.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "commodities",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "oil_spike_stocks",
  "expr": "pct(oil,3) > 30",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "% 3m change",
  "line": 30
 },
 {
  "key": "g6_003",
  "theme": "Commodities",
  "idea": "Oil and other commodities mean-revert inside ranges: crude rarely stages a big rally unless it first fell a lot, and far-below-average prices drift back up (corn behaves the same way).",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "buy-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "z(oil,60) < -2",
  "target": "oil_12m",
  "dir": 1,
  "window": 0,
  "unit": "z-score vs 5y",
  "line": -2
 },
 {
  "key": "g6_004",
  "theme": "Commodities",
  "idea": "High oil cures itself: expensive fuel and job losses cut demand until the price falls back.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "decision-desk",
   "sell-rules"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(oil,12) > 50",
  "target": "oil_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 50
 },
 {
  "key": "g6_005",
  "theme": "Commodities",
  "idea": "Oil usually moves opposite the dollar (a weaker dollar makes oil cheaper abroad and lifts demand), except when war or OPEC supply shocks push both up together. Cheap, plentiful energy is what keeps growth, low inflation and the debt system working.",
  "stated": 8,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "dollar-desk",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(broad,12) < -5",
  "target": "oil_12m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": -5
 },
 {
  "key": "g6_006",
  "theme": "Commodities",
  "idea": "A strong dollar means weak commodities: they are priced in dollars and dollar-driven credit tightening cuts global factory demand.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "dollar-desk",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "dollar_surge",
  "expr": "pct(broad,12) > 5",
  "target": "copper_12m",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 5
 },
 {
  "key": "g6_008",
  "theme": "Commodities",
  "idea": "Oil's comfortable band is about $40-70: above about $70-75 it adds inflation pressure and pushes the Fed hawkish, below $40 it signals a demand collapse and deflation, so risk assets suffer at both tails.",
  "stated": 11,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "bond-desk",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "oil_sweet_spot",
  "expr": "oil > 75",
  "target": "dgs10_chg6",
  "dir": 1,
  "window": 0,
  "unit": "$ WTI",
  "line": 75
 },
 {
  "key": "g6_009",
  "theme": "Commodities",
  "idea": "About $40 a barrel has been a repeated oversold floor for oil over 10-15 years; oil reaches it in recessions as shipping and travel shrink and tends to bounce from there outside deep recessions.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "buy-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "oil < 40",
  "target": "oil_12m",
  "dir": 1,
  "window": 0,
  "unit": "$ WTI",
  "line": 40
 },
 {
  "key": "g6_010",
  "theme": "Commodities",
  "idea": "About $55 a barrel is the cost of production for oil; near or below it supply cuts limit the downside.",
  "stated": 4,
  "investor": "",
  "engines": [
   "commodities",
   "decision-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "oil < 55",
  "target": "oil_12m",
  "dir": 1,
  "window": 0,
  "unit": "$ WTI",
  "line": 55
 },
 {
  "key": "g6_011",
  "theme": "Commodities",
  "idea": "Oil damage is convex: $60 to $70 barely matters, but around $90-100 headline inflation re-accelerates, hike odds jump, yields rise and bonds and long-duration tech get hit.",
  "stated": 7,
  "investor": "",
  "engines": [
   "brain-check",
   "bond-desk",
   "commodities",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "oil > 100",
  "target": "dgs10_chg6",
  "dir": 1,
  "window": 0,
  "unit": "$ WTI",
  "line": 100
 },
 {
  "key": "g6_012",
  "theme": "Commodities",
  "idea": "Oil above $100, or oil and the dollar rising together, squeezes oil importers (Japan, Europe, non-oil EM): their currencies fall, money leaves EM and a global dollar shortage builds.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "dollar-desk",
   "global-markets",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "dollar_oil_em",
  "expr": "oil > 100",
  "target": "eem_12m",
  "dir": -1,
  "window": 0,
  "unit": "$ WTI",
  "line": 100
 },
 {
  "key": "g6_013",
  "theme": "Commodities",
  "idea": "Oil, gasoline and industrial metals are market measures of demand: rising in booms, falling in busts. A sharp oil fall signals a slowdown because fewer goods sold means fewer shipped.",
  "stated": 12,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "regime-verdict",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(oil,12) < -30",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": -30
 },
 {
  "key": "g6_014",
  "theme": "Commodities",
  "idea": "An oil crash is a recession or black-swan signal only when demand is falling, so stocks, credit and breakevens fall with it (2008, 2020); a supply-glut crash (2014-16) works like a tax cut and stocks hold up.",
  "stated": 11,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board",
   "credit-desk",
   "commodities"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(oil,12) < -30) & (chg(hy,6) > 1)",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_015",
  "theme": "Commodities",
  "idea": "Oil and copper collapsing together (more than about 10% in a week), with shipping rates falling, shows the real economy freezing.",
  "stated": 8,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "commodities",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(oil,1) < -10) & (pct(copper,1) < -10)",
  "target": "rec12",
  "dir": 1,
  "window": 6,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_018",
  "theme": "Commodities",
  "idea": "Why oil moves matters more than its level (Kilian; NY Fed; SF Fed): supply-driven rises (war, OPEC, sanctions) lift inflation and rates and hit stocks, especially tech; demand-driven rises come with strong copper, EM and cyclicals and stocks rise with oil. Second question: how close is the Fed to moving. A supply spike into a hot labor market is an orderly risk-off (July 2026: Brent near $100, hike odds up, Nasdaq down); with weak jobs it is the stagflation setup.",
  "stated": 33,
  "investor": "Lutz Kilian",
  "engines": [
   "decision-desk",
   "commodities",
   "regime-verdict",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(pct(oil,6) > 20) & (pct(copper,6) < 0)",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_027",
  "theme": "Commodities",
  "idea": "Gold rising hard is a canary that something is wrong in the financial or political system; gold at a record and up about 50% in a year says trouble is building. When gold starts pumping hard, he moves equities and risk assets to cash.",
  "stated": 11,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "sell-rules",
   "brain-check",
   "decision-desk"
  ],
  "placement": "risk_check",
  "same_as": "gold_spike",
  "expr": "pct(gold,3) > 15",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% 3m change",
  "line": 15
 },
 {
  "key": "g6_030",
  "theme": "Commodities",
  "idea": "A gold spike has marked the end of every crypto bull run: gold buying signals fear and a coming policy turn, and gold rallying while jobs, stocks and the VIX look calm is a warning.",
  "stated": 7,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "decision-desk",
   "sell-rules"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(gold,3) > 15) & (pct(btc,12) > 50)",
  "target": "btc_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_031",
  "theme": "Commodities",
  "idea": "Gold and bitcoin rising hard together is a forward warning: investors are bracing for trouble that will force the Fed to inject liquidity and dilute the dollar.",
  "stated": 4,
  "investor": "",
  "engines": [
   "alarm-board",
   "crypto",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(gold,3) > 10) & (pct(btc,3) > 30)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_032",
  "theme": "Commodities",
  "idea": "Gold and the dollar rising together warn of a risk-off event.",
  "stated": 1,
  "investor": "",
  "engines": [
   "alarm-board",
   "dollar-desk",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(gold,3) > 5) & (pct(broad,3) > 3)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_033",
  "theme": "Commodities",
  "idea": "Gold is not a reliable crash hedge in an acute dollar liquidity crisis: those who bought it in late 2007 got hurt when it fell with everything else in 2008.",
  "stated": 7,
  "investor": "",
  "engines": [
   "alarm-board",
   "commodities",
   "decision-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(broad,3) > 5) & (vix > 30)",
  "target": "gold_6m",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_034",
  "theme": "Commodities",
  "idea": "A real precious-metals bull needs a dollar bear market: after the dollar makes a big run and tops, gold makes its big run. Gold shines when a currency is in crisis or growth and inflation slow together.",
  "stated": 7,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "dollar-desk",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(hi(pct(broad,24),12) > 10) & (from_hi(broad,12) < -5)",
  "target": "gold_12m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_035",
  "theme": "Commodities",
  "idea": "Gold follows liquidity: it rallies when the dollar and yields fall and struggles when yields rise, since dollars then pay a yield and gold does not; a Treasury selloff boosts the dollar and hurts gold.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "bond-desk",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(real10,6) > 0.5",
  "target": "gold_6m",
  "dir": -1,
  "window": 0,
  "unit": "pts 6m change",
  "line": 0.5
 },
 {
  "key": "g6_036",
  "theme": "Commodities",
  "idea": "A dollar breakout usually stops gold from breaking out; gold has to wait for the dollar index to settle, and gold at all-time highs usually means the dollar is weakening. Before buying a gold breakout, require DXY flat or falling.",
  "stated": 2,
  "investor": "",
  "engines": [
   "buy-check",
   "commodities",
   "dollar-desk"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(from_hi(gold,12) > -2) & (pct(dxy,3) > 2)",
  "target": "gold_6m",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_037",
  "theme": "Commodities",
  "idea": "A real, lasting gold rally is confirmed only when gold miners surge far more than gold itself (not 1-2% moves); without miner confirmation the move is suspect. Silver tends to follow later and outrun gold.",
  "stated": 5,
  "investor": "",
  "engines": [
   "buy-check",
   "commodities",
   "decision-desk",
   "brain-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(pct(gold,3) > 5) & (pct(gdx,3) - pct(gold,3) > 10)",
  "target": "gold_12m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_042",
  "theme": "Commodities",
  "idea": "A silver breakout often warns that a major market event or crisis is near.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "commodities",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "silver >= hi(silver,36)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_045",
  "theme": "Commodities",
  "idea": "A 30-40% collapse of a major currency like the yen within 18 months to 3 years shows the global plumbing is badly broken, and the afterburn shows in gold rallying; gold does nothing most of the time and then goes wild.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "dollar-desk",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(jpy,24) > 30",
  "target": "gold_12m",
  "dir": 1,
  "window": 0,
  "unit": "% 24m change (yen per dollar)",
  "line": 30
 },
 {
  "key": "g6_046",
  "theme": "Commodities",
  "idea": "In a liquidating financial-crisis bear market everything falls on heavy volume; gold falls least and last, and that final 1-2 month gold dip is a great buying chance.",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "buy-check",
   "bottom"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(spx,12) < -20) & (pct(gold,1) < -5)",
  "target": "gold_6m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_047",
  "theme": "Commodities",
  "idea": "Gold catches up with Fed money printing only after 2-3 years, and then accelerates hard with few dips.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "lagm(pct(walcl,12),24) > 30",
  "target": "gold_12m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y two years ago",
  "line": 30
 },
 {
  "key": "g6_049",
  "theme": "Commodities",
  "idea": "Gold and bitcoin are the alchemy of chaos: when the system turns chaotic, buy them once they break to new all-time highs.",
  "stated": 1,
  "investor": "",
  "engines": [
   "buy-check",
   "commodities",
   "crypto"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(gold >= hi(gold,240)) & (stlfsi > 0)",
  "target": "gold_12m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_055",
  "theme": "Commodities",
  "idea": "Copper and the dollar turn together inversely on monthly charts: a copper top marks a dollar bottom and the reverse (euro-area PMI, EM local bonds and German stocks behave like copper).",
  "stated": 3,
  "investor": "",
  "engines": [
   "dollar-desk",
   "commodities",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "from_hi(copper,12) < -15",
  "target": "dollar_6m",
  "dir": 1,
  "window": 0,
  "unit": "% below 12m high",
  "line": -15
 },
 {
  "key": "g6_056",
  "theme": "Commodities",
  "idea": "Copper is a leading economic indicator: rising copper means a booming economy, and copper crashing hard warns of a black swan or financial crisis.",
  "stated": 1,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "commodities",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "pct(copper,3) < -20",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% 3m change",
  "line": -20
 },
 {
  "key": "g6_057",
  "theme": "Commodities",
  "idea": "Copper's year-over-year change turning signals global liquidity trend reversals and helps spot tops and bottoms in risk assets.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "regime-verdict"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "cross_up(yoy(copper), 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g6_058",
  "theme": "Commodities",
  "idea": "A rising copper/gold ratio means strong commodity demand, inflationary conditions, a weaker dollar and higher interest rates ahead (rates follow the ratio).",
  "stated": 10,
  "investor": "",
  "engines": [
   "brain-check",
   "bond-desk",
   "commodities",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "ratio(copper,gold) > avg(ratio(copper,gold),6)",
  "target": "dgs10_chg6",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_059",
  "theme": "Commodities",
  "idea": "A falling copper/gold ratio signals risk-off and deflation expectations, often before liquidity squeezes; a hard weekly drop says investors are dumping risk out of fear of something big.",
  "stated": 3,
  "investor": "",
  "engines": [
   "alarm-board",
   "commodities",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "pct(ratio(copper,gold),3) < -10",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "% 3m change",
  "line": -10
 },
 {
  "key": "g6_067",
  "theme": "Crypto",
  "idea": "Before expecting a bitcoin all-time high or a parabolic crypto run, require the S&P 500 (and MSCI World) at all-time highs, a sign of high global liquidity.",
  "stated": 6,
  "investor": "",
  "engines": [
   "buy-check",
   "crypto",
   "decision-desk",
   "brain-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "spx >= hi(spx,240)",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_068",
  "theme": "Crypto",
  "idea": "Crypto bull markets follow stocks: bitcoin's bull run has started about 3-4 months after the S&P 500 first breaks to an all-time high after a bear market, both driven by a global liquidity breakout.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(spx >= hi(spx,240)) & recent(from_hi(spx,240) < -20, 24)",
  "target": "btc_12m",
  "dir": 1,
  "window": 12,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_071",
  "theme": "Crypto",
  "idea": "Every weekly dip of bitcoin below its 250-week EMA has been a strong buying chance.",
  "stated": 1,
  "investor": "",
  "engines": [
   "buy-check",
   "crypto",
   "bottom"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "btc < avg(btc,58)",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_072",
  "theme": "Crypto",
  "idea": "In bitcoin bull markets corrections average about 22% (largest about 31%, early 2020 about 50%) and are buyable; bear markets take bitcoin down about 75% from the top before it bottoms.",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "bottom",
   "buy-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "from_hi(btc,36) < -75",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "% below 3y high",
  "line": -75
 },
 {
  "key": "g6_074",
  "theme": "Crypto",
  "idea": "Year-over-year growth in Fed securities holdings (including Treasuries over 10 years), bank securities holdings and bank reserves measures system liquidity and has timed bitcoin tops and bottoms; crypto tops come as the Fed balance sheet flatlines or shrinks.",
  "stated": 7,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "plumbing",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "fed_bs_shrink_btc",
  "expr": "cross_up(yoy(reserves), 0)",
  "target": "btc_12m",
  "dir": 1,
  "window": 6,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g6_077",
  "theme": "Crypto",
  "idea": "A sharp rise in reverse repo use means cash is leaving risk markets to park at the Fed; such spikes have lined up with the ends of crypto and speculative bull runs (spring 2021), while a falling RRP is bullish.",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(rrp,3) > 100) & (rrp > 50)",
  "target": "btc_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_078",
  "theme": "Crypto",
  "idea": "Crypto bull runs end when the dollar index and reverse repo start jumping while the Fed's balance sheet stops growing; a falling DXY and a stable SOFR show accommodative conditions.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "plumbing",
   "dollar-desk",
   "sell-rules"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(dxy,3) > 3) & (chg(rrp,3) > 0) & (pct(walcl,3) <= 0)",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_079",
  "theme": "Crypto",
  "idea": "Crypto top checklist: reverse repo spiking, a dollar rally, ETH/BTC falling, shrinking stablecoin supply, SOFR spikes and VIX above about 25 or a fast-rising stress index; when three or more align the top is in or near.",
  "stated": 8,
  "investor": "",
  "engines": [
   "sell-rules",
   "crypto",
   "alarm-board"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "((chg(rrp,3) > 0) + (pct(dxy,3) > 3) + (vix > 25) + (pct(ratio(eth,btc),3) < -10)) >= 3",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "count of signs",
  "line": 3
 },
 {
  "key": "g6_080",
  "theme": "Crypto",
  "idea": "A falling dollar index drives bitcoin bull cycles and its size sets how high they go: DXY fell about 102 to 88 in 2017 as bitcoin went $780 to $20k, and 102 to 90 in 2021 as bitcoin went $4k to $65k.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "dollar-desk",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "dollar_surge",
  "expr": "from_hi(dxy,24) < -10",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "% below 2y high",
  "line": -10
 },
 {
  "key": "g6_081",
  "theme": "Crypto",
  "idea": "A dollar spike ends crypto bull runs and risk-on: dollar scarcity tightens liquidity, forces carry unwinds and raises dollar debt burdens; dollar tops line up with crypto bottoms (2022).",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "dollar-desk",
   "sell-rules"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(dxy,6) > 7",
  "target": "btc_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% 6m change",
  "line": 7
 },
 {
  "key": "g6_082",
  "theme": "Crypto",
  "idea": "2-year and 5-year note prices move with bitcoin because both bet on Fed liquidity, and they turn first: about 2-3 months after the 2-year note price tops (yield bottoms), the crypto bull run ends.",
  "stated": 8,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "dgs2 - lo(dgs2,12) > 0.5",
  "target": "btc_dd12",
  "dir": -1,
  "window": 0,
  "unit": "pts above 12m low",
  "line": 0.5
 },
 {
  "key": "g6_083",
  "theme": "Crypto",
  "idea": "Outside periods of direct Fed easing or tightening, the 10-year yield maps risk-on and risk-off and its turns down from a high have marked crypto tops.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(hi(dgs10,6) >= hi(dgs10,24)) & (dgs10 < hi(dgs10,6) - 0.3)",
  "target": "btc_dd12",
  "dir": -1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_086",
  "theme": "Crypto",
  "idea": "Rising short-term dollar funding rates (3-month LIBOR, now SOFR) mean eurodollar liquidity is drying up: every crypto bull ended when that rate began rising year over year, and its y/y change turning down marked the start of the 2020 crypto bull.",
  "stated": 8,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "plumbing",
   "sell-rules"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "cross_up(chg(tb3,12), 0)",
  "target": "btc_12m",
  "dir": -1,
  "window": 6,
  "unit": "pts y/y change",
  "line": 0
 },
 {
  "key": "g6_087",
  "theme": "Crypto",
  "idea": "A spike up in the 1-month Treasury bill yield has come before crypto bull runs (Oct 2013, Sep 2017, Apr 2023).",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(tb3,1) > 0.25",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "pts 1m change",
  "line": 0.25
 },
 {
  "key": "g6_093",
  "theme": "Crypto",
  "idea": "A flattening or slowdown in consumer spending is bad for bitcoin.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(retail,6) <= 0",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "% 6m change",
  "line": 0
 },
 {
  "key": "g6_094",
  "theme": "Crypto",
  "idea": "A yuan devaluation pushes Chinese savers into bitcoin despite capital controls (2013, 2015-16, 2019), so yuan weakness, especially through about 7.2 per dollar, has lined up with bitcoin gains, though bitcoin can dip first if risk assets sell off together.",
  "stated": 8,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(cny,6) > 3",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "% 6m change (yuan per dollar)",
  "line": 3
 },
 {
  "key": "g6_095",
  "theme": "Crypto",
  "idea": "Global risk barometers priced in dollars (EM growth and super-liquid indexes, EM Asia and small caps, New Zealand, Australia, Stoxx 600, Singapore, Sweden, international real estate, liquidity-factor funds, world-ex-US) lead crypto: every crypto bull came with strong EM growth and ended as EM momentum turned negative; their 4-month trend preceded crypto tops and marked bottoms.",
  "stated": 17,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(eem,6) < 0",
  "target": "btc_12m",
  "dir": -1,
  "window": 0,
  "unit": "% 6m change",
  "line": 0
 },
 {
  "key": "g6_096",
  "theme": "Crypto",
  "idea": "Credit gauges mark crypto turns: junk bonds (JNK), short-term corporate bonds (VCSH), global ex-US high yield and euro high-yield yields turning up with euro PMI and sentiment rolling over have marked crypto tops and bottoms.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "credit-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(hy,3) > 0.5",
  "target": "btc_dd12",
  "dir": -1,
  "window": 0,
  "unit": "pts 3m change",
  "line": 0.5
 },
 {
  "key": "g6_110",
  "theme": "Crypto",
  "idea": "Stimulus rotation: when central banks pivot and governments spend, falling yields push money out the risk curve: bonds, stocks, bitcoin and ether first, then altcoins and meme coins go parabolic as retail returns (DOGE about 100x in 2021); then scams and regulator warnings appear, smart money sells and meme coins crash 80-95%. Liquidity is the fuel; exit at the euphoria peak.",
  "stated": 67,
  "investor": "",
  "engines": [
   "crypto",
   "decision-desk",
   "sell-rules",
   "brain-check"
  ],
  "placement": "context",
  "same_as": "",
  "expr": "(chg(dff,6) < -0.5) & (pct(walcl,6) > 5)",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_112",
  "theme": "Crypto",
  "idea": "Bonds rally first when fed funds peaks and cuts are expected; crypto and gold rally only once the Fed cuts and expands its balance sheet, and no crypto rally has come without a bond rally first. On first cuts stocks and crypto can weaken, then pump on aggressive QE.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "bond-desk",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(tlt,6) > 10",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "% 6m change",
  "line": 10
 },
 {
  "key": "g6_113",
  "theme": "Crypto",
  "idea": "Buy deep crypto dips when things are bad: crashes force the Fed into big liquidity injections that later lift crypto.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "buy-check",
   "bottom"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(btc,12) < -50) & (stlfsi > 1)",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "on/off",
  "line": None
 },
 {
  "key": "g6_115",
  "theme": "Crypto",
  "idea": "Bitcoin front-runs other risk markets: when it breaks down or up first, stocks follow.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "pct(btc,3) < -25",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "% 3m change",
  "line": -25
 },
 {
  "key": "g6_116",
  "theme": "Crypto",
  "idea": "Bitcoin usually follows a gold rally a couple of months later, with a much bigger move.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "commodities"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(gold,3) > 10",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "% 3m change",
  "line": 10
 },
 {
  "key": "g6_117",
  "theme": "Crypto",
  "idea": "Freeport-McMoRan and copper often lead or coincide with crypto bull runs through shared drivers (China stimulus, global liquidity, reflation, a weaker dollar, electrification); institutions rotate into cyclicals before retail floods into crypto. Not a perfect lead.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "commodities"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "cross_up(yoy(copper), 0)",
  "target": "btc_12m",
  "dir": 1,
  "window": 6,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g7_002",
  "theme": "Tops and bottoms",
  "idea": "In a financial crisis gold makes its monthly low first and turns up; copper turning up confirms; stocks and bitcoin bottom a few months later, and the harder the fall the bigger the rebound. Silver follows gold with bigger moves both ways; the euro-area minus US 2-year spread also turns up early.",
  "stated": 13,
  "investor": "",
  "engines": [
   "brain-check",
   "bottom",
   "decision-desk",
   "commodities"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(spx,12) < -20) & (pct(gold,3) > 0) & (pct(copper,3) > 0) & (from_lo(gold,12) > 5)",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "% from 12m high",
  "line": -20
 },
 {
  "key": "g7_003",
  "theme": "Tops and bottoms",
  "idea": "Do not buy in front of a crisis: let it play out (2008: crisis mid-September, stock low March 2009). Buy stocks or crypto during a crisis only after gold has made a monthly low and turned up, then buy near the lows.",
  "stated": 7,
  "investor": "",
  "engines": [
   "buy-check",
   "bottom",
   "decision-desk"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(from_hi(spx,12) < -20) & (gold > lo(gold,12) * 1.05) & (pct(gold,1) > 0)",
  "target": "spx_6m",
  "dir": 1,
  "window": 0,
  "unit": "% from 12m high",
  "line": -20
 },
 {
  "key": "g7_004",
  "theme": "Tops and bottoms",
  "idea": "Liquidity bottoms show first in credit total-return indexes (BBB and IG corporate total return, B-and-lower EM corporate total return, euro high-yield total return, US corporate bond total return), plus gold, the recycled paper price and the European stock fund VGK; when these have bottomed and turned up, stocks and crypto follow.",
  "stated": 9,
  "investor": "",
  "engines": [
   "brain-check",
   "credit-desk",
   "bottom",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(from_hi(spx,12) < -15) & (pct(lqd,3) > 0) & (lagm(pct(lqd,3),3) < 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "% 3m change in IG fund",
  "line": 0
 },
 {
  "key": "g7_005",
  "theme": "Tops and bottoms",
  "idea": "No durable crisis bottom until the Fed injects liquidity. The Fed reacts rather than anticipates and is forced into QE or emergency facilities only when credit and funding crack (eurodollar seizure, basis-trade unwind, MOVE spike and bond fire sales); then inflation stops mattering. If credit, bonds and currencies hold while stocks fall, the Fed waits and the bleed can last months.",
  "stated": 20,
  "investor": "",
  "engines": [
   "brain-check",
   "bottom",
   "plumbing",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(from_hi(spx,12) < -20) & (pct(walcl,3) > 5)",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "% 3m change in Fed assets",
  "line": 5
 },
 {
  "key": "g7_006",
  "theme": "Tops and bottoms",
  "idea": "Huge up days are a bear-market feature: the best days ever came deep in drawdowns (1931, 1933, +11.6% on 13 Oct 2008 while 35.9% below the high), and after them lows were retested about 85% of the time (exceptions 2018, 2020). Bear markets grind through eight to ten 10-15% drops with dead-cat bounces that fail.",
  "stated": 13,
  "investor": "",
  "engines": [
   "brain-check",
   "bottom",
   "sell-rules"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(spx,12) < -20) & (pct(spx,1) > 8)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "% 1m S&P change",
  "line": 8
 },
 {
  "key": "g7_007",
  "theme": "Tops and bottoms",
  "idea": "The biggest bear-market rallies come near the end of the bear market: an unusually large rally (10-15% or more) while still in a bear market hints the final bottom is close.",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "bottom"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(spx,12) < -20) & (from_lo(spx,6) > 15)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "% above 6m low",
  "line": 15
 },
 {
  "key": "g7_008",
  "theme": "Trend",
  "idea": "Bear-market rallies often run almost back to the old high: the 0.786 retracement of the high-to-low drop is the typical lower-high target where a double top forms before the next leg to new lows.",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "bottom",
   "chart"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "((spx - lo(spx,12)) / (hi(spx,24) - lo(spx,12)) > 0.786) & (from_hi(spx,24) < -3) & (lagm(from_hi(spx,24),6) < -20)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "retracement of drop",
  "line": 0.786
 },
 {
  "key": "g7_009",
  "theme": "Tops and bottoms",
  "idea": "After a waterfall decline (about 20% in weeks: 1987, March 2020, April 2025) the index usually rebounds near-symmetrically with no retest unless a recession follows; recovery takes about 1.4-1.7 times as long as the fall, and most rebounds start once the 10% or 20% mark is hit.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "bottom",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(spx,3) < -20) & (unrate - lo(unrate,12) < 0.5)",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "% from 3m high",
  "line": -20
 },
 {
  "key": "g7_010",
  "theme": "Tops and bottoms",
  "idea": "The biggest falls come when unemployment jumps and panic sets in; recessions are buying opportunities, and a strong rise in unemployment (about +1.5 pts from its low) during a selloff is the time to buy aggressively for the next 1-3 years.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "bottom",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(unrate - lo(unrate,12) > 1.5) & (from_hi(spx,12) < -20)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "pts above 12m low",
  "line": 1.5
 },
 {
  "key": "g7_011",
  "theme": "Tops and bottoms",
  "idea": "Stocks bottom about 5 months before GDP growth turns up because markets look ~6 months ahead; they bottom while the economy is still getting worse, so waiting for better data means buying late.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(from_lo(spx,6) > 10) & (yoy(gdp) < 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "% above 6m low",
  "line": 10
 },
 {
  "key": "g7_012",
  "theme": "Tops and bottoms",
  "idea": "Soros: when a crisis abates the range of uncertainty narrows and stocks rebound almost automatically as liquidity returns.",
  "stated": 1,
  "investor": "George Soros",
  "engines": [
   "brain-check",
   "bottom",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(hi(stlfsi,6) > 1) & (stlfsi < hi(stlfsi,6) - 1)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "St. Louis stress index",
  "line": 1
 },
 {
  "key": "g7_013",
  "theme": "Tops and bottoms",
  "idea": "Rally-start signs: bonds rallying first (equities never rally until fixed income surges), homebuilders turning up / making a higher low, a spike in the advance/decline ratio and in the share of stocks above their 50-day average (above 90%), plus turns in copper/gold, financial conditions, Chicago PMI, OECD leading index, Sahm rule, 2s10s and BBB spreads, and a spike in VIX or St. Louis stress.",
  "stated": 13,
  "investor": "",
  "engines": [
   "brain-check",
   "bottom",
   "canary",
   "buy-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(spx,12) < -15) & (pct(tlt,3) > 5) & (pct(xhb,3) > 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "% 3m change in TLT",
  "line": 5
 },
 {
  "key": "g7_017",
  "theme": "Tops and bottoms",
  "idea": "Best risk/reward buy levels by drawdown from the all-time high: S&P 500 any time; gold after -50%, silver after -75%, bitcoin and ether after -50%; bitcoin/ether treasury companies after -75% only once dilution stops and cash reserves rise.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "buy-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "from_hi(btc,48) < -50",
  "target": "btc_12m",
  "dir": 1,
  "window": 0,
  "unit": "% below 4y high",
  "line": -50
 },
 {
  "key": "g7_018",
  "theme": "Tops and bottoms",
  "idea": "Do not buy beaten-down stocks (35%+ off the high) in a bear market while plumbing and credit are in stress: a 10% 'less bad' bounce often rolls over to new lows. In normal times oversold stocks bounce; in a credit crisis cheap stocks keep collapsing and mean reversion fails.",
  "stated": 13,
  "investor": "",
  "engines": [
   "buy-check",
   "plumbing",
   "credit-desk",
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(pct(spx,2) < -10) & (chg(hy,3) > 1.5)",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "pts 3m change in HY spread",
  "line": 1.5
 },
 {
  "key": "g7_035",
  "theme": "Tops and bottoms",
  "idea": "Tops travel down the size ladder: when speculators run out of excess cash, micro caps and EM / rest-of-world small caps top first, then the Russell 2000, then the S&P 500.",
  "stated": 9,
  "investor": "",
  "engines": [
   "brain-check",
   "canary",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(rut,12) < -10) & (from_hi(spx,12) > -5)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% Russell 2000 below 12m high",
  "line": -10
 },
 {
  "key": "g7_036",
  "theme": "Tops and bottoms",
  "idea": "Nothing goes up in a straight line: parabolic, news-driven moves (crypto especially) are the least sustainable and usually give back at least half the vertical gain quickly, while slow 45-degree advances can last.",
  "stated": 10,
  "investor": "",
  "engines": [
   "sell-rules",
   "crypto",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "pct(btc,3) > 100",
  "target": "btc_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% 3m bitcoin change",
  "line": 100
 },
 {
  "key": "g7_037",
  "theme": "Tops and bottoms",
  "idea": "Signs a bull run is ending (sell rules): first lower high or lower low, a downside break of a consolidation, an outsized bearish engulfing candle, a big gap down, a break of the rising trendline, or a clean close below the moving average.",
  "stated": 9,
  "investor": "",
  "engines": [
   "sell-rules",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "cross_dn(spx - avg(spx,10), 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 6,
  "unit": "S&P minus 10m average",
  "line": 0
 },
 {
  "key": "g7_038",
  "theme": "Tops and bottoms",
  "idea": "Signs a bear market is ending: first higher low or higher high, an upside break of a consolidation, an outsized bullish engulfing candle, a big gap up, a break above the falling trendline, or a clean close above the moving average.",
  "stated": 8,
  "investor": "",
  "engines": [
   "buy-check",
   "bottom",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "cross_up(spx - avg(spx,10), 0) & (from_hi(spx,12) < -15)",
  "target": "spx_12m",
  "dir": 1,
  "window": 6,
  "unit": "S&P minus 10m average",
  "line": 0
 },
 {
  "key": "g7_039",
  "theme": "Tops and bottoms",
  "idea": "Euro, junk and corporate bonds plus global stocks falling while the dollar or yields rise is usually the sign of a top.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "canary",
   "credit-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(lqd,3) < 0) & (pct(efa,3) < 0) & (pct(dxy,3) > 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g7_042",
  "theme": "Tops and bottoms",
  "idea": "Top checklist: narrow participation, reliance on a few mega caps and excessive leverage together are a red light for a correction, especially if macro weakens; they warn but do not always predict.",
  "stated": 11,
  "investor": "",
  "engines": [
   "alarm-board",
   "canary",
   "sell-rules"
  ],
  "placement": "risk_check",
  "same_as": "breadth_narrow",
  "expr": "(pct(rsp,6) - pct(spy,6) < -5) & (yoy(margin) > 20)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g7_045",
  "theme": "Tops and bottoms",
  "idea": "When the 10-year yield bursts above 5%, fails there (double top) and falls back below 5%, the drop below 5% sparks a strong S&P rally that is likely a blow-off top before a major crash a few months later (2000, 2007).",
  "stated": 1,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "cross_dn(dgs10, 5) & recent(dgs10 > 5, 12)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 12,
  "unit": "10y yield %",
  "line": 5
 },
 {
  "key": "g7_046",
  "theme": "Trend",
  "idea": "The S&P 500 is the tide: most other assets move with its trend. Above its 10-month average hold stocks and risk assets; below it switch to Treasuries and cash.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "spx < avg(spx,10)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "S&P vs 10m average",
  "line": 0
 },
 {
  "key": "g7_047",
  "theme": "Trend",
  "idea": "Asset hierarchy: own whatever ranks top (usually the S&P 500); when stocks turn down do not hide in other sectors, rotate to another rising asset class (dollar, bonds) or sit in T-bills collecting yield; hold only rising assets.",
  "stated": 6,
  "investor": "",
  "engines": [
   "decision-desk",
   "regime-verdict",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "(spx < avg(spx,10)) & (pct(tlt,6) > 0)",
  "target": "tlt_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g7_048",
  "theme": "Trend",
  "idea": "Three-month momentum is simple and has worked for decades: own the S&P 500 (or a currency index) while its 3-month return is positive; the S&P reads best on 3-month bars.",
  "stated": 5,
  "investor": "",
  "engines": [
   "brain-check",
   "quant-tools",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(spx,3) > 0",
  "target": "spx_3m",
  "dir": 1,
  "window": 0,
  "unit": "% 3m S&P change",
  "line": 0
 },
 {
  "key": "g7_049",
  "theme": "Trend",
  "idea": "Kevin Svenson's MACD: read momentum on the monthly MACD histogram and act on its turns, not line crosses; best long when the histogram goes from dark red to light red (negative but shrinking), best short when bright green fades; weekly RSI for overbought/oversold.",
  "stated": 5,
  "investor": "Kevin Svenson",
  "engines": [
   "brain-check",
   "chart",
   "crypto"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(spx,12) < 0) & (chg(pct(spx,12),1) > 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "% 12m S&P change",
  "line": 0
 },
 {
  "key": "g7_051",
  "theme": "Trend",
  "idea": "Trend-follow rather than guess: buy only after a confirmed bottom (higher low) once price is above rising 50/200-day averages with strong momentum, ride the middle, and sell when momentum stalls and price breaks trend; accept missing the first 6-7% and giving back 5-6% at the top.",
  "stated": 10,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules",
   "leaders"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(spx > avg(spx,10)) & (avg(spx,10) > lagm(avg(spx,10),1)) & (pct(spx,6) > 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g7_053",
  "theme": "Trend",
  "idea": "Back-to-back +20% years (then another +10-15% year) confirm an early-stage bull market, not a dead-cat bounce: bear-market rallies rarely last beyond a year.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(spx,12) > 20) & (lagm(pct(spx,12),12) > 20)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "% 12m S&P change",
  "line": 20
 },
 {
  "key": "g7_054",
  "theme": "Trend",
  "idea": "Watch global stock trends (Japan, Hong Kong, Germany as liquidity barometers): while world markets make higher highs all is fine; the first lower high says go risk-off before risk assets get hit.",
  "stated": 2,
  "investor": "",
  "engines": [
   "global-markets",
   "alarm-board",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(hi(efa,6) < lagm(hi(efa,6),6)) & (pct(efa,24) > 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g7_057",
  "theme": "Breadth",
  "idea": "Utilities sharply outperforming the S&P 500 warns that something will break (seen before Covid) and a recession is close; utilities, dividend stocks and banks then fall with the market, often harder, as crowded older investors dump them together. Utilities lagging marks a bull market.",
  "stated": 12,
  "investor": "",
  "engines": [
   "brain-check",
   "canary",
   "leaders"
  ],
  "placement": "tested_rule",
  "same_as": "utilities_lead",
  "expr": "(pct(xlu,3) - pct(spx,3)) > 5",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "pts XLU minus S&P over 3m",
  "line": 5
 },
 {
  "key": "g7_058",
  "theme": "Breadth",
  "idea": "Utilities falling hard is a warning of plumbing trouble before a big drop in equities and crypto.",
  "stated": 1,
  "investor": "",
  "engines": [
   "canary",
   "alarm-board",
   "plumbing"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "pct(xlu,3) < -10",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "% 3m XLU change",
  "line": -10
 },
 {
  "key": "g7_059",
  "theme": "Breadth",
  "idea": "The inside of the market forecasts the economy about 6 months ahead: cyclicals beating defensives (e.g. discretionary+industrials over staples+utilities), a steepening curve, rising gold and bitcoin and tech leadership signal an upturn; the reverse warns of a slowdown. Higher real yields favor value and quality over long-duration growth.",
  "stated": 11,
  "investor": "",
  "engines": [
   "brain-check",
   "leaders",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(ratio(xly + xli, xlp + xlu),6) > 0) & (chg(t10y2y,6) > 0)",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g7_060",
  "theme": "Breadth",
  "idea": "Regional banks (KRE), financials (XLF) and FedEx lead the S&P 500; an outsized drop in them relative to the S&P is usually followed by an S&P dump.",
  "stated": 9,
  "investor": "",
  "engines": [
   "brain-check",
   "canary",
   "leaders"
  ],
  "placement": "tested_rule",
  "same_as": "banks_lag",
  "expr": "(pct(kre,1) - pct(spx,1)) < -10",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "pts KRE minus S&P over 1m",
  "line": -10
 },
 {
  "key": "g7_061",
  "theme": "Breadth",
  "idea": "Bank stocks carry contagion risk: even a well-run bank can be crushed by sector panic or a peer's failure (regional banks after SVB); treat all banks as one systemic bet and exit or avoid every bank name when the regional bank index breaks (e.g. -20% in a month) until the panic clears.",
  "stated": 6,
  "investor": "",
  "engines": [
   "sell-rules",
   "canary"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "pct(kre,1) < -20",
  "target": "spx_dd6",
  "dir": -1,
  "window": 3,
  "unit": "% 1m KRE change",
  "line": -20
 },
 {
  "key": "g7_066",
  "theme": "Breadth",
  "idea": "Inflation-driven rising rates steer rotation: a rising 10-year yield with rising CPI moves money out of stocks into commodities and precious metals.",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "commodities",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(yoy(cpi) > 3) & (chg(dgs10,6) > 0.5)",
  "target": "gold_12m",
  "dir": 1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g7_067",
  "theme": "Breadth",
  "idea": "Fed cuts and dovish turns help mega-cap and AI/tech stocks most, then crypto, then rate-sensitive small caps and financials.",
  "stated": 4,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "chg(dff,3) < -0.25",
  "target": "ndx_12m",
  "dir": 1,
  "window": 0,
  "unit": "pts 3m change in fed funds",
  "line": -0.25
 },
 {
  "key": "g7_068",
  "theme": "Breadth",
  "idea": "Rotation ratchet: rotation lifts the S&P 500 only when new leaders' cap-weighted gains exceed old leaders' cap-weighted losses. Rotation score = weight x return of rising sectors minus weight x drawdown of former leaders; positive = healthy hand-off, negative = rotation hiding deterioration (2022, 2000-02). Old leaders' behavior is the key signal.",
  "stated": 86,
  "investor": "",
  "engines": [
   "brain-check",
   "leaders",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(from_hi(xlk,6) < -15) & (pct(rsp,3) < 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% XLK below 6m high",
  "line": -15
 },
 {
  "key": "g7_069",
  "theme": "Breadth",
  "idea": "Four kinds of rotation: old leaders flat/rising while new leaders rise strongly (strongest); old leaders slip while breadth expands (healthy); old leaders collapse while new ones rise only modestly (dangerous); nearly all sectors falling together (systemic liquidation / bear).",
  "stated": 28,
  "investor": "",
  "engines": [
   "regime-verdict",
   "leaders",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "(pct(xlk,3) < 0) & (pct(xlf,3) < 0) & (pct(xle,3) < 0) & (pct(xlv,3) < 0) & (pct(xli,3) < 0) & (pct(xlp,3) < 0) & (pct(xlu,3) < 0) & (pct(xly,3) < 0) & (pct(xlb,3) < 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g7_070",
  "theme": "Breadth",
  "idea": "Semiconductors are the most cyclical, volatile tech group: book-to-bill above 1.0 signals expansion; rising inventories with softening memory spot prices flag a top; SOX relative to the S&P 500 works as a leading indicator.",
  "stated": 2,
  "investor": "",
  "engines": [
   "leaders",
   "canary",
   "earnings-growth"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "pct(ratio(sox,spx),6) < -10",
  "target": "ndx_12m",
  "dir": -1,
  "window": 0,
  "unit": "% 6m SOX/SPX",
  "line": -10
 },
 {
  "key": "g7_074",
  "theme": "Breadth",
  "idea": "Sell / trim canaries: small-cap growth (VBK), consumer discretionary and world growth futures making a lower low means trim crypto, tech and semis; leisure & entertainment (PEJ) dumping means consumers struggle; EM ex-state-owned (XSOE) lower lows signal trouble.",
  "stated": 3,
  "investor": "",
  "engines": [
   "canary",
   "sell-rules",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(xly < lagm(lo(xly,6),1)) & (iwm < lagm(lo(iwm,6),1))",
  "target": "ndx_12m",
  "dir": -1,
  "window": 0,
  "unit": "",
  "line": None
 },
 {
  "key": "g8_001",
  "theme": "Discipline",
  "idea": "When 3-month T-bills pay about 5% or more, the risk-free yield competes with stocks' ~9% long-run return: favour bills/bonds for a large part of the portfolio; bonds fell far less than stocks in 2008 (-12% vs -59%) and 2020 (-9% vs -32%).",
  "stated": 7,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "tb3 >= 5",
  "target": "spx_12m",
  "dir": -1,
  "window": 0,
  "unit": "%",
  "line": 5
 },
 {
  "key": "g8_023",
  "theme": "Commodities",
  "idea": "Own gold always as insurance: it can do nothing for years but rises a lot in chaos and has the best record of keeping value through crises; with Treasuries it is a cornerstone.",
  "stated": 11,
  "investor": "",
  "engines": [
   "decision-desk",
   "commodities"
  ],
  "placement": "behavior",
  "same_as": "",
  "expr": "from_hi(spx,12) < -20",
  "target": "gold_6m",
  "dir": 1,
  "window": 0,
  "unit": "% below 12m high",
  "line": -20
 },
 {
  "key": "g8_024",
  "theme": "Other",
  "idea": "Own what governments cannot easily print, devalue or confiscate, and what central banks are accumulating: gold, energy, farmland and other scarce resources, quality productive businesses, resilient crypto (BTC, ETH selectively) and global real estate. Fiat loses value against real assets over time; a rising gold price mostly says the dollar is weaker.",
  "stated": 15,
  "investor": "",
  "engines": [
   "decision-desk",
   "commodities",
   "crypto"
  ],
  "placement": "behavior",
  "same_as": "",
  "expr": "pct(broad,12) < -5",
  "target": "gold_12m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": -5
 },
 {
  "key": "g8_025",
  "theme": "Discipline",
  "idea": "Don't get shaken out: the average S&P 500 bear falls ~36% while the average bull gains ~114%; bear markets don't destroy wealth, panic selling does. In a crash sit on your hands; the index's long-run path is up and comes back to new highs.",
  "stated": 14,
  "investor": "",
  "engines": [
   "sell-rules",
   "bottom"
  ],
  "placement": "behavior",
  "same_as": "",
  "expr": "from_hi(spx,12) < -20",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "% below 12m high",
  "line": -20
 },
 {
  "key": "g8_029",
  "theme": "Other",
  "idea": "Financial markets lead the economy, not the other way round.",
  "stated": 3,
  "investor": "",
  "engines": [
   "decision-desk",
   "brain-check",
   "regime-verdict"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "pct(spx,6) < -10",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "% over 6m",
  "line": -10
 },
 {
  "key": "g8_030",
  "theme": "Discipline",
  "idea": "Corrections of 10-15% are normal after strong advances, and then the uptrend usually resumes.",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "expr": "pct(spx,12) > 20",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 20
 },
 {
  "key": "g8_032",
  "theme": "Discipline",
  "idea": "The market is riskiest when it looks safest: maximum euphoria and certainty is maximum risk, and before every crash things felt great (Jamie Dimon); sentiment changes fast.",
  "stated": 6,
  "investor": "Jamie Dimon",
  "engines": [
   "alarm-board",
   "sell-rules",
   "canary"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(vix < 12) & (from_hi(spx,12) > -3)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "VIX",
  "line": 12
 },
 {
  "key": "g8_033",
  "theme": "Discipline",
  "idea": "Be greedy when others are fearful (Warren Buffett, Peter Lynch, J. Paul Getty, Morgan Housel): a selloff is stocks going on sale, fear is the friend and euphoria the enemy; ask who is buying when everyone sells, keep cash and courage for panics, accept volatility as the entry fee, and don't skip a good opportunity today hoping for a better one.",
  "stated": 22,
  "investor": "Warren Buffett; Peter Lynch; J. Paul Getty; Morgan Housel",
  "engines": [
   "buy-check",
   "bottom",
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "vix_high",
  "expr": "umcsent < 60",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "index",
  "line": 60
 },
 {
  "key": "g8_038",
  "theme": "Commodities",
  "idea": "In natural resources you must be contrarian inside the sector (Rick Rule): bearish when everyone is bullish and bullish when everyone is bearish, or you become a victim.",
  "stated": 1,
  "investor": "Rick Rule",
  "engines": [
   "commodities",
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "expr": "from_hi(oil,24) < -50",
  "target": "oil_12m",
  "dir": 1,
  "window": 0,
  "unit": "% below 24m high",
  "line": -50
 },
 {
  "key": "g8_041",
  "theme": "Trend",
  "idea": "Never fight the trend: long cycles overpower short waves, crowd-loved assets go parabolic and unloved ones keep dumping; don't catch a falling knife or short a flying one (a stock down 90% can fall another 90%); late in a cycle leave the party.",
  "stated": 14,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules",
   "leaders"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "pct(spx,12) > 0",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 0
 },
 {
  "key": "g8_048",
  "theme": "Discipline",
  "idea": "Buy checklist: before buying check the S&P 500 outlook and the top, bottom and global-liquidity-reversal lists; buy only at support, never at or near an all-time high; no new buys while the MOVE index is rising or holding above prior support, or while HY, CCC-and-lower or euro high-yield spreads are rising.",
  "stated": 3,
  "investor": "",
  "engines": [
   "buy-check",
   "credit-desk",
   "alarm-board"
  ],
  "placement": "checklist",
  "same_as": "hy_widen",
  "expr": "(chg(move,3) > 0) | (chg(hy,3) > 0) | (chg(ccc,3) > 0)",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "3m change",
  "line": 0
 },
 {
  "key": "g8_049",
  "theme": "Discipline",
  "idea": "Not a buy-the-dip market when credit spreads are rising, the 10-year yield is spiking and economic-policy uncertainty is climbing: sit in cash and buy after the Fed steps in and volatility calms; missing the exact low is fine.",
  "stated": 1,
  "investor": "",
  "engines": [
   "buy-check",
   "decision-desk"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(chg(hy,3) > 0.5) & (chg(dgs10,3) > 0.5)",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "3m change, pts",
  "line": 0.5
 },
 {
  "key": "g8_050",
  "theme": "Discipline",
  "idea": "Exit triggers for risk assets: gold pumping hard; unemployment starting to rise; consumer leisure (PEJ) dumping; EM ex-state-owned (XSOE) and small-cap growth (VBK) making lower lows (trim crypto, tech, semis); IG 7-10y yield minus the 10y climbing; HY spreads at the bottom of their channel; home prices falling (deflation). Exit junk bonds at the first liquidity cracks.",
  "stated": 1,
  "investor": "",
  "engines": [
   "sell-rules",
   "alarm-board",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "sahm",
  "expr": "rank(hy,60) < 5",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "5y percentile",
  "line": 5
 },
 {
  "key": "g8_057",
  "theme": "Discipline",
  "idea": "Keep at least 35% after-tax in cash-like holdings (Treasuries and junk bonds via JNK); JNK yields near stocks' ~9% with less risk (Q1 2025: tech/semis -35% vs JNK -5%) but loses 25-40% in black swans, so move it to cash at the first liquidity cracks.",
  "stated": 4,
  "investor": "",
  "engines": [
   "decision-desk",
   "credit-desk",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "expr": "chg(hy,3) > 1",
  "target": "hy_chg6",
  "dir": 1,
  "window": 0,
  "unit": "3m change, pts",
  "line": 1
 },
 {
  "key": "g8_058",
  "theme": "Liquidity",
  "idea": "Trade the liquidity waves: central banks swing from tightening to panicked re-easing (repo support, stealth QE), so markets swing boom/bust with liquidity; buy weakness in liquidity crises (the end of a full deleveraging is a once-in-years opportunity), sell strength after liquidity surges, and sell as soon as liquidity flattens while inflation spikes.",
  "stated": 17,
  "investor": "",
  "engines": [
   "brain-check",
   "plumbing",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "net_liquidity_up",
  "expr": "stlfsi > 1",
  "target": "spx_12m",
  "dir": 1,
  "window": 0,
  "unit": "index",
  "line": 1
 },
 {
  "key": "g8_060",
  "theme": "Discipline",
  "idea": "Rising volatility means rising uncertainty: cut risk exposure; the higher global risk climbs, the bigger the share of cash and short Treasuries, and vice versa.",
  "stated": 3,
  "investor": "",
  "engines": [
   "decision-desk",
   "quant-tools",
   "alarm-board"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "vix > avg(vix,12) * 1.25",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "VIX vs 12m average",
  "line": 1.25
 },
 {
  "key": "g8_061",
  "theme": "Other",
  "idea": "No single indicator works alone (the curve, LEI and Sahm all misfired this cycle): an indicator only creates a bias; combine a panel weighted by confidence and act when five or six independent signals agree. Weight credit spreads and jobless claims most, curve / Sahm / ISM as a middle tier, and LEI, ISM alone, breadth timing and the Hindenburg Omen as weak.",
  "stated": 15,
  "investor": "",
  "engines": [
   "decision-desk",
   "brain-check",
   "quant-tools"
  ],
  "placement": "weighting",
  "same_as": "",
  "expr": "yoy(claims) > 20",
  "target": "rec12",
  "dir": 1,
  "window": 0,
  "unit": "% y/y",
  "line": 20
 },
 {
  "key": "g8_063",
  "theme": "Discipline",
  "idea": "Monitoring dashboard by layer and frequency: plumbing (SOFR-IORB, standing repo use at period ends, reserves vs the lowest comfortable level), flows (VIX, MOVE with ~130 as a regime-change line, gamma flip, HY/IG direction, fund-manager cash), macro tide (DXY and side of the smile, real yield, term premium, China impulse, stock-bond correlation, Fed reaction); weekly claims, breadth, reserves; monthly ISM new orders minus inventories, Sahm, LEI, SLOOS, office CMBS delinquency, earnings-revision breadth; quarterly BIS credit gap, basis-trade size, private-credit defaults, AI capex vs revenue.",
  "stated": 8,
  "investor": "",
  "engines": [
   "alarm-board",
   "plumbing",
   "canary"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "move > 130",
  "target": "spx_dd6",
  "dir": -1,
  "window": 0,
  "unit": "MOVE",
  "line": 130
 },
 {
  "key": "g8_068",
  "theme": "Tops and bottoms",
  "idea": "Don't buy too early in a collapse: don't step in front of disappointing data, let it push prices lower; waterfall sell-offs can turn into multi-year bears (Nasdaq took ~16 years to recover from 2000), and crises have calm interludes of a few months before the full blow, running a year or more.",
  "stated": 8,
  "investor": "",
  "engines": [
   "buy-check",
   "bottom"
  ],
  "placement": "checklist",
  "same_as": "",
  "expr": "(from_hi(spx,12) < -20) & (unrate - lo(unrate,12) >= 0.5)",
  "target": "spx_6m",
  "dir": -1,
  "window": 0,
  "unit": "% below 12m high",
  "line": -20
 },
 {
  "key": "g8_069",
  "theme": "Valuation",
  "idea": "When stocks run far above the real economy the two converge eventually but not right away: be patient, hold cash and be ready for severe corrections.",
  "stated": 3,
  "investor": "",
  "engines": [
   "alarm-board",
   "decision-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "expr": "(pct(spx,12) > 15) & (pct(indpro,12) < 0)",
  "target": "spx_dd12",
  "dir": -1,
  "window": 0,
  "unit": "% y/y",
  "line": 15
 }
]

WISDOM = [
 {
  "key": "g1_006",
  "theme": "Plumbing",
  "idea": "Foreign money pouring into US Treasuries is a risk-off sign; foreign official holdings or Fed custody holdings for foreign accounts falling y/y show foreigners selling Treasuries to raise dollars (dollar starvation abroad).",
  "stated": 11,
  "investor": "",
  "engines": [
   "dollar-desk",
   "alarm-board",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Needs custody and TIC series not in the vocabulary.",
  "needs": "Fed custody holdings for foreign official accounts (H.4.1), TIC foreign Treasury flows"
 },
 {
  "key": "g1_021",
  "theme": "Plumbing",
  "idea": "Fed emergency lending jumping (discount window / primary credit, Fed repo operations, BTFP-type facilities) shows interbank distrust and crisis; that injection has also marked the start of crypto bull runs once the panic passes.",
  "stated": 16,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board",
   "crypto"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Series not in the vocabulary; the alarm board already carries WLCFLL.",
  "needs": "Fed primary credit (WLCFLPCL), WLCFLL, Fed repurchase agreements (WORAL)"
 },
 {
  "key": "g1_025",
  "theme": "Liquidity",
  "idea": "Money market funds are the repo lenders: when their assets pile up fast they are hoarding cash (deposits drain from banks, liquidity tight); when retail money fund and IRA balances fall, cash is flowing back into stocks and crypto.",
  "stated": 46,
  "investor": "",
  "engines": [
   "plumbing",
   "smart-money",
   "regime-verdict"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Money fund series not in the vocabulary.",
  "needs": "money market fund assets (MMMFFAQ027S, WRMFNS/RMFSL), IRA/Keogh balances"
 },
 {
  "key": "g1_027",
  "theme": "Liquidity",
  "idea": "Global broad money (US, China, euro area, Japan in dollars) turning from contraction to growth marks the liquidity cycle turning; contraction preceded the 2000, 2008 and 2022 bear markets.",
  "stated": 9,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Only US M2 is in the vocabulary; US M2 alone almost never turns negative.",
  "needs": "China, euro area and Japan M2 converted to dollars"
 },
 {
  "key": "g1_032",
  "theme": "Liquidity",
  "idea": "Liquidity sets the backdrop and price confirms it: follow charts while big liquidity is coming, and exit when charts turn shaky even if the story still sounds fine (how Druckenmiller avoided 2008).",
  "stated": 2,
  "investor": "Stanley Druckenmiller",
  "engines": [
   "sell-rules",
   "buy-check"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Discipline principle.",
  "needs": ""
 },
 {
  "key": "g1_033",
  "theme": "Liquidity",
  "idea": "Weights for calling a liquidity turn or crisis: cross-currency basis (earliest canary, about 20%), repo stress (about 20%), credit spreads (15%, react fast), central bank policy (15%), Fed balance sheet/RRP/reserves (10%), global M2 and China (10%), dollar (10%, a symptom).",
  "stated": 18,
  "investor": "",
  "engines": [
   "crisis-scorecard",
   "alarm-board",
   "plumbing"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "Weights for the crisis scorecard; components needing basis data are missing.",
  "needs": "cross-currency basis, repo stress index"
 },
 {
  "key": "g1_045",
  "theme": "Liquidity",
  "idea": "Hot money gauges: offshore yuan weaker than onshore (capital flight), pressure on the HKD peg, falling FX reserves, US vs JGB/Bund 2-year gaps and real rates (carry incentive), USD/CNH basis, EM and HY fund flows, BIS offshore lending.",
  "stated": 1,
  "investor": "",
  "engines": [
   "global-markets",
   "dollar-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Needs offshore yuan and HKD series.",
  "needs": "CNH, HKD spot vs peg, FX reserves"
 },
 {
  "key": "g1_047",
  "theme": "Liquidity",
  "idea": "The short-term TIPS fund (VTIP) turning down anticipates liquidity tightening and coming Fed hikes; it marked crypto tops.",
  "stated": 2,
  "investor": "",
  "engines": [
   "crypto",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Fund not in the vocabulary.",
  "needs": "VTIP prices"
 },
 {
  "key": "g1_054",
  "theme": "Liquidity",
  "idea": "Cheap money always fuels speculation and bull markets, and every bubble bursts once reality returns; do not mistake a liquidity wave for permanent value.",
  "stated": 4,
  "investor": "",
  "engines": [
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Discipline principle.",
  "needs": ""
 },
 {
  "key": "g1_056",
  "theme": "Liquidity",
  "idea": "Bank balance sheet gauges: total bank cash assets lined up with crypto tops and bottoms; a sharp jump (2008, 2020) means fear and cash hoarding, a sharp drop means cash going back to work; falling deposits warn of stress.",
  "stated": 5,
  "investor": "",
  "engines": [
   "plumbing",
   "crypto"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Bank cash assets not in the vocabulary.",
  "needs": "commercial bank cash assets, deposits"
 },
 {
  "key": "g1_091",
  "theme": "Liquidity",
  "idea": "Which central banks matter: the Fed counts three to four times more than the People's Bank of China for global markets, and New Zealand's central bank has tended to move before the others.",
  "stated": 2,
  "investor": "",
  "engines": [
   "decision-desk",
   "global-markets"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "No PBoC series in the vocabulary.",
  "needs": "PBoC policy, RBNZ policy rate"
 },
 {
  "key": "g1_095",
  "theme": "Plumbing",
  "idea": "Watch SOFR in finer detail (its daily percentile spread, volume surges) to catch repo stress in real time: SOFR volume began surging on 28 Feb 2020 before the crash.",
  "stated": 4,
  "investor": "",
  "engines": [
   "plumbing"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "SOFR percentiles and volume (NY Fed)"
 },
 {
  "key": "g1_097",
  "theme": "Plumbing",
  "idea": "The gap between what banks earn at the Fed (interest on reserves) and the 90-day AA commercial paper rate shows whether smart money parks cash or deploys it (risk-off vs risk-on).",
  "stated": 19,
  "investor": "",
  "engines": [
   "plumbing",
   "smart-money"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "IORB, 90-day AA financial CP rate"
 },
 {
  "key": "g1_098",
  "theme": "Plumbing",
  "idea": "Commercial paper spreads are early warnings: 3-month CP over fed funds, AA financial CP over 3-month bills (spiking above about 0.5pt), the A2/P2 vs AA spread jumping and shrinking CP issuance mean short-term funding is getting tight.",
  "stated": 14,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board",
   "credit-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "CP series not in the vocabulary.",
  "needs": "3m CP rates (RIFSPPFAAD90NB), A2/P2 CP spread"
 },
 {
  "key": "g1_099",
  "theme": "Plumbing",
  "idea": "A 4-week bill yielding above the 3-month bill (inversion) is followed by a big dump; stocks and crypto start bull runs only after it ends. A spiking 6-month minus 3-month spread also marks a squeeze.",
  "stated": 7,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "4-week and 6-month bill rates"
 },
 {
  "key": "g1_102",
  "theme": "Plumbing",
  "idea": "Treasury market freeze signs: standing repo take-up, SOFR over IORB, the on/off-the-run spread and MOVE rising together on a non-quarter-end day (a basis-trade or repo unwind beginning), swap spreads at record lows, 10-year swap-note futures selling off, Treasury bid-ask widening and junk issuance drying up.",
  "stated": 22,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "standing repo usage, IORB, on/off-the-run spread, swap spreads, swap-note futures, Treasury bid-ask, HY issuance"
 },
 {
  "key": "g1_105",
  "theme": "Plumbing",
  "idea": "Treasury auctions warn of liquidity crises, especially bills and the 10-year: a long tail (4-6bp is disastrous; about 40bp in 2008 and 2020), bid-to-cover under 2 (bills under 2.5), allotted-at-high far above the usual ~32% (82.6% in Sept 2008), weak indirect bids and heavy dealer takedowns, which have usually been followed by Fed intervention.",
  "stated": 40,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Auction data not in the vocabulary; the auction desk has it.",
  "needs": "Treasury auction results (TreasuryDirect)"
 },
 {
  "key": "g1_106",
  "theme": "Plumbing",
  "idea": "Settlement fails in Treasuries (fails to deliver and receive) jumping, along with repo dislocation, intraday repo spikes and CP or money fund freezes, show the plumbing breaking; such spikes came just before 2008 and March 2020. Fails chain from dealer to dealer as lenders withhold collateral.",
  "stated": 23,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Fails data not in the vocabulary.",
  "needs": "primary dealer fails (NY Fed)"
 },
 {
  "key": "g1_108",
  "theme": "Plumbing",
  "idea": "Fed dollar swap lines with foreign central banks (five permanent ones) jumping, and ECB foreign-currency claims on euro-area residents spiking with a wider BTP-Bund, signal an offshore dollar shortage.",
  "stated": 12,
  "investor": "",
  "engines": [
   "dollar-desk",
   "alarm-board",
   "plumbing"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "Fed liquidity swaps (SWPT), ECB foreign currency claims"
 },
 {
  "key": "g1_109",
  "theme": "Plumbing",
  "idea": "Ameribor (unsecured overnight rate for smaller banks) rising against SOFR flags regional bank funding stress; EURIBOR minus €STR does the same for euro banks. Unsecured interbank lending rests on trust, which is why funding moved to secured SOFR after 2008.",
  "stated": 23,
  "investor": "",
  "engines": [
   "plumbing",
   "credit-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "Ameribor, €STR, EURIBOR"
 },
 {
  "key": "g1_119",
  "theme": "Plumbing",
  "idea": "Cayman or Bermuda dollars breaking their US dollar peg would mark a eurodollar and shadow banking crisis.",
  "stated": 2,
  "investor": "",
  "engines": [
   "dollar-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary; never happened.",
  "needs": "KYD/USD, BMD/USD"
 },
 {
  "key": "g1_123",
  "theme": "Plumbing",
  "idea": "Cross-currency basis (EUR/USD, USD/JPY) going sharply negative, below about -30bp, shows an offshore dollar shortage; it led 2008 and March 2020, and it is the global mirror of repo stress for non-US banks that owe about $13tn in dollars. Moving back toward zero signals relief.",
  "stated": 46,
  "investor": "",
  "engines": [
   "dollar-desk",
   "alarm-board",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary; his -30bp threshold is ready once it is.",
  "needs": "3m EUR/USD and USD/JPY cross-currency basis"
 },
 {
  "key": "g1_133",
  "theme": "Plumbing",
  "idea": "In a credit crisis hedges and collateral vanish: everything falls together and re-pledged Treasuries get frozen in margin calls or bankruptcies (Lehman), so trust in collateral breaks; do not rely on hedges or diversification in that phase.",
  "stated": 29,
  "investor": "",
  "engines": [
   "sell-rules",
   "crisis-scorecard"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Risk principle; no clean monthly trigger.",
  "needs": ""
 },
 {
  "key": "g1_134",
  "theme": "Plumbing",
  "idea": "Fed funds above SOFR means cash is plentiful and collateral scarce.",
  "stated": 1,
  "investor": "",
  "engines": [
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Only SOFR monthly max is in the vocabulary.",
  "needs": "daily SOFR average"
 },
 {
  "key": "g1_135",
  "theme": "Plumbing",
  "idea": "A negative 1-year (or 10-year) term premium signals extraordinary demand for Treasuries from collateral shortage and has dropped before every financial crisis; the 10-year normally mean-reverts around 50bp.",
  "stated": 9,
  "investor": "",
  "engines": [
   "bond-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "ACM term premium (THREEFYTP1, THREEFYTP10)"
 },
 {
  "key": "g1_136",
  "theme": "Plumbing",
  "idea": "Collateral shortage checklist: repo spikes, flight to safe assets, wider Treasury bid-ask, larger haircuts, heavy and oversubscribed central bank facilities, wider eligibility, swap spreads moving sharply, bills rich, fails rising, Fed 16-90 day holdings and foreign custody holdings falling.",
  "stated": 54,
  "investor": "",
  "engines": [
   "plumbing",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Most items need series outside the vocabulary; the bill and repo legs are tested in other items.",
  "needs": "haircuts, fails, custody holdings, 16-90 day bill holdings"
 },
 {
  "key": "g1_137",
  "theme": "Plumbing",
  "idea": "Spikes in the 1-month bill yield (Oct 2013, Sep 2017, Apr 2023) came just before crypto bull runs; he reads it as a collateral signal.",
  "stated": 4,
  "investor": "",
  "engines": [
   "crypto",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Daily 1-month bill not in the vocabulary.",
  "needs": "1-month bill yield (daily)"
 },
 {
  "key": "g2_030",
  "theme": "Dollar",
  "idea": "Foreign governments selling Treasuries and US assets, or a sharp drop in foreign direct investment into the US, usually means they are short of dollars and raising cash, not that the US is weak; do not buy the bonds of countries forced to sell.",
  "stated": 18,
  "investor": "",
  "engines": [
   "dollar-desk",
   "plumbing",
   "global-markets"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "No foreign-holdings series in the vocabulary.",
  "needs": "Fed custody holdings for foreign officials (WMTSECL1), TIC flows, FDI inflows"
 },
 {
  "key": "g2_033",
  "theme": "Dollar",
  "idea": "When US services grow faster than manufacturing (ISM services vs ISM new orders), money returns to the US and the dollar rises; when manufacturing outgrows services, money moves to manufacturing-heavy EM and the dollar falls.",
  "stated": 2,
  "investor": "",
  "engines": [
   "dollar-desk",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Neither ISM series is in the vocabulary.",
  "needs": "ISM services index and ISM manufacturing new orders"
 },
 {
  "key": "g2_042",
  "theme": "Dollar",
  "idea": "Read the dollar's trend from its weekly close, from futures positioning in the other currencies (nobody trades DXY itself) and from support/resistance with RSI at extremes.",
  "stated": 4,
  "investor": "",
  "engines": [
   "dollar-desk",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "A chart-reading habit rather than a monthly rule.",
  "needs": "CFTC positioning in EUR and JPY futures (in the COT bank)"
 },
 {
  "key": "g2_058",
  "theme": "Global",
  "idea": "The dollar spotlights the weakest financial systems: rank local currencies against the dollar and the biggest losers over 3-6 months are the countries with the most eurodollar funding risk, which later becomes economic risk and spreads to neighbours; with US yields at 5% and the dollar up 5%, foreigners earn about 10% risk-free, keeping money in dollars.",
  "stated": 12,
  "investor": "",
  "engines": [
   "global-markets",
   "dollar-desk",
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "A per-country ranking for the global markets desk.",
  "needs": ""
 },
 {
  "key": "g2_064",
  "theme": "Global",
  "idea": "Heavily indebted governments are hurt most when rates rise and the dollar is strong: debt above about 90% of GDP is a danger zone and above about 77% growth tends to slow.",
  "stated": 3,
  "investor": "",
  "engines": [
   "global-markets",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Only US debt/GDP is in the vocabulary; the idea is cross-country.",
  "needs": "government debt % GDP by country"
 },
 {
  "key": "g2_065",
  "theme": "Global",
  "idea": "Tariffs reduce dollar flows to the periphery and tighten dollar funding for emerging economies.",
  "stated": 1,
  "investor": "",
  "engines": [
   "global-markets",
   "dollar-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Needs event dates.",
  "needs": "dated list of broad US tariff actions"
 },
 {
  "key": "g2_066",
  "theme": "Global",
  "idea": "EM sovereign CDS widening while the EM currency still looks stable is a divergence that can precede contagion.",
  "stated": 1,
  "investor": "",
  "engines": [
   "global-markets",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "No EM CDS series in the vocabulary.",
  "needs": "EM sovereign CDS index"
 },
 {
  "key": "g2_067",
  "theme": "Global",
  "idea": "Odd black-swan tells he tracks: a surging Chilean unemployment rate and a falling Japanese job-vacancy (jobs-to-applicants) ratio.",
  "stated": 6,
  "investor": "",
  "engines": [
   "canary",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Neither series is in the vocabulary.",
  "needs": "Chile unemployment rate, Japan jobs-to-applicants ratio"
 },
 {
  "key": "g2_068",
  "theme": "Dollar",
  "idea": "Dollar pegs suffer when the dollar is strong: a pegged currency drifting to the weak edge of its band is a serious warning, and pegs break by 20-40% when reserves run out (Soros-style attacks pile on). 1997 anatomy: cheap US money into high-growth pegged EMs, overinvestment, Fed hikes, current-account deficits funded by foreign debt, hidden bad loans, reserves gone, peg breaks, region-wide contagion within two months; official praise and hot-money euphoria often come years before.",
  "stated": 10,
  "investor": "George Soros",
  "engines": [
   "global-markets",
   "alarm-board",
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "A per-country checklist.",
  "needs": "FX reserves and peg bands by country"
 },
 {
  "key": "g2_069",
  "theme": "Global",
  "idea": "When a central bank hikes to defend its currency and the currency keeps falling anyway, investors don't want it at any rate (Turkey); a deeply inverted local curve in a fragile EM often precedes capital flight.",
  "stated": 4,
  "investor": "",
  "engines": [
   "global-markets",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Per-country data not in the vocabulary.",
  "needs": "EM policy rates, local yield curves and FX by country"
 },
 {
  "key": "g2_083",
  "theme": "Dollar",
  "idea": "Manufacturing PMI change over 3 months predicts a country's currency against the dollar.",
  "stated": 11,
  "investor": "",
  "engines": [
   "dollar-desk",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "No country PMIs in the vocabulary.",
  "needs": "manufacturing PMIs by country"
 },
 {
  "key": "g2_085",
  "theme": "Dollar",
  "idea": "For a freely floating currency, GDP divided by narrow money (M0) tracks its value against the dollar; it does not work for pegged currencies.",
  "stated": 1,
  "investor": "",
  "engines": [
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Per-country data not in the vocabulary.",
  "needs": "GDP and M0 by country"
 },
 {
  "key": "g2_086",
  "theme": "Dollar",
  "idea": "A country's trade balance drives its currency, except for the US and financial centres (Switzerland, Singapore) where capital flows rule; Japan's widening trade deficit means more dollar demand and a weaker yen.",
  "stated": 2,
  "investor": "",
  "engines": [
   "dollar-desk",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Only the US trade balance is in the vocabulary.",
  "needs": "Japan goods trade balance and foreign trade balances"
 },
 {
  "key": "g2_088",
  "theme": "Dollar",
  "idea": "Trouble in a country shows first in its currency, then in its stocks and bonds; a sharp collapse against the dollar (for example more than 10% in 3 months) flags stress in that country's dollar funding and in the markets it lent to.",
  "stated": 15,
  "investor": "",
  "engines": [
   "global-markets",
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-country warning for the global markets desk; the market-level versions are tested in other items.",
  "needs": ""
 },
 {
  "key": "g2_090",
  "theme": "Dollar",
  "idea": "If a local currency is collapsing, hold stocks, gold, dollars or bitcoin rather than cash in that currency.",
  "stated": 2,
  "investor": "",
  "engines": [
   "buy-check"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Principle.",
  "needs": ""
 },
 {
  "key": "g2_092",
  "theme": "Global",
  "idea": "The yen is the second great liquidity provider after the dollar and perhaps the most important currency after it: through the carry trade Japan has supplied more eurodollar liquidity than the Fed; in turmoil carry traders keep proceeds in dollars, so the dollar spikes and the yen can fall.",
  "stated": 15,
  "investor": "",
  "engines": [
   "dollar-desk",
   "plumbing",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "A weighting claim; the yen rules are tested in other items.",
  "needs": "Japan bank lending / BIS yen claims"
 },
 {
  "key": "g2_093",
  "theme": "Dollar",
  "idea": "Foreign exchange is the biggest market, so cracks and volatility in currencies spread to every market and show up in the global plumbing.",
  "stated": 3,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "No FX volatility series in the vocabulary.",
  "needs": "FX implied volatility index (e.g. CVIX)"
 },
 {
  "key": "g2_094",
  "theme": "Dollar",
  "idea": "EUR/SGD and the Singapore dollar against the IMF SDR warn of eurodollar and global liquidity turning points.",
  "stated": 1,
  "investor": "",
  "engines": [
   "dollar-desk",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "Singapore dollar rates"
 },
 {
  "key": "g2_095",
  "theme": "Global",
  "idea": "Japan's bank-loan growth and M3 year over year are barometers of global, carry-funded liquidity: falling loan growth means fewer yen loans into the eurodollar system and flashes a warning that the crypto and risk bull is ending; BoJ balance-sheet growth has led bitcoin rallies by about 4 months.",
  "stated": 14,
  "investor": "",
  "engines": [
   "crypto",
   "plumbing",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "No Japan money or loan series in the vocabulary.",
  "needs": "Japan bank lending y/y, Japan M3, BoJ total assets"
 },
 {
  "key": "g2_096",
  "theme": "Global",
  "idea": "Japan's inflation drives crypto through BoJ hike fears: Japan CPI spiking has ended crypto rallies, and Japan CPI or PPI y/y peaking and rolling over has marked bitcoin bottoms.",
  "stated": 7,
  "investor": "",
  "engines": [
   "crypto",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "Japan CPI and PPI"
 },
 {
  "key": "g2_098",
  "theme": "Global",
  "idea": "A booming stock market in a country with a weak currency (Japan) is mostly the mirror image of the currency losing value; judge such rallies in dollar or gold terms before calling them strength.",
  "stated": 9,
  "investor": "",
  "engines": [
   "buy-check",
   "global-markets",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "A rule for how to read a rally, not a forecast.",
  "needs": ""
 },
 {
  "key": "g2_101",
  "theme": "Global",
  "idea": "Japan's trap: a central bank defending both its currency and its bond market cannot win - hiking to save the yen breaks bonds, banks and insurers, holding yields down lets the yen slide and pushes deflation onto China; the Fed-BoJ divergence drove a 25-30% yen fall.",
  "stated": 24,
  "investor": "",
  "engines": [
   "bond-desk",
   "dollar-desk",
   "global-markets"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "A policy dilemma; the market breaks it leads to (yen surge, JGB breakout) are tested in other items.",
  "needs": ""
 },
 {
  "key": "g2_107",
  "theme": "Global",
  "idea": "China minus US yields gauge risk appetite and dollar turns: China's 10-year falling against the US 10-year signals slowing global growth and a flight to the dollar, a turn up flags dollar tops; China ahead pulls liquidity to EM; China 10y divided by DXY gives early risk-on/off reversal warnings; foreign minus US 2-3 year gaps show global risk-on/off.",
  "stated": 16,
  "investor": "",
  "engines": [
   "dollar-desk",
   "global-markets",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "rate_gap_dollar",
  "reason": "China yields are not in the vocabulary.",
  "needs": "China 10y and 2y government yields"
 },
 {
  "key": "g2_108",
  "theme": "Global",
  "idea": "China's trade surplus is a global liquidity creator: export dollars recycled into Treasuries (with Germany's surplus) act like informal QE, lowering US yields and lifting US assets; when China's growth stalls or exports weaken the machine weakens and can turn into a deflationary liquidity crunch, at which point long US yields should plunge.",
  "stated": 22,
  "investor": "",
  "engines": [
   "bond-desk",
   "global-markets",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "No China growth series in the vocabulary.",
  "needs": "OECD China CLI, China exports and FX reserves, foreign official Treasury buying"
 },
 {
  "key": "g2_109",
  "theme": "Global",
  "idea": "China's path to growth runs through PBoC liquidity: reserve-ratio cuts and injections often lead global cycle turns, commodities and EM; a steepening Chinese curve often comes before stimulus, and China's 1-year yield under 1% (last seen at Lehman) signals deflationary stress and massive stimulus ahead. The PBoC moves the real economy more than markets.",
  "stated": 14,
  "investor": "",
  "engines": [
   "global-markets",
   "commodities",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "No PBoC or China yield series in the vocabulary.",
  "needs": "PBoC reserve ratio and net injections, China 1y/2y/10y yields"
 },
 {
  "key": "g2_110",
  "theme": "Global",
  "idea": "China's credit impulse leads global industry, commodities and EM by 6-12 months; in mid-2026 it was not firing (record-low M2 growth, deflating property).",
  "stated": 5,
  "investor": "",
  "engines": [
   "global-markets",
   "commodities",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Not in the test vocabulary, though his China money bank holds it.",
  "needs": "China credit impulse (from the China money bank)"
 },
 {
  "key": "g2_112",
  "theme": "Global",
  "idea": "China gets most of its offshore dollar financing through Hong Kong, so tightening HK credit (HIBOR spikes) chokes China and the yuan follows the Hang Seng.",
  "stated": 3,
  "investor": "",
  "engines": [
   "global-markets",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "HIBOR not in the vocabulary, and there is no yuan target.",
  "needs": "HIBOR"
 },
 {
  "key": "g2_113",
  "theme": "Global",
  "idea": "Offshore yuan weaker than onshore (CNH above CNY) and pressure on the Hong Kong dollar peg show capital flight from China.",
  "stated": 4,
  "investor": "",
  "engines": [
   "global-markets",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "offshore yuan (CNH), HKD"
 },
 {
  "key": "g2_114",
  "theme": "Global",
  "idea": "Cracks in China's shadow banking and off-balance-sheet credit break first in global tightening and spread contagion.",
  "stated": 1,
  "investor": "",
  "engines": [
   "global-markets",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "China trust / shadow credit defaults"
 },
 {
  "key": "g2_116",
  "theme": "Global",
  "idea": "China Industrial Securities reflects Chinese manufacturers' finances and has marked every crypto top.",
  "stated": 1,
  "investor": "",
  "engines": [
   "crypto"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "China Industrial Securities share price"
 },
 {
  "key": "g2_118",
  "theme": "Global",
  "idea": "Chinese listed stocks closing below 1 yuan for 20 straight sessions are delisted, so sub-1-yuan names are on a countdown.",
  "stated": 1,
  "investor": "",
  "engines": [
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-stock exclusion rule.",
  "needs": ""
 },
 {
  "key": "g2_122",
  "theme": "Global",
  "idea": "Euro-area economic sentiment and ZEW expectations flag euro trouble early and mark tops and bottoms; the euro tracks them.",
  "stated": 6,
  "investor": "",
  "engines": [
   "global-markets",
   "dollar-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "EU economic sentiment indicator (ESI), ZEW"
 },
 {
  "key": "g2_123",
  "theme": "Global",
  "idea": "EURIBOR minus €STR widening shows euro interbank credit stress (EURIBOR carries bank risk, €STR is near risk-free).",
  "stated": 35,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "The euro 3m rate alone cannot show the spread.",
  "needs": "3m EURIBOR and €STR daily"
 },
 {
  "key": "g2_125",
  "theme": "Global",
  "idea": "Rising ECB systemic stress (CISS) often transmits to US markets.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "global-markets"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary (his CISS engine holds it).",
  "needs": "ECB CISS"
 },
 {
  "key": "g3_012",
  "theme": "Rates",
  "idea": "Treasury auctions read confidence in US debt: low bid-to-cover, tails versus when-issued and a falling indirect (foreign) share signal stress; auction moves last about a day. Watch big spending bills too.",
  "stated": 10,
  "investor": "",
  "engines": [
   "auction-desk",
   "bond-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Auction data is not in the monthly vocabulary.",
  "needs": "Treasury auction results (bid-to-cover, tail, indirect share) by auction; the auction desk already pulls them."
 },
 {
  "key": "g3_045",
  "theme": "Credit",
  "idea": "Deposits leaving banks (deposits below a year ago) shrink lending; mega caps that borrow in the bond market keep winning while bank-dependent small firms and bank stocks lag for as long as deposit flight lasts.",
  "stated": 6,
  "investor": "",
  "engines": [
   "credit-desk",
   "leaders",
   "plumbing"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Deposit series not in the vocabulary; test would be deposits y/y < 0 against small caps vs S&P.",
  "needs": "Commercial bank deposits (FRED DPSACBW027SBOG)"
 },
 {
  "key": "g3_046",
  "theme": "Credit",
  "idea": "Commercial paper minus fed funds below zero goes with credit expansion and bull markets, above zero with contraction; CP spreads spike when corporate funding is stressed (2008, March 2020), and high bill/CD yields pull money from stocks.",
  "stated": 6,
  "investor": "",
  "engines": [
   "plumbing",
   "credit-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "CP rate not in the vocabulary; test would be CPFF > 0 against spx_12m.",
  "needs": "3-month AA commercial paper rate (FRED DCPF3M / CPFF)"
 },
 {
  "key": "g3_047",
  "theme": "Credit",
  "idea": "Ameribor (unsecured overnight funding among smaller and regional banks) rising versus SOFR flags regional-bank credit stress outside repo.",
  "stated": 20,
  "investor": "",
  "engines": [
   "plumbing",
   "alarm-board",
   "credit-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Ameribor not in the vocabulary; short history (2015+).",
  "needs": "AMERIBOR and SOFR daily (FRED AMERIBOR, SOFR)"
 },
 {
  "key": "g3_048",
  "theme": "Credit",
  "idea": "Euro-area junk spreads spiking mark a dollar squeeze: the euro weakens, the dollar jumps and bitcoin tends to top; fed funds minus the euro high-yield yield turning flags global liquidity turns.",
  "stated": 10,
  "investor": "",
  "engines": [
   "dollar-desk",
   "credit-desk",
   "crypto"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Euro HY series not in the vocabulary; test would be a 1 pt rise in 3 months against eur_3m (dir -1).",
  "needs": "ICE BofA Euro High Yield OAS / effective yield (FRED BAMLHE00EHYIOAS, BAMLHE00EHYIEY)"
 },
 {
  "key": "g3_059",
  "theme": "Credit",
  "idea": "Credit default swap prices rising mean investors hedge higher default risk; CDS on companies and countries warn early of trouble in their bonds and currencies.",
  "stated": 2,
  "investor": "",
  "engines": [
   "cds-desk",
   "credit-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "CDS not in the monthly vocabulary.",
  "needs": "CDS spreads (the CDS desk has DTCC data)"
 },
 {
  "key": "g3_061",
  "theme": "Credit",
  "idea": "Mid-2026 pressure points: private credit (true default near 5% with liability management, BDC liquidity could run out in 5-7 quarters under stress, double-pledged collateral), office CRE (record CMBS office delinquency ~12.3%, maturity wall), AI circular financing and sovereign term-premium repricing.",
  "stated": 8,
  "investor": "",
  "engines": [
   "crisis-scorecard",
   "credit-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Current-cycle watch items; no long history in the vocabulary.",
  "needs": "BDC redemptions, CMBS office delinquency, term premium (ACM)"
 },
 {
  "key": "g3_062",
  "theme": "Credit",
  "idea": "Choosing a high-yield fund: none is truly safe; prefer funds tilted to BB/B over CCC, with low fees and disciplined credit work (e.g. Vanguard High-Yield, PIMCO; HYG over JNK), and keep the size modest because junk still craters in recessions.",
  "stated": 20,
  "investor": "",
  "engines": [
   "buy-check",
   "credit-desk"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-fund condition: rating mix mostly BB/B, low expense ratio, small position.",
  "needs": ""
 },
 {
  "key": "g3_067",
  "theme": "Rates",
  "idea": "An inverted SOFR (old eurodollar) futures strip means big money bets overnight rates will crash in 1-2 years, which needs a recession; with the Treasury curve also inverted it bets on a severe recession, falling inflation and collateral scarcity, and trouble can come within weeks to months.",
  "stated": 25,
  "investor": "",
  "engines": [
   "plumbing",
   "canary",
   "bond-desk"
  ],
  "placement": "risk_check",
  "same_as": "curve_inverted",
  "reason": "Futures strip not in the vocabulary; the Treasury leg alone is curve_inverted.",
  "needs": "SOFR futures strip (CME) or a 2y-forward implied rate"
 },
 {
  "key": "g3_072",
  "theme": "Rates",
  "idea": "The 10y-5y spread (read inverted, weekly) gauges institutional risk appetite and leads junk bonds (JNK).",
  "stated": 5,
  "investor": "",
  "engines": [
   "credit-desk",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "No 5y series in the vocabulary; test would be chg(dgs10-dgs5,3) against hy_chg6.",
  "needs": "5y Treasury yield (DGS5)"
 },
 {
  "key": "g3_073",
  "theme": "Rates",
  "idea": "Turns in the 30y minus 5y spread lead liquidity turns and have preceded crypto tops; a wider spread means more growth and inflation expected.",
  "stated": 1,
  "investor": "",
  "engines": [
   "crypto",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "No 5y series; test would be a sharp turn in dgs30-dgs5 against btc_12m.",
  "needs": "5y Treasury yield (DGS5)"
 },
 {
  "key": "g3_074",
  "theme": "Rates",
  "idea": "The 2s5s curve inverts before the 2s10s and gives earlier warning.",
  "stated": 1,
  "investor": "",
  "engines": [
   "bond-desk",
   "canary"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "No 5y series in the vocabulary.",
  "needs": "5y Treasury yield (DGS5)"
 },
 {
  "key": "g3_075",
  "theme": "Rates",
  "idea": "A spike in the 6-month minus 3-month bill spread that then comes back down has been followed by a bull run about 6 months later.",
  "stated": 1,
  "investor": "",
  "engines": [
   "plumbing",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "No 6-month bill series in the vocabulary.",
  "needs": "6-month bill rate (FRED DTB6)"
 },
 {
  "key": "g3_088",
  "theme": "Rates",
  "idea": "A 45 bp swing in the 10y within 3 days is abnormal (normal days 5-10 bp, stress days 20-30 bp) and each case came with an S&P 500 drop of 25% or more; such spikes force liquidation of highly levered Treasury basis trades.",
  "stated": 9,
  "investor": "",
  "engines": [
   "alarm-board",
   "bond-desk",
   "plumbing"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Monthly data cannot see a 3-day swing; the alarm board can run it on daily data.",
  "needs": "daily 10y yield (FRED DGS10 daily) for a 3-day change"
 },
 {
  "key": "g3_102",
  "theme": "Rates",
  "idea": "Rates are the price of money and inflation quietly moves wealth to whoever holds assets first (Cantillon); own assets rather than cash, borrow when money is cheap and save when it is expensive, and expect banks to be fragile.",
  "stated": 9,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Principle, not a timing signal.",
  "needs": ""
 },
 {
  "key": "g3_104",
  "theme": "Inflation",
  "idea": "Commodities lead inflation: the global all-commodities index, Bloomberg commodity index, materials stocks, oil, copper, diesel and freight foreshadow CPI and its turning points; the oil/copper ratio tracks inflation pressure; falling oil pulls food prices down about 90 days later.",
  "stated": 19,
  "investor": "",
  "engines": [
   "commodities",
   "regime-verdict",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "No inflation target in the engine's target list; test would be yoy(ppi) or pct(oil,12) turning against future CPI change.",
  "needs": "a target for CPI inflation change ahead (e.g. CPI y/y change over 6-12 months)"
 },
 {
  "key": "g3_105",
  "theme": "Inflation",
  "idea": "China's producer prices lead global goods inflation and US inflation prints.",
  "stated": 4,
  "investor": "",
  "engines": [
   "global-markets",
   "commodities"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "China prices not in the vocabulary.",
  "needs": "China PPI / CPI y/y; a CPI target"
 },
 {
  "key": "g3_106",
  "theme": "Inflation",
  "idea": "ISM services prices paid leads turns in inflation.",
  "stated": 4,
  "investor": "",
  "engines": [
   "regime-verdict"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "ISM not in the vocabulary.",
  "needs": "ISM services prices index; a CPI target"
 },
 {
  "key": "g3_115",
  "theme": "Inflation",
  "idea": "In inflation, own companies with pricing power selling necessities (Coca-Cola, PepsiCo) and companies holding real assets, and prefer their stock over their bonds, since inflation moves wealth from creditors to debtors; discretionary sellers suffer.",
  "stated": 3,
  "investor": "",
  "engines": [
   "buy-check",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-stock condition: in high inflation require pricing power (stable gross margin) and necessity products.",
  "needs": ""
 },
 {
  "key": "g4_001",
  "theme": "Growth",
  "idea": "Advertising-heavy stocks and ad/social-media ETFs (e.g. SOCL, ad agencies) breaking down against the S&P 500 is an early warning of a corporate slowdown, because ad budgets are the first cost CEOs cut.",
  "stated": 17,
  "investor": "",
  "engines": [
   "canary",
   "earnings-growth",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "no advertising ETF in the vocabulary; watch SOCL/ad agencies relative to SPX on the canary page",
  "needs": "ad/social-media ETF (SOCL) or ad-agency basket price vs S&P 500"
 },
 {
  "key": "g4_005",
  "theme": "Growth",
  "idea": "Analysts cutting forward earnings estimates (S&P 500, Euro Stoxx, Nikkei) is a demand warning; compare forward EPS trends with macro data to spot divergences.",
  "stated": 4,
  "investor": "",
  "engines": [
   "earnings-growth",
   "alarm-board",
   "global-markets"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "no forward-estimate series in the vocabulary",
  "needs": "forward EPS / revision breadth for SPX, Euro Stoxx, Nikkei"
 },
 {
  "key": "g4_006",
  "theme": "Growth",
  "idea": "AI-cohort sell warning (Jim Chanos): incremental return on invested capital sliding from ~20% toward 10%, asset-light neo-clouds, and construction-in-progress hiding obsolescence; model 5-6 year useful lives for GPUs as an unpriced earnings hit (Oracle's slide previews 65-70% drawdowns).",
  "stated": 2,
  "investor": "Jim Chanos",
  "engines": [
   "sell-rules",
   "buy-check",
   "earnings-growth"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-company condition (ROIIC trend, depreciation lives); belongs on the sell rules, not a market test",
  "needs": ""
 },
 {
  "key": "g4_008",
  "theme": "Growth",
  "idea": "Freight is an early demand gauge (Baltic Dry on 3-month bars, Drewry container index, FedEx, Maersk, CIMC): freight rises fast and falls faster; a collapse (>50% y/y) signals slowdown and overcapacity, a spike (>100% y/y) bottlenecks or panic buying.",
  "stated": 16,
  "investor": "",
  "engines": [
   "canary",
   "commodities",
   "alarm-board",
   "global-markets"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "no freight series in the vocabulary; thresholds (-50% / +100% y/y) are from his notes for when the data is added",
  "needs": "Baltic Dry Index, Drewry WCI / container freight index"
 },
 {
  "key": "g4_013",
  "theme": "Growth",
  "idea": "Asian export and order data are early reads on the global cycle: Japan machine-tool orders, Japan exports (industrial supplies for Western goods) and falling new export orders in Asian PMIs signal a global demand turn.",
  "stated": 15,
  "investor": "",
  "engines": [
   "global-markets",
   "regime-verdict",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "none of these series is in the vocabulary",
  "needs": "Japan machine tool orders y/y, Japan exports y/y, Asian PMI new export orders"
 },
 {
  "key": "g4_014",
  "theme": "Growth",
  "idea": "Taiwan export growth leads world stocks and semiconductors by about 8-12 months because Taiwan sits upstream in the chip supply chain: new highs in export growth support MSCI ACWI, rolling over warns of a reversal.",
  "stated": 6,
  "investor": "",
  "engines": [
   "global-markets",
   "decision-desk",
   "leaders"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Taiwan exports not in the vocabulary",
  "needs": "Taiwan exports y/y (MOF), MSCI ACWI"
 },
 {
  "key": "g4_015",
  "theme": "Growth",
  "idea": "Taiwan's manufacturing PMI leads the US PMI and has lined up with crypto tops and bottoms.",
  "stated": 4,
  "investor": "",
  "engines": [
   "crypto",
   "global-markets"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "PMIs not in the vocabulary",
  "needs": "Taiwan manufacturing PMI, ISM PMI"
 },
 {
  "key": "g4_016",
  "theme": "Growth",
  "idea": "Global PMI diffusion (share of countries with manufacturing PMI above 50): rising diffusion means a better outlook and stronger cyclical stocks.",
  "stated": 1,
  "investor": "",
  "engines": [
   "global-markets",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "no PMI series in the vocabulary",
  "needs": "country manufacturing PMIs to compute diffusion"
 },
 {
  "key": "g4_017",
  "theme": "Growth",
  "idea": "When world imports and exports are both shrinking, world trade is contracting, which only happens in global recessions; global recessions are rare (2008, 2020) because usually some countries pull others along.",
  "stated": 2,
  "investor": "",
  "engines": [
   "global-markets",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "world trade volume not in the vocabulary",
  "needs": "CPB world trade volume (imports and exports)"
 },
 {
  "key": "g4_023",
  "theme": "Growth",
  "idea": "Rising inventory-to-sales ratios warn of a weakening economy: the auto ratio high or rising (watch its inverse, confirm with home sales and global metals) and a jump in large retailers' ratio are recession warnings.",
  "stated": 12,
  "investor": "",
  "engines": [
   "alarm-board",
   "canary",
   "regime-verdict"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "neither ratio is in the vocabulary",
  "needs": "auto inventory/sales (AISRSA), retail inventory/sales (RETAILIRSA)"
 },
 {
  "key": "g4_025",
  "theme": "Growth",
  "idea": "ISM new orders minus inventories is the sharpest cut of the ISM and leads the headline PMI by 1-6 months; a headline ISM held below 45 is recession-grade, though manufacturing (~11% of GDP) over-signals goods recessions. Business confidence and small-business optimism also lead; unemployment lags.",
  "stated": 8,
  "investor": "",
  "engines": [
   "brain-check",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "ISM components not in the vocabulary; the 45 line is from his notes",
  "needs": "ISM new orders, ISM inventories, ISM PMI, NFIB optimism"
 },
 {
  "key": "g4_026",
  "theme": "Growth",
  "idea": "Once the ISM manufacturing index crosses 50 it tends to stay on that side for 3-4 years, because cautious CEOs take their outlook from the Fed and Wall Street and hold back capex; treat a cross of 50 as a regime change, not noise.",
  "stated": 1,
  "investor": "",
  "engines": [
   "regime-verdict",
   "brain-check"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "ISM not in the vocabulary",
  "needs": "ISM manufacturing PMI"
 },
 {
  "key": "g4_040",
  "theme": "Growth",
  "idea": "Sharp drops in rate-sensitive auto and light-truck sales and construction employment come first and warn of recession or black swans.",
  "stated": 1,
  "investor": "",
  "engines": [
   "canary",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "neither series in the vocabulary",
  "needs": "light vehicle sales (ALTSALES), construction employment"
 },
 {
  "key": "g4_043",
  "theme": "Growth",
  "idea": "Global growth dashboard of 12 indicators: global manufacturing PMI (>50), US jobs, US consumer spending, PCE inflation, Brazil GDP, Chile copper exports, euro-area inflation, German Ifo, China manufacturing PMI, China PPI, Japan inflation and South Korea exports; most improving = global expansion.",
  "stated": 13,
  "investor": "",
  "engines": [
   "regime-verdict",
   "global-markets"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "most legs are not in the vocabulary",
  "needs": "global PMI, Brazil GDP, Chile copper exports, Ifo, China PMI/PPI, Korea exports"
 },
 {
  "key": "g4_044",
  "theme": "Growth",
  "idea": "Use regional leading indicators to find turning points: US LEI, ISM and Michigan sentiment; euro PMI and Eurostat ESI; Japan Economy Watchers and PMI; China NBS/Caixin PMI and confidence; EM/frontier PMIs and OECD CLIs. A new cycle low in euro sentiment warns of euro recession.",
  "stated": 10,
  "investor": "",
  "engines": [
   "global-markets",
   "regime-verdict"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "regional survey series not in the vocabulary",
  "needs": "Eurostat ESI, euro/China/Japan PMIs, Economy Watchers, OECD CLIs"
 },
 {
  "key": "g4_045",
  "theme": "Growth",
  "idea": "The global composite of OECD leading indicators (Korea, Germany, Japan, China, France, Italy, US, UK) is the single best barometer of world expansion or contraction and of the whole market; it flags the start of recessions and booms early.",
  "stated": 23,
  "investor": "",
  "engines": [
   "regime-verdict",
   "decision-desk",
   "global-markets",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "OECD CLIs not in the vocabulary; should be added as a series and tested against eem_12m and rec12",
  "needs": "OECD composite leading indicators by country (OECD/FRED)"
 },
 {
  "key": "g4_046",
  "theme": "Growth",
  "idea": "OECD leading indicators turning up from a trough mark a macro bottom forming; equities rally ahead of the recovery.",
  "stated": 2,
  "investor": "",
  "engines": [
   "bottom",
   "regime-verdict"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "OECD CLI not in the vocabulary",
  "needs": "OECD composite leading indicators"
 },
 {
  "key": "g4_048",
  "theme": "Growth",
  "idea": "CEO and business confidence falling to recession levels signals recession; market turbulence plus early softness makes CEOs cautious on hiring, capex and expansion, and that caution becomes self-fulfilling, especially when it hits consumer spending.",
  "stated": 4,
  "investor": "",
  "engines": [
   "alarm-board",
   "regime-verdict"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "business confidence series not in the vocabulary",
  "needs": "Conference Board CEO confidence, NFIB optimism"
 },
 {
  "key": "g4_052",
  "theme": "Growth",
  "idea": "Buy the S&P 500 and risk assets when the government passes aggressive fiscal stimulus, as in the 1990s.",
  "stated": 1,
  "investor": "",
  "engines": [
   "decision-desk",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "event dates not in the vocabulary",
  "needs": "dates of major fiscal stimulus bills"
 },
 {
  "key": "g4_056",
  "theme": "Growth",
  "idea": "Every time the months' supply of new houses went above 9 a recession followed (supply moves opposite to prices), and big y/y rises in new-home inventory have meant lower stocks about six months later.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "alarm-board"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "series not in the vocabulary; the 9-month line is from his notes",
  "needs": "months' supply of new houses (MSACSR)"
 },
 {
  "key": "g4_062",
  "theme": "Growth",
  "idea": "Global property contagion: wealth from China and global investors flowed into Canadian, Australian, Dubai and Florida real estate; when liquidity turns and the dollar rises, stressed foreign owners sell and the problem spreads to property markets worldwide (as in 2008).",
  "stated": 8,
  "investor": "",
  "engines": [
   "global-markets",
   "dollar-desk",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "no foreign property series in the vocabulary",
  "needs": "foreign home-price indices (Canada, Australia, Dubai), Florida prices"
 },
 {
  "key": "g4_074",
  "theme": "Jobs",
  "idea": "Truck transportation employment has rolled over before every financial crisis and black swan.",
  "stated": 3,
  "investor": "",
  "engines": [
   "canary",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "series not in the vocabulary; would test yoy < 0 against spx_dd12",
  "needs": "truck transportation payrolls (CES4348400001)"
 },
 {
  "key": "g4_077",
  "theme": "Jobs",
  "idea": "Payroll changes are coincident and unemployment lags, because firms cut every other cost before firing hard-to-replace staff; don't wait for unemployment to confirm a slowdown, use leading data.",
  "stated": 2,
  "investor": "",
  "engines": [
   "regime-verdict",
   "brain-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "claim about timing; the leading labor items (temp help, claims, California) carry the tests",
  "needs": ""
 },
 {
  "key": "g4_079",
  "theme": "Valuation",
  "idea": "The S&P 500 forward P/E averages about 18 and about 80% of index moves come from the multiple; a forward P/E of 10-11 is a great buy even in or before a recession.",
  "stated": 6,
  "investor": "",
  "engines": [
   "buy-check",
   "decision-desk"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "no P/E series in the vocabulary; the 11x line is from his notes",
  "needs": "S&P 500 forward P/E history"
 },
 {
  "key": "g4_080",
  "theme": "Valuation",
  "idea": "Valuation sets expected returns: the higher the P/E (forward, trailing or Shiller CAPE), the lower the long-run return (~16x gave ~10%/yr, 19x+ gave 1-6%; 13x ~8%, 38x ~2.5%); with CAPE near 30 vs ~17 average, diversify globally.",
  "stated": 7,
  "investor": "",
  "engines": [
   "decision-desk",
   "global-markets",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "no valuation series and no 10-year target in the vocabulary",
  "needs": "Shiller CAPE and forward P/E history; 10-year return target"
 },
 {
  "key": "g4_081",
  "theme": "Valuation",
  "idea": "Valuation (CAPE, Buffett indicator, equity risk premium) predicts 10-year returns and drawdown severity but is nearly useless for 1-2 year timing: greed can stretch, and a crash comes once investors turn risk-averse. Use valuation to size expectations, risk appetite to time.",
  "stated": 6,
  "investor": "",
  "engines": [
   "decision-desk",
   "regime-verdict"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "no valuation series in the vocabulary",
  "needs": "CAPE, Buffett indicator, ERP"
 },
 {
  "key": "g4_083",
  "theme": "Valuation",
  "idea": "Equity risk premium (S&P 500 earnings yield minus 10-year yield) gauges risk appetite and valuation; near zero means weak forward returns.",
  "stated": 1,
  "investor": "",
  "engines": [
   "decision-desk",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "no earnings yield series in the vocabulary",
  "needs": "S&P 500 earnings yield"
 },
 {
  "key": "g4_084",
  "theme": "Valuation",
  "idea": "Treasury yields are absurdly low (bond prices near a top) when the 10-year yield falls to the stock market's dividend yield.",
  "stated": 1,
  "investor": "",
  "engines": [
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "no dividend yield series in the vocabulary",
  "needs": "S&P 500 dividend yield"
 },
 {
  "key": "g4_087",
  "theme": "Valuation",
  "idea": "The more expensive the stock, the bigger its fall in a bear market: in a bear market, cut or avoid names trading at high multiples first.",
  "stated": 1,
  "investor": "",
  "engines": [
   "sell-rules",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock rule (multiple vs peers during a bear market)",
  "needs": ""
 },
 {
  "key": "g4_088",
  "theme": "Valuation",
  "idea": "Buy the dominant global leader after a crash once its P/E has compressed to about 11 (TSMC, ~65% foundry share, fell to ~11x in 2022 and then rose ~300% into 2025).",
  "stated": 4,
  "investor": "",
  "engines": [
   "buy-check",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock condition: market-share leader, large drawdown, P/E about 11",
  "needs": ""
 },
 {
  "key": "g4_090",
  "theme": "Valuation",
  "idea": "Gatekeeper ceiling (Jim Chanos): in every boom a few gatekeepers set prices (NVIDIA, TSMC in AI); no company that depends on a gatekeeper should trade at a higher multiple. Dependents above it are overvalued; a cheap gatekeeper is a buy.",
  "stated": 5,
  "investor": "Jim Chanos",
  "engines": [
   "buy-check",
   "sell-rules",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock comparison of a dependent's P/E or EV/sales with its gatekeeper's",
  "needs": ""
 },
 {
  "key": "g4_091",
  "theme": "Valuation",
  "idea": "Price = earnings x multiple: booms compound rising earnings and an expanding P/E, busts cut both; the multiple usually compresses before reported earnings fall, so buying near highs at a P/E far above its own history while growth decelerates risks losses even without an earnings bust.",
  "stated": 2,
  "investor": "",
  "engines": [
   "sell-rules",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock condition: near highs, P/E far above own history, growth decelerating",
  "needs": ""
 },
 {
  "key": "g5_018",
  "theme": "Crisis",
  "idea": "Crisis triggers are random but fragility (leverage, maturity mismatch, crowding, overvaluation) builds slowly and is measurable; most 'black swans' are foreseeable gray swans. Monitor fragility and the canaries that break first, remembering that fragile does not mean imminent.",
  "stated": 19,
  "investor": "Nassim Taleb",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "canary"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "A way of reading the stress tools rather than a single condition.",
  "needs": ""
 },
 {
  "key": "g5_019",
  "theme": "Crisis",
  "idea": "Crisis severity tracks the credit and leverage behind the bubble, not the size of the trigger: equity-only busts (1987, 2000, Nasdaq -80% with no bank failures) stayed contained while credit-financed ones (1929, 2008) became deep, slow busts. Financial panics and recessions are separate risks that can come alone (1987, 1998 panics without recession; 1990 recession without panic) or together (2008); track growth risk and liquidity risk separately.",
  "stated": 26,
  "investor": "",
  "engines": [
   "crisis-scorecard",
   "regime-verdict",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "Needs a classification of past bubbles by financing; not a single monthly condition.",
  "needs": ""
 },
 {
  "key": "g5_023",
  "theme": "Crisis",
  "idea": "A jump in discount-window primary credit borrowing shows banks in panic and a financial crisis under way.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "plumbing"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Series not in the test vocabulary.",
  "needs": "Fed primary credit (FRED WLCFLPCL)"
 },
 {
  "key": "g5_024",
  "theme": "Crisis",
  "idea": "Rising non-financial leverage (Chicago Fed NFCI leverage subindex) and surging futures open interest are early warnings of financial stress; leverage built on re-lent securities ends in cascading liquidations.",
  "stated": 5,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Inputs not in the vocabulary; margin-debt version is tested separately.",
  "needs": "NFCI nonfinancial leverage subindex (FRED NFCINONFINLEVERAGE), futures open interest"
 },
 {
  "key": "g5_027",
  "theme": "Crisis",
  "idea": "BIS early warning: a private credit-to-GDP gap above about 9 points predicted about two-thirds of banking crises three years ahead; adding property-price gaps and debt-service ratios cuts false alarms to ~12%. It flags vulnerability, not timing.",
  "stated": 8,
  "investor": "Claudio Borio",
  "engines": [
   "crisis-scorecard",
   "global-markets",
   "regime-verdict"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Gap series not in the vocabulary.",
  "needs": "BIS credit-to-GDP gap, property price gap and debt-service ratio by country"
 },
 {
  "key": "g5_028",
  "theme": "Crisis",
  "idea": "Twenty-year assets funded on two-year prices: data-center builders lock in long physical assets on short contracts at spot compute prices; that duration mismatch broke shale, railroads and 2008 repo, and this cycle repeats it at larger scale. Watch spot GPU rental prices.",
  "stated": 2,
  "investor": "Jim Chanos",
  "engines": [
   "alarm-board",
   "credit-desk",
   "watchlist"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Theme-level warning with no series in the vocabulary.",
  "needs": "spot GPU / compute rental price index"
 },
 {
  "key": "g5_029",
  "theme": "Crisis",
  "idea": "Do not watch only the Fed: the next crisis trigger is as likely to come from abroad, so give the ECB, BOJ, Hong Kong, Swiss, Taiwan and Bank of England moves equal weight in the crisis watch.",
  "stated": 6,
  "investor": "",
  "engines": [
   "alarm-board",
   "global-markets",
   "crisis-scorecard"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "A coverage principle, not a condition.",
  "needs": ""
 },
 {
  "key": "g5_030",
  "theme": "Crisis",
  "idea": "Surging unemployment in Switzerland or Chile, or Japan's job-vacancy ratio rolling over, has warned of a global black swan.",
  "stated": 9,
  "investor": "",
  "engines": [
   "alarm-board",
   "global-markets"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Inputs not in the vocabulary.",
  "needs": "Swiss unemployment rate (SECO), Chile unemployment (INE), Japan jobs-to-applicants ratio (e-Stat)"
 },
 {
  "key": "g5_031",
  "theme": "Crisis",
  "idea": "BlackRock, a giant custodian tied into the eurodollar system, falling sharply more than the S&P 500 warns of a coming financial crisis.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "watchlist"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Single-stock input not in the vocabulary.",
  "needs": "BLK price"
 },
 {
  "key": "g5_033",
  "theme": "Crisis",
  "idea": "Very sharp spikes in the Economic Policy Uncertainty index have coincided with S&P 500 selloffs and black swans (dot-com, 2008).",
  "stated": 1,
  "investor": "",
  "engines": [
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "Economic Policy Uncertainty index (FRED USEPUINDXM)"
 },
 {
  "key": "g5_043",
  "theme": "Sentiment",
  "idea": "Crowded yen carry is late-stage: USD/JPY near intervention levels (~162), speculative net yen shorts near multi-year extremes and low volatility set up a sharp squeeze; booms funded by foreign carry leverage (British call money in 1927-29, yen carry now) end in a bust when funding unwinds.",
  "stated": 8,
  "investor": "",
  "engines": [
   "alarm-board",
   "dollar-desk",
   "smart-money"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Positioning input not in the vocabulary.",
  "needs": "CFTC net yen positioning"
 },
 {
  "key": "g5_047",
  "theme": "Sentiment",
  "idea": "A sharp jump in cash holdings (banks' cash assets, retail money-market funds, IRA money parked in money funds) shows fear of something big (2008, 2020); with a sudden drop in the 10y yield and a narrowing 10y-5y spread it marks flight to safety, while a sharp drop in cash means money being redeployed.",
  "stated": 7,
  "investor": "",
  "engines": [
   "alarm-board",
   "plumbing",
   "smart-money"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Inputs not in the vocabulary.",
  "needs": "retail money-market fund assets (FRED WRMFNS), bank cash assets (H.8)"
 },
 {
  "key": "g5_049",
  "theme": "Sentiment",
  "idea": "Equity put/call is a contrarian gauge: a very high ratio (above ~1.2, everyone buying puts) is fear and a time to put money to work, possibly a short squeeze, since big crashes rarely come when everyone expects one; a very low ratio (below ~0.7) is greed. Other contrarian reads: BofA Bull & Bear at 2 or below buy, 8 or above sell; AAII extremes.",
  "stated": 11,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules",
   "regime-verdict"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Sentiment series not in the vocabulary.",
  "needs": "CBOE equity put/call, BofA Bull & Bear, AAII survey"
 },
 {
  "key": "g5_050",
  "theme": "Sentiment",
  "idea": "Extreme sentiment and positioning call for care: fund-manager cash below ~4% is a contrarian sell and record-crowded trades leave no marginal buyer; a bull market feels best just before it ends, though extended moves can stretch further.",
  "stated": 5,
  "investor": "",
  "engines": [
   "sell-rules",
   "buy-check"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "A discipline principle.",
  "needs": "BofA fund-manager cash, AAII"
 },
 {
  "key": "g5_051",
  "theme": "Sentiment",
  "idea": "Retail crypto cycle: first retail arrival (meme coins pumping, first big Dogecoin run, exchange traffic and outages) starts the bull run; about a year later, when retail is all in, loudest and most bullish (worldwide Google Trends peaks for 'bitcoin' or 'how to buy crypto', super-cycle talk, garbage coins pumping) smart money distributes and it is the top. Uniswap active users show retail entering or leaving.",
  "stated": 24,
  "investor": "",
  "engines": [
   "crypto",
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Inputs not in the vocabulary.",
  "needs": "Google Trends (worldwide) for crypto terms, exchange traffic, Uniswap active users"
 },
 {
  "key": "g5_065",
  "theme": "Volatility",
  "idea": "Fragility shows up in options first: vol-of-vol (VVIX) spikes, implied-correlation jumps, steeper put skew and broken cross-asset correlations; several together with a freight collapse and settlement fails looked like the March 2020 profile.",
  "stated": 4,
  "investor": "",
  "engines": [
   "alarm-board",
   "quant-tools"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Inputs not in the vocabulary.",
  "needs": "VVIX, implied correlation, put skew, freight index, fails"
 },
 {
  "key": "g5_071",
  "theme": "Sentiment",
  "idea": "A spike in gold futures open interest shows money running to safety and has warned of a large drop in stocks and crypto.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "smart-money"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "CFTC gold open interest"
 },
 {
  "key": "g5_072",
  "theme": "Sentiment",
  "idea": "Commercial hedgers raising their net position in eurodollar (now SOFR) futures brace for hikes, and this has led S&P 500 weakness by about a year (2012 an exception).",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "smart-money"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "CFTC SOFR / eurodollar commercial positions"
 },
 {
  "key": "g5_073",
  "theme": "Sentiment",
  "idea": "Hedge funds take about 4-5 weeks to re-enter after selling, so a fund-driven selling wave is followed by a lull of about a month.",
  "stated": 4,
  "investor": "",
  "engines": [
   "sell-rules",
   "buy-check",
   "smart-money"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Weekly timing rule; monthly data cannot test it.",
  "needs": ""
 },
 {
  "key": "g5_074",
  "theme": "Sentiment",
  "idea": "Per-stock: a high or rising short interest (% of float short) marks growing bearishness and a riskier stock.",
  "stated": 1,
  "investor": "",
  "engines": [
   "buy-check",
   "smart-money"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-stock condition.",
  "needs": ""
 },
 {
  "key": "g5_075",
  "theme": "Sentiment",
  "idea": "Passive 401k and index flows buy mechanically regardless of price; once withdrawals exceed contributions for a sustained period the same mechanism becomes self-reinforcing selling.",
  "stated": 3,
  "investor": "",
  "engines": [
   "alarm-board",
   "smart-money"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "equity fund and ETF net flows"
 },
 {
  "key": "g5_076",
  "theme": "Sentiment",
  "idea": "Crypto: deeply and persistently negative perpetual funding rates show longs unwinding with no new buyers, a possible reversal.",
  "stated": 2,
  "investor": "",
  "engines": [
   "crypto",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "perpetual funding rates"
 },
 {
  "key": "g5_079",
  "theme": "Breadth",
  "idea": "When rates are high, gains concentrate in rate-insensitive giants while ordinary and small firms are hurt by borrowing costs (2023: Magnificent 7 ~75% of S&P gains, the other 493 ~3%, microcaps down).",
  "stated": 2,
  "investor": "",
  "engines": [
   "leaders",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "breadth_narrow",
  "reason": "No target for equal-weight versus cap-weight returns.",
  "needs": "equal-weight minus cap-weight forward return as a target"
 },
 {
  "key": "g5_082",
  "theme": "Breadth",
  "idea": "Broad participation confirms a bull: a record S&P advance/decline ratio has been followed by a new index high every time since 1950, and a rising count of 52-week highs means the trend is getting stronger.",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "leaders"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Breadth series not in the vocabulary.",
  "needs": "S&P 500 advance/decline line, new 52-week highs count"
 },
 {
  "key": "g5_083",
  "theme": "Breadth",
  "idea": "When 80-90% of an index's stocks sit above their 200-day average sentiment is overheated and corrections tend to follow within 1-3 months, though with strong fundamentals the dip can be a buying chance.",
  "stated": 1,
  "investor": "",
  "engines": [
   "brain-check",
   "leaders"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "Not in the vocabulary.",
  "needs": "% of S&P members above 200-day"
 },
 {
  "key": "g6_007",
  "theme": "Commodities",
  "idea": "Oil (and copper or diesel) futures flipping into backwardation, with the front month above later months, is a big warning that has come before financial crises and black swans.",
  "stated": 7,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "commodities",
   "canary"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "The vocabulary has only front-month prices, so the curve shape cannot be measured.",
  "needs": "front-month minus 2nd/4th-month futures spreads for WTI, Brent, copper and diesel (curve history)"
 },
 {
  "key": "g6_025",
  "theme": "Commodities",
  "idea": "Natural gas rallies follow oil rallies, the way silver follows gold.",
  "stated": 5,
  "investor": "",
  "engines": [
   "commodities",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "natgas is in the series list but there is no natural gas target to test the lag.",
  "needs": "a natural gas forward-return target (natgas_6m or natgas_12m)"
 },
 {
  "key": "g6_026",
  "theme": "Commodities",
  "idea": "War outbreaks lift gold (about +$200) and oil (toward $150) on a war premium, but over the last decade the jump faded within about one to two weeks. Do not chase it; consider trimming into it.",
  "stated": 7,
  "investor": "",
  "engines": [
   "sell-rules",
   "commodities",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "A one-to-two-week fade cannot be seen in monthly data and needs event dates.",
  "needs": "daily gold and oil prices plus a dated list of war outbreaks"
 },
 {
  "key": "g6_039",
  "theme": "Commodities",
  "idea": "A falling dollar makes silver beat gold; a rising dollar makes gold beat silver.",
  "stated": 4,
  "investor": "",
  "engines": [
   "commodities",
   "dollar-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "No silver or silver/gold target to test against.",
  "needs": "a silver-versus-gold forward target (silver/gold ratio change ahead)"
 },
 {
  "key": "g6_043",
  "theme": "Commodities",
  "idea": "Gold bubble check: in 1980 gold reached about 20% of world GDP (about twice US stock market value) and took 28 years to recover; he flagged roughly $3,000 as where gold would again be about 20% of the world economy. Other long recoveries: Dow 1929 about 25-29 years, Nikkei 1989 about 34 years.",
  "stated": 6,
  "investor": "",
  "engines": [
   "commodities",
   "decision-desk",
   "sell-rules"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Gold's total value and world GDP are not in the vocabulary.",
  "needs": "above-ground gold stock and world GDP in dollars (gold market cap / world GDP)"
 },
 {
  "key": "g6_044",
  "theme": "Commodities",
  "idea": "The stock-gold relationship shifts by era: in the 1970s stocks lost about 75% in real terms while gold went $35 to $800; in the 1980s-90s stocks won and gold fell (Buffett's case: no carry, $850 to $300 from 1980 to 2003, -30% in late 2008); since 2007 they have often moved together. Hold some of both; gold is insurance, safe but painful.",
  "stated": 2,
  "investor": "Warren Buffett",
  "engines": [
   "buy-check",
   "commodities",
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Diversification principle, not a timing signal.",
  "needs": ""
 },
 {
  "key": "g6_048",
  "theme": "Commodities",
  "idea": "Gold demand rises on fear; spikes in local gold premiums, gold ETF inflows or gold futures open interest signal panic and a coming big drop in stocks and crypto, while discounts and outflows signal comfort and a coming bull run.",
  "stated": 2,
  "investor": "",
  "engines": [
   "alarm-board",
   "commodities",
   "smart-money"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "None of these flows are in the vocabulary.",
  "needs": "GLD/IAU shares outstanding, gold futures open interest, local gold premiums (India/China)"
 },
 {
  "key": "g6_051",
  "theme": "Commodities",
  "idea": "Fiat money loses value over time while gold, oil and other natural resources gain; younger generations treat crypto as their precious metal and debasement hedge. Favour hard assets over cash over long horizons.",
  "stated": 3,
  "investor": "",
  "engines": [
   "buy-check",
   "commodities",
   "crypto"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Long-horizon allocation principle.",
  "needs": ""
 },
 {
  "key": "g6_064",
  "theme": "Crypto",
  "idea": "Bitcoin's gains cluster from about 6 months before to 18 months after each halving: the bull starts about 6 months after, the all-time-high break comes then and lasts about a year, and cycle tops have come 40-80 weeks (about 335-487 days) after the halving, with altcoins strongest in that window. Take profits by the time window, not price targets.",
  "stated": 20,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto",
   "sell-rules",
   "decision-desk"
  ],
  "placement": "checklist",
  "same_as": "halving",
  "reason": "The vocabulary has no calendar or halving-date series; the existing halving rule covers the year after. Kept on the sell rules as a time-window profit-taking rule.",
  "needs": "a halving calendar series (2012-11, 2016-07, 2020-05, 2024-04) to mark the 335-487 day window"
 },
 {
  "key": "g6_069",
  "theme": "Crypto",
  "idea": "Crypto bull checklist: S&P 500 at all-time highs; bitcoin monthly RSI above 70 starts the strongest phase; rising open interest leads to liquidation dumps; a worldwide Google Trends peak means retail is all in and marks the top; monthly MACD histogram shade changes show momentum shifts; high-momentum assets fall fast once they roll over.",
  "stated": 2,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules",
   "crypto",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-asset technical and sentiment checks; RSI and the rest are not in the test language.",
  "needs": "monthly RSI and MACD on bitcoin, open interest, Google Trends"
 },
 {
  "key": "g6_070",
  "theme": "Crypto",
  "idea": "Bitcoin trend rules: consolidating above its daily 50 EMA has started bull runs and below it brings capitulation candles; in bull runs it tracks its 9-week moving average and a weekly close below it has ended the bull market.",
  "stated": 2,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules",
   "crypto",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Daily and weekly moving averages cannot be built from monthly data.",
  "needs": "daily and weekly bitcoin closes"
 },
 {
  "key": "g6_100",
  "theme": "Crypto",
  "idea": "On monthly line-break charts of BTC and ETH, price-volume trend, Bull Bear Power, an Ease of Movement drop, Bollinger Band Width and Chaikin Money Flow flag tops; money flow index and band width flag tops and bottoms; a huge green monthly volume bar marks the start of a bull market.",
  "stated": 7,
  "investor": "",
  "engines": [
   "crypto",
   "chart",
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Chart indicators per asset; not in the test language.",
  "needs": "bitcoin and ether volume with these indicators"
 },
 {
  "key": "g6_102",
  "theme": "Crypto",
  "idea": "Meme coin sell checklist: they pump only in liquid crypto bulls and usually last one hype cycle. Sell the whole bag when several show: Google Trends and DEX/Uniswap volume at peaks, 24-hour volume above market cap, lower highs on higher timeframes, holder count falling or slowing, whales selling, funding flipping from negative to positive.",
  "stated": 9,
  "investor": "",
  "engines": [
   "sell-rules",
   "crypto"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-coin sell rules.",
  "needs": ""
 },
 {
  "key": "g6_103",
  "theme": "Crypto",
  "idea": "A growing number of holders is the key to making or breaking any crypto; rising holder or active addresses support price.",
  "stated": 1,
  "investor": "",
  "engines": [
   "buy-check",
   "crypto"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-coin buy condition.",
  "needs": ""
 },
 {
  "key": "g6_106",
  "theme": "Crypto",
  "idea": "Crypto exit rules: the cycle top comes when TOTAL3 market cap reaches bitcoin's (1:1); use monthly Fibonacci extensions for profit-taking; altcoins make their biggest run during bitcoin's blow-off second high (double top), after which everything dumps for years, so take profits there.",
  "stated": 4,
  "investor": "",
  "engines": [
   "sell-rules",
   "crypto"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Sell rules on crypto charts.",
  "needs": "TOTAL3 and bitcoin market cap"
 },
 {
  "key": "g6_107",
  "theme": "Crypto",
  "idea": "For altcoins, bitcoin decides: they follow bitcoin whatever their own charts say, so bitcoin analysis comes first.",
  "stated": 2,
  "investor": "",
  "engines": [
   "crypto",
   "decision-desk"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "Ordering principle for the crypto page.",
  "needs": ""
 },
 {
  "key": "g6_121",
  "theme": "Crypto",
  "idea": "Hugh Hendry: for large portfolios, seek the most volatile trending asset class in the world and own plenty of it, which is still bitcoin.",
  "stated": 2,
  "investor": "Hugh Hendry",
  "engines": [
   "buy-check",
   "crypto"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Sizing principle.",
  "needs": ""
 },
 {
  "key": "g6_122",
  "theme": "Crypto",
  "idea": "Sideways is the most likely direction at any moment: after big moves prices consolidate before continuing, and most gains come in short bursts (bitcoin 12k to 65k in about 25 weeks; 2017 ran about 32 weeks after breaking its high, then years sideways).",
  "stated": 4,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules",
   "crypto"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Patience principle.",
  "needs": ""
 },
 {
  "key": "g7_001",
  "theme": "Tops and bottoms",
  "idea": "Capitulation volume bar: a down bar (monthly for the S&P 500, daily for a stock) whose volume is larger than every bar in the lookback (12 months on monthly, about 250 days on daily), or above 2x the 50-day average on a big down day after a decline, marks a selling climax and a bottom nearby. A record-volume up month after a fall marks strong buying and the start of a big advance.",
  "stated": 13,
  "investor": "",
  "engines": [
   "bottom",
   "buy-check",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "volume is not in the series list; belongs on the bottom desk and the buy checklist as a chart condition",
  "needs": "S&P 500 and per-stock volume (monthly and daily); the test language has no volume series"
 },
 {
  "key": "g7_015",
  "theme": "Tops and bottoms",
  "idea": "OTC securities are illiquid and a good liquidity barometer: a wave of weekly new lows in OTC names shows capitulation near a bottom.",
  "stated": 2,
  "investor": "",
  "engines": [
   "bottom",
   "plumbing",
   "canary"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "no OTC breadth series in the vocabulary",
  "needs": "count of OTC new weekly lows"
 },
 {
  "key": "g7_016",
  "theme": "Tops and bottoms",
  "idea": "Favor assets sitting near a bottom with limited downside (e.g. 50%+ below the all-time high and basing), not assets that already rallied hard or crowded trades; a hard dump in gold, bitcoin or stocks is the time to accumulate. Danger peaks when markets feel calm; opportunity peaks when they feel most dangerous.",
  "stated": 5,
  "investor": "",
  "engines": [
   "buy-check",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-asset condition; the buy-check screener already ranks assets far below their high",
  "needs": ""
 },
 {
  "key": "g7_019",
  "theme": "Tops and bottoms",
  "idea": "Crypto bottoms when major bad news (bank failures, hacks) no longer moves the price much (e.g. under a 10% reaction).",
  "stated": 1,
  "investor": "",
  "engines": [
   "crypto",
   "bottom"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "needs a news-event feed",
  "needs": "news event list"
 },
 {
  "key": "g7_020",
  "theme": "Tops and bottoms",
  "idea": "Selling climax by effort vs result: after a downtrend, volume 2-3x average while net downside per bar shrinks and the climax bar closes in the upper part of its range; preliminary support (volume up, decline pauses) often comes first. It marks the end of the decline (phase A), not an entry.",
  "stated": 2,
  "investor": "Richard Wyckoff",
  "engines": [
   "bottom",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart volume pattern",
  "needs": "daily volume and bar ranges"
 },
 {
  "key": "g7_021",
  "theme": "Tops and bottoms",
  "idea": "Five-proof bottom checklist before committing capital, all in sequence: (1) stopping action / selling climax, (2) absorption in a range, (3) shakeout / spring, (4) sign of strength, (5) last point of support.",
  "stated": 2,
  "investor": "Richard Wyckoff",
  "engines": [
   "bottom",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart sequence",
  "needs": ""
 },
 {
  "key": "g7_022",
  "theme": "Tops and bottoms",
  "idea": "Secondary-test entry: after a selling climax and automatic rally, buy only when price returns toward the climax low on clearly lower volume and narrower bars, then trades above the high of the quiet test bar; stop just under the test low.",
  "stated": 2,
  "investor": "Richard Wyckoff",
  "engines": [
   "bottom",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart entry trigger",
  "needs": "daily volume and bar ranges"
 },
 {
  "key": "g7_023",
  "theme": "Tops and bottoms",
  "idea": "Failed retest: if volume rises as price returns to the climax low and the low breaks on a volume jump, the bottom attempt has failed and the downtrend continues; stand aside.",
  "stated": 1,
  "investor": "Richard Wyckoff",
  "engines": [
   "bottom",
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart invalidation",
  "needs": "daily volume"
 },
 {
  "key": "g7_024",
  "theme": "Tops and bottoms",
  "idea": "Multiple tests of a low are fine when each comes on progressively lower volume; a test that holds above the climax low (higher low) on light volume shows exceptional strength and usually a fast markup.",
  "stated": 1,
  "investor": "Richard Wyckoff",
  "engines": [
   "bottom",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart pattern",
  "needs": "daily volume"
 },
 {
  "key": "g7_025",
  "theme": "Tops and bottoms",
  "idea": "Inside an accumulation range each decline toward support should come on smaller volume and narrower bars; that pairing is the main evidence supply is drying up and markup is near.",
  "stated": 1,
  "investor": "Richard Wyckoff",
  "engines": [
   "bottom",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart pattern",
  "needs": "daily volume and bar ranges"
 },
 {
  "key": "g7_026",
  "theme": "Tops and bottoms",
  "idea": "Spring / shakeout: a quick break below obvious range support with no follow-through, then within a few bars a close back inside the range on wider up bars and higher volume, is the final proof supply is gone; a spring right after a quiet coil often starts the most explosive move.",
  "stated": 2,
  "investor": "Richard Wyckoff",
  "engines": [
   "bottom",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart trigger",
  "needs": "daily volume and bar ranges"
 },
 {
  "key": "g7_027",
  "theme": "Tops and bottoms",
  "idea": "Sign of strength: a close above range resistance on wide bars closing near their highs with volume clearly above the range average shows big buyers in control; start of markup.",
  "stated": 2,
  "investor": "Richard Wyckoff",
  "engines": [
   "bottom",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart trigger",
  "needs": "daily volume"
 },
 {
  "key": "g7_028",
  "theme": "Tops and bottoms",
  "idea": "Best entry is the last point of support: after the sign-of-strength breakout, buy the pullback to the old range top when it comes on narrow bars and volume well below breakout volume and the level holds; do not chase the breakout.",
  "stated": 1,
  "investor": "Richard Wyckoff",
  "engines": [
   "bottom",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart entry",
  "needs": "daily volume"
 },
 {
  "key": "g7_029",
  "theme": "Tops and bottoms",
  "idea": "Springboard / hinge: after a months-long range with a prior climax and rising reaction lows, the narrowest daily range and lowest volume of the whole range (lowest 10% of its days) means supply is gone and a big breakout is near. Without a prior climax it is only a pause. Enter part in the quiet, add on expansion up; stop under the hinge's higher low.",
  "stated": 4,
  "investor": "Richard Wyckoff",
  "engines": [
   "bottom",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart pattern",
  "needs": "daily volume and bar ranges"
 },
 {
  "key": "g7_030",
  "theme": "Tops and bottoms",
  "idea": "Work top-down: market regime, then the strongest industry ETFs, then the strongest stocks in them. A stock or industry ETF that holds above its 50/100/200-day averages with a rising ratio to SPY while SPY is below its short averages is under accumulation and tends to lead the next up-leg.",
  "stated": 3,
  "investor": "Richard Wyckoff",
  "engines": [
   "buy-check",
   "leaders",
   "bottom",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock relative-strength condition; fits leaders/strength and the buy checklist",
  "needs": ""
 },
 {
  "key": "g7_031",
  "theme": "Trend",
  "idea": "buy stocks and ETFs only at tested support, at or below the 200-day average after a long base or reset (weekly/monthly cycle stage: base or newly confirmed uptrend), never at or near an all-time high or far above the 200-day, because what takes off far above it reverts and crashes as hard as it rose. Each stage lasts years.",
  "stated": 15,
  "investor": "",
  "engines": [
   "buy-check",
   "bottom",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-asset condition; note it conflicts with the Livermore new-high breakout rule (g7 breakout item)",
  "needs": ""
 },
 {
  "key": "g7_032",
  "theme": "Tops and bottoms",
  "idea": "Wyckoff buying climax (sell signal): in a mature uptrend, after a change of character (labored progress, overlapping bars) and preliminary supply, a new high on record or 2-3x average volume with a wide bar closing in its lower half amid great news marks a top forming.",
  "stated": 1,
  "investor": "Richard Wyckoff",
  "engines": [
   "sell-rules",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart sell condition",
  "needs": "daily volume and bar ranges"
 },
 {
  "key": "g7_033",
  "theme": "Tops and bottoms",
  "idea": "Wyckoff distribution exits: an upthrust above range resistance that closes back inside is a bull trap; sell on a break of range support on a wide bar with rising volume (or a lower low after an upthrust); a weak low-volume rally back to broken support is a second, safer exit; stop above the upthrust high. Reaccumulation instead shows pullbacks on falling volume and springs.",
  "stated": 1,
  "investor": "Richard Wyckoff",
  "engines": [
   "sell-rules",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart sell condition",
  "needs": "daily volume"
 },
 {
  "key": "g7_034",
  "theme": "Tops and bottoms",
  "idea": "Seven tests for a rally inside a possible distribution range: progress vs effort per wave, volume vs earlier waves, location in the range, gains held above the boundary, depth/speed of the next reaction, follow-through, and the best bullish counter-case. Mostly bearish = exit with a clear invalidation; mixed = stay neutral.",
  "stated": 8,
  "investor": "Richard Wyckoff",
  "engines": [
   "sell-rules",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart judgement checklist",
  "needs": ""
 },
 {
  "key": "g7_040",
  "theme": "Tops and bottoms",
  "idea": "A top in the German Bund priced in yen (Bund futures x EUR/JPY) has come before every crypto and stock market top.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "canary",
   "bond-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "the futures price is not in the series list; a yield-based proxy would be a different signal",
  "needs": "Bund futures price (only the yield is in the vocabulary)"
 },
 {
  "key": "g7_043",
  "theme": "Tops and bottoms",
  "idea": "Market tops show rich valuations, retail speculation, record debt issuance and mega IPOs, and insider selling; when the most profitable firms keep the assets they fund off their balance sheets, they doubt the returns.",
  "stated": 3,
  "investor": "",
  "engines": [
   "alarm-board",
   "canary"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "no issuance or IPO series in the vocabulary",
  "needs": "IPO volume, corporate bond issuance, aggregate insider selling, valuation"
 },
 {
  "key": "g7_044",
  "theme": "Tops and bottoms",
  "idea": "Livermore top playbook: a bull market dies before prices broadly break; warnings are leaders that pull back and fail to recover while laggards still rise, heavy volume with little progress (churning) and universal bullishness. Probe the short side small; confirm when the first rally after the break fails.",
  "stated": 1,
  "investor": "Jesse Livermore",
  "engines": [
   "sell-rules",
   "leaders",
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "needs per-leader data and volume",
  "needs": "leader list and index volume"
 },
 {
  "key": "g7_050",
  "theme": "Trend",
  "idea": "Breakout entry: after weeks or months in a tight range just under prior highs, buy a wide bar (about 2x ATR) that breaks the range top and closes in its top 20% on above-average volume, ideally on the weekly close and after a retest of the broken level as support; a break above all prior history is blue sky with no overhead supply. Livermore: buy what is going up, add in thirds only as it confirms, never average down. Conflicts with his 'never buy near the all-time high' rule.",
  "stated": 5,
  "investor": "Jesse Livermore",
  "engines": [
   "buy-check",
   "chart",
   "leaders",
   "crypto"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart entry condition",
  "needs": "daily/weekly volume and ATR"
 },
 {
  "key": "g7_052",
  "theme": "Trend",
  "idea": "Trend definition per stock: uptrend = higher highs and higher lows, upside breaks of consolidations, large bullish candles, rising trendline and price cleanly above the 20/50-day averages (5/10 EMA short trend, 20 EMA dynamic support, 50 EMA long-term support, 100 EMA first hurdle, 200 EMA last line of defense); flat average through price = range. Only buy what is going up; pros also trade a set % stretch from the 20-50 day average or the return to the middle Bollinger band.",
  "stated": 23,
  "investor": "",
  "engines": [
   "buy-check",
   "chart",
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock chart condition (daily averages)",
  "needs": ""
 },
 {
  "key": "g7_055",
  "theme": "Trend",
  "idea": "Equities do not mean-revert like bonds: winners keep winning and losers disappear; a cap-weighted index automatically grows winners' weight and drops losers, renews membership and grows with nominal earnings, so it survives destruction that ruins concentrated stock pickers. Favor the index and leaders over cheap laggards.",
  "stated": 72,
  "investor": "",
  "engines": [
   "pick-models",
   "leaders",
   "buy-check"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "claim about stock selection; needs constituent data",
  "needs": "constituent-level returns"
 },
 {
  "key": "g7_056",
  "theme": "Breadth",
  "idea": "Separate assets to buy and hold (S&P 500, gold, bitcoin) from assets to trade in and out of along multi-year trends (energy and oil producers, EM, Taiwan EWT); knowing which is which avoids 40-50% losses.",
  "stated": 2,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules",
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "portfolio discipline",
  "needs": ""
 },
 {
  "key": "g7_064",
  "theme": "Breadth",
  "idea": "Confirm a stock's turn with its sector's total-return index: buy only after the sector index has turned up from a low, sell when it turns down (oil service total return for Exxon and Chevron, PHLX housing total return for broad bottoms, Nasdaq internet total return for growth-ETF tops and bottoms).",
  "stated": 15,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock condition tied to its sector index",
  "needs": "sector total-return indexes (OSX TR, XHGX, NETX)"
 },
 {
  "key": "g7_071",
  "theme": "Breadth",
  "idea": "AI capex is the master swing factor: about $700bn of 2026 hyperscaler capex against under ~$35bn of pure AI revenue plus circular chip-lab-cloud financing; if monetization disappoints the bust runs semis -> power/utilities and electrical industrials -> copper/materials -> credit.",
  "stated": 17,
  "investor": "",
  "engines": [
   "alarm-board",
   "earnings-growth",
   "canary",
   "credit-desk"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "no capex or AI revenue series",
  "needs": "hyperscaler capex, AI revenue, neo-cloud credit spreads"
 },
 {
  "key": "g7_072",
  "theme": "Breadth",
  "idea": "Highest conviction is where a cyclical upswing overlaps a secular tailwind (2026: power, electrical industrials, copper, semis; also defense, GLP-1); avoid secular losers (brick-and-mortar retail, office real estate, seat-based software exposed to AI).",
  "stated": 14,
  "investor": "",
  "engines": [
   "buy-check",
   "leaders",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-sector judgement",
  "needs": ""
 },
 {
  "key": "g7_073",
  "theme": "Breadth",
  "idea": "Before buying any stock check its industry ETF: you want a booming industry still at or below its 200-day average; unless the stock is a booming stock in a booming industry, own the industry ETF instead.",
  "stated": 2,
  "investor": "",
  "engines": [
   "buy-check",
   "leaders"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock condition",
  "needs": ""
 },
 {
  "key": "g7_075",
  "theme": "Breadth",
  "idea": "Within a sector that starts rallying, buy the laggards that have not yet joined the move (conflicts with buying leaders).",
  "stated": 1,
  "investor": "",
  "engines": [
   "buy-check",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock condition",
  "needs": ""
 },
 {
  "key": "g7_076",
  "theme": "Breadth",
  "idea": "Seasonality: September is historically the worst month for stocks and bitcoin, with an October bounce common but lows often in late November/early December; in midterm years since 2006, July-December health care (XLV) rose every time (~+8.5%), real estate fell every time, the S&P averaged ~+6%.",
  "stated": 6,
  "investor": "",
  "engines": [
   "brain-check",
   "chart"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "the language has no calendar function",
  "needs": "calendar month and election-year variables in the test language"
 },
 {
  "key": "g7_083",
  "theme": "Stocks",
  "idea": "Judge a company on liquidity, solvency, profitability and efficiency, profitability most of all: require positive EBITDA, current and quick ratios comfortably above 1, and low EV/sales, P/E and price to tangible book versus peers.",
  "stated": 8,
  "investor": "",
  "engines": [
   "buy-check",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-company fundamentals",
  "needs": ""
 },
 {
  "key": "g7_084",
  "theme": "Stocks",
  "idea": "China A-share delisting rule: a close under 1 yuan for 20 straight trading days (plus revenue/profit tests) triggers delisting; avoid weak Chinese stocks trading near 1 yuan.",
  "stated": 2,
  "investor": "",
  "engines": [
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock exclusion rule",
  "needs": ""
 },
 {
  "key": "g7_085",
  "theme": "Stocks",
  "idea": "Know a stock's type before buying (growth, value, blue chip, dividend, penny, cyclical, defensive; size): the riskiest are small caps, EM, tech and biotech, penny stocks, highly leveraged firms and economy-tied cyclicals (autos, housing, luxury); they need a bigger margin of safety or smaller size. A low share price does not mean cheap; shift toward defense with age.",
  "stated": 4,
  "investor": "",
  "engines": [
   "buy-check",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock risk tier and sizing",
  "needs": ""
 },
 {
  "key": "g7_086",
  "theme": "Stocks",
  "idea": "Red flags that make a stock a trap or a sell: free cash flow turning negative, operating cash flow collapsing (>50% y/y, UPS -83% in June 2025), costs rising while revenue falls, declining revenue, negative gross margin, heavy debt, constant dilution, reverse splits, going-concern warnings, promotional news without revenue, a dividend yield far above peers that the market does not trust, or a 90% drop while the business keeps worsening.",
  "stated": 3,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-company red flags",
  "needs": ""
 },
 {
  "key": "g7_088",
  "theme": "Stocks",
  "idea": "Druckenmiller: if all the news is great (earnings beat, strong news flow) and the stock still fails to rise or falls, get out.",
  "stated": 2,
  "investor": "Stanley Druckenmiller",
  "engines": [
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock sell rule; needs earnings-event reaction data",
  "needs": ""
 },
 {
  "key": "g7_089",
  "theme": "Stocks",
  "idea": "Quality filter (Lynch, Buffett): pricing power (raises prices every year, keeps customers, stable or rising gross margin) and earnings yield well above the risk-free rate (12% earnings with bonds at 3% justifies a premium).",
  "stated": 2,
  "investor": "Peter Lynch, Warren Buffett",
  "engines": [
   "buy-check",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-company fundamentals",
  "needs": ""
 },
 {
  "key": "g7_091",
  "theme": "Stocks",
  "idea": "Share count direction matters: heavy new share issuance or a rising share count means management thinks the stock is expensive (avoid/sell); steady aggressive buybacks and a falling share count support the stock (Buffett and Apple).",
  "stated": 2,
  "investor": "Warren Buffett",
  "engines": [
   "buy-check",
   "sell-rules",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-company condition (share flows desk)",
  "needs": ""
 },
 {
  "key": "g7_092",
  "theme": "Stocks",
  "idea": "Short-squeeze spikes rest on forced covering, not fundamentals, and usually give back their gains: do not chase them; sell into them.",
  "stated": 1,
  "investor": "",
  "engines": [
   "sell-rules",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock condition",
  "needs": ""
 },
 {
  "key": "g7_093",
  "theme": "Trend",
  "idea": "Use three disciplines in order: macro sets the direction (policy; front-run slow policymakers), fundamentals say whether a stock can keep up, technicals only time entries, exits and stops over days to a week. Indicators are noise filters that work in quiet markets and fail around policy shocks; weight several by confidence rather than as binary signals.",
  "stated": 5,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules",
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "process principle",
  "needs": ""
 },
 {
  "key": "g7_094",
  "theme": "Stocks",
  "idea": "Quality ETFs with little leverage hold up better in crises and selloffs (QUAL falls less than SPY when the S&P drops 10%+).",
  "stated": 3,
  "investor": "",
  "engines": [
   "brain-check",
   "pick-models"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "no quality-factor series or relative target",
  "needs": "QUAL fund and a relative target (QUAL minus SPY)"
 },
 {
  "key": "g7_095",
  "theme": "Stocks",
  "idea": "Small-cap deep-value scoring: cheap means business value far above market value (use EV). Score 0-10 each on revenue growth, valuation, balance sheet, cash runway, gross margin, dilution, catalyst, insider ownership, chart and sector tailwind; above 75/100 research, below 50 too risky. Ideal: market cap under $500M, revenue +20%, P/S under 2, price/FCF under 10, improving margins, 12-24 months runway (cash / quarterly burn), manageable debt, high insider ownership, catalyst in 3-12 months, chart turning up; short interest above 20% only with improving fundamentals.",
  "stated": 1,
  "investor": "",
  "engines": [
   "pick-models",
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-company scoring model",
  "needs": ""
 },
 {
  "key": "g7_096",
  "theme": "Stocks",
  "idea": "Buffett: valuation hinges on future interest rates. Only pick a single stock if it is a mega cap down at least 50% from its high, below its 200- or 250-day average, with a moat that controls its industry and a multiple grossly below the peers that depend on it (TSM in 2024); otherwise ask whether its return beats the S&P 500 for the risk - usually not.",
  "stated": 2,
  "investor": "Warren Buffett",
  "engines": [
   "buy-check",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-stock condition",
  "needs": ""
 },
 {
  "key": "g7_104",
  "theme": "Trend",
  "idea": "Three timeframes must agree before entering: higher frame for the big trend, middle for the medium trend, lower for the entry (weekly/daily/intraday for swing trades; daily/4h/intraday for day trades).",
  "stated": 9,
  "investor": "",
  "engines": [
   "buy-check",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart condition",
  "needs": ""
 },
 {
  "key": "g7_106",
  "theme": "Trend",
  "idea": "Take profits in crypto at monthly auto Fibonacci extension levels.",
  "stated": 2,
  "investor": "",
  "engines": [
   "sell-rules",
   "crypto",
   "chart"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "per-chart sell rule",
  "needs": ""
 },
 {
  "key": "g8_002",
  "theme": "Rates",
  "idea": "Bonds and cash are held for downside protection and income (coupon, roll and carry), judged on total return, not for capital gains.",
  "stated": 3,
  "investor": "",
  "engines": [
   "decision-desk",
   "bond-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Portfolio-role principle, not a market condition.",
  "needs": ""
 },
 {
  "key": "g8_003",
  "theme": "Discipline",
  "idea": "Short-term US Treasuries are the only truly safe asset (not gold, bitcoin or foreign bonds): Warren Buffett buys 3- and 6-month bills every week and loads up in crises; park safe money in bills or a T-bill / floating-rate Treasury fund (worst drawdown near 1%). Cash is a position and the best asset in deflation.",
  "stated": 10,
  "investor": "Warren Buffett",
  "engines": [
   "decision-desk",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Where to park cash; no market condition to test.",
  "needs": ""
 },
 {
  "key": "g8_004",
  "theme": "Discipline",
  "idea": "Compounding comes from avoiding big drawdowns: keep a cash / T-bill reserve earning a yield while waiting, because big corrections come about once a decade or more often and cash is what lets you buy them.",
  "stated": 8,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules",
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Allocation principle; the drawdown frequency is a general fact.",
  "needs": ""
 },
 {
  "key": "g8_005",
  "theme": "Discipline",
  "idea": "Survival before returns (Warren Buffett: don't lose money; George Soros: protect principal): size so a 30-50% drawdown never forces a sale, keep 5-20% cash, little or no leverage, avoid illiquid assets you may need, cut small losses early, don't love positions, don't overtrade, avoid crowded trades with lopsided downside, never risk permanent loss on one bet. Risk assets thrive when liquidity is abundant and suffer when it tightens.",
  "stated": 24,
  "investor": "Warren Buffett; George Soros",
  "engines": [
   "buy-check",
   "sell-rules",
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Discipline rules for every position.",
  "needs": ""
 },
 {
  "key": "g8_006",
  "theme": "Discipline",
  "idea": "Losses outweigh gains (-10% needs +11%, -50% needs +100%) and most index gains come from 10-20% of stocks: assume any pick can go to zero, own only what you could hold for years, ride the rare winner, use puts as fire insurance; volatility is not risk, the most you can lose is.",
  "stated": 3,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Risk-arithmetic principle.",
  "needs": ""
 },
 {
  "key": "g8_008",
  "theme": "Stocks",
  "idea": "Index beats stock picking (Hendrik Bessembinder): of ~29,750 US stocks since 1926 only ~4% created all net wealth, the median stock lost money and most lagged T-bills; the most common 10-year buy-and-hold result was a total loss and ~85% of S&P names eventually roll over. In a broad macro boom own the S&P 500 rather than single names, since one bad report can sink a stock.",
  "stated": 36,
  "investor": "Hendrik Bessembinder",
  "engines": [
   "buy-check",
   "pick-models",
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Cross-section of stock lifetimes; needs a stock-level database, not a monthly macro rule.",
  "needs": ""
 },
 {
  "key": "g8_009",
  "theme": "Discipline",
  "idea": "Position cap: no single stock above 5% of the portfolio (5-10% is already very large even for professionals; never 20-25% in one name); keep the core (~90%) in the S&P 500 and short Treasuries. Only a small or wiped-out portfolio justifies concentration, and only in a moat / bottleneck / backlog name in a booming industry; once wealthy, play defense.",
  "stated": 6,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-portfolio sizing rule (cap 5%, hard limit 10%).",
  "needs": ""
 },
 {
  "key": "g8_010",
  "theme": "Discipline",
  "idea": "Concentration builds wealth, diversification keeps it: once you have made money, do not stay concentrated in the winner; spread it across bills, gold, equities, energy, high dividends and income property.",
  "stated": 3,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Sizing principle.",
  "needs": ""
 },
 {
  "key": "g8_011",
  "theme": "Discipline",
  "idea": "Few high-conviction bets, sized up when right: George Soros says what matters is having the maximum position when you are right; Jesse Livermore, Soros and Paul Tudor Jones made most of their money from a few positions a year, waiting idle for the best setups, then committing, and exiting speculative trades when the trend stops acting right (still inside the position cap).",
  "stated": 3,
  "investor": "George Soros; Jesse Livermore; Paul Tudor Jones",
  "engines": [
   "buy-check",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Sizing principle.",
  "needs": ""
 },
 {
  "key": "g8_012",
  "theme": "Stocks",
  "idea": "Warren Buffett: judge a holding by what the business will do, not by its price moves, and keep ideas few and simple enough to explain in a short paragraph.",
  "stated": 2,
  "investor": "Warren Buffett",
  "engines": [
   "buy-check"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Selection discipline.",
  "needs": ""
 },
 {
  "key": "g8_013",
  "theme": "Discipline",
  "idea": "Brent Johnson: hold enough T-bills and gold to be a distressed buyer, never a distressed seller; protection comes from bills, gold and puts. Sample mixes: ~10% gold, 30% bills, 15% income real estate, 40% dividend blue chips; or 20% gold, 20% real estate, 10% short Treasuries, 30% equities, 10% crypto / speculation.",
  "stated": 15,
  "investor": "Brent Johnson",
  "engines": [
   "decision-desk",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Allocation template; would need a portfolio backtest with real estate data.",
  "needs": ""
 },
 {
  "key": "g8_014",
  "theme": "Discipline",
  "idea": "Brent Johnson: do not try to be right about everything, be prepared for anything; a prepared portfolio is less risky and lets you think clearly when opportunity comes.",
  "stated": 2,
  "investor": "Brent Johnson",
  "engines": [
   "buy-check",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Mindset principle.",
  "needs": ""
 },
 {
  "key": "g8_015",
  "theme": "Discipline",
  "idea": "Diversify across assets that behave differently: Brent Johnson's equal 25% mix of gold/commodities, cash/bonds, real estate and stocks returned ~9% a year with 6 losing years in 50 (worst -12% in 2008). Gold and stocks moved opposite in the 1970s-90s but together since 2007, so the mix must be checked, not assumed.",
  "stated": 3,
  "investor": "Brent Johnson",
  "engines": [
   "decision-desk",
   "quant-tools"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "Portfolio-mix claim, not a monthly signal.",
  "needs": "a real estate total-return series and a portfolio backtest"
 },
 {
  "key": "g8_018",
  "theme": "Discipline",
  "idea": "Hugh Hendry's approach: core of Nasdaq 100 (QQQ), bitcoin and gold itself (futures or bullion, not miners); express bullish S&P views with long-dated at-the-money calls instead of leverage; insure against black swans with a fixed quarterly budget for 1-year TLT call LEAPS that usually expire worthless.",
  "stated": 5,
  "investor": "Hugh Hendry",
  "engines": [
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Allocation and hedging template.",
  "needs": ""
 },
 {
  "key": "g8_019",
  "theme": "Discipline",
  "idea": "Arthur Hayes-style allocation: about 20% Nasdaq, 20% bitcoin, small long-dated at-the-money TLT calls, long dollar against the yen and yuan.",
  "stated": 1,
  "investor": "Arthur Hayes",
  "engines": [
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Allocation template.",
  "needs": ""
 },
 {
  "key": "g8_020",
  "theme": "Discipline",
  "idea": "Keep the book balanced: always hold something that gains when the dollar rises and always keep some equity exposure (don't be greedy, but don't be out); since 2009 QE the dollar, US stocks and gold all rose together. He judges Europe structurally weak.",
  "stated": 2,
  "investor": "",
  "engines": [
   "decision-desk",
   "dollar-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Allocation principle.",
  "needs": ""
 },
 {
  "key": "g8_021",
  "theme": "Discipline",
  "idea": "Real estate is for tax advantages and wealth preservation, not accumulation; stocks are for beating inflation, at roughly 10% a year at most over time.",
  "stated": 2,
  "investor": "",
  "engines": [
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Role of each asset class.",
  "needs": ""
 },
 {
  "key": "g8_022",
  "theme": "Stocks",
  "idea": "For long holding prefer VOO to SPY: lower fee (0.03% vs 0.09%), lower tax drag and slightly better total return.",
  "stated": 4,
  "investor": "",
  "engines": [
   "watchlist"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Fund choice, not a signal.",
  "needs": ""
 },
 {
  "key": "g8_026",
  "theme": "Discipline",
  "idea": "Wealth comes from holding the right investments over time, not activity: aim to grow over one to three years, take at least a 12-month (ideally 2-year) view and position for how the economy and markets will look then.",
  "stated": 4,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Horizon principle.",
  "needs": ""
 },
 {
  "key": "g8_027",
  "theme": "Discipline",
  "idea": "Markets never move in a straight line; staying convinced when a big position goes against you is very hard, so expect the swings and size so you can hold through them.",
  "stated": 2,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Sizing psychology.",
  "needs": ""
 },
 {
  "key": "g8_028",
  "theme": "Discipline",
  "idea": "The economy and the market often diverge: strong economies don't always mean strong markets and vice versa, so the economic outlook is not the market outlook.",
  "stated": 3,
  "investor": "",
  "engines": [
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "General caution; the lead/lag part is tested in the 'markets lead the economy' item.",
  "needs": ""
 },
 {
  "key": "g8_031",
  "theme": "Crypto",
  "idea": "Most gains come in short bursts: bitcoin makes nearly all its yearly gain in about 10 days (missing them turns it into a ~25% yearly loser) and markets mostly drift sideways in between; crypto pumps fast, dumps fast, then coils for years. Hold through the cycle rather than trading in and out.",
  "stated": 3,
  "investor": "",
  "engines": [
   "crypto",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Claim is about daily return concentration; monthly series cannot test it.",
  "needs": "daily returns to count best days"
 },
 {
  "key": "g8_034",
  "theme": "Discipline",
  "idea": "What the wise do early the crowd does late (Warren Buffett): when latecomers and the last holdouts pile in to chase a rally, the move is near its end; buy early, never chase late.",
  "stated": 8,
  "investor": "Warren Buffett",
  "engines": [
   "sell-rules",
   "smart-money"
  ],
  "placement": "checklist",
  "same_as": "margin_surge",
  "reason": "Market-level version is the existing margin_surge rule; per-asset crowding needs positioning data.",
  "needs": ""
 },
 {
  "key": "g8_035",
  "theme": "Discipline",
  "idea": "Nothing changes sentiment like price: markets trade expectations and emotion, paying ~28x earnings in bulls and shunning 8x in bears; in bull markets investors pay a premium on promises, in bear markets a discount to reality. Long cycles pull like a rip current and no bull or bear lasts forever.",
  "stated": 7,
  "investor": "",
  "engines": [
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Valuation-swing claim; no P/E series in the vocabulary.",
  "needs": "a long monthly S&P 500 P/E series"
 },
 {
  "key": "g8_036",
  "theme": "Discipline",
  "idea": "Trees don't grow to the sky: rebalance, take profits in what is running hard and rotate; late in a bull market take profits and rest in bonds collecting yield. A bear market is measured in time more than price.",
  "stated": 5,
  "investor": "",
  "engines": [
   "sell-rules",
   "decision-desk"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "'Late in a bull' is not defined in his notes; sell discipline.",
  "needs": ""
 },
 {
  "key": "g8_037",
  "theme": "Discipline",
  "idea": "Fear spreads instantly but confidence returns one person at a time (Warren Buffett): crashes are fast and recoveries slow.",
  "stated": 2,
  "investor": "Warren Buffett",
  "engines": [
   "bottom"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Shape-of-cycle observation.",
  "needs": ""
 },
 {
  "key": "g8_039",
  "theme": "Discipline",
  "idea": "George Soros buys into a forming bubble rather than fighting it; markets keep dancing until the music stops (Chuck Prince), so ride a bubble early and watch for the twilight stage.",
  "stated": 3,
  "investor": "George Soros; Chuck Prince",
  "engines": [
   "leaders",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Bubble stage is not defined in measurable terms.",
  "needs": ""
 },
 {
  "key": "g8_042",
  "theme": "Trend",
  "idea": "Parabolic moves run faster than expected and have much deeper pullbacks between legs than expected; extended prices can get more extended, and after a big pump or dump sideways is the most likely next move. Size and stops must allow for it; be very careful when sentiment and positioning are extreme.",
  "stated": 5,
  "investor": "",
  "engines": [
   "sell-rules",
   "crypto"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Per-asset path behaviour; no single market condition.",
  "needs": ""
 },
 {
  "key": "g8_043",
  "theme": "Crypto",
  "idea": "Momentum assets go up the staircase and down the elevator (Jeremy Siegel): a one-day reversal is rarely the final top and usually resumes higher; exit when the trend line breaks, and the real top often comes when holders vow never to sell.",
  "stated": 6,
  "investor": "Jeremy Siegel",
  "engines": [
   "sell-rules",
   "crypto"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-asset sell rule: exit on a trend-line break, not on a one-day reversal.",
  "needs": ""
 },
 {
  "key": "g8_044",
  "theme": "Crypto",
  "idea": "Meme coins are pure momentum and narrative trades: trade them only short-term when momentum, volume and mania pick up, never hold long term; most (except Dogecoin) live one hype cycle, so holding through a bear is not worth it.",
  "stated": 8,
  "investor": "",
  "engines": [
   "crypto",
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-coin rule.",
  "needs": ""
 },
 {
  "key": "g8_045",
  "theme": "Discipline",
  "idea": "Don't short the market or bet against America (Stanley Druckenmiller, ~30% a year for 30 years, unsure he ever made money shorting); don't try to pick tops. Bottom-picking is safer because time can recover it; a top needs everyone to have bought, a bottom everyone to have sold.",
  "stated": 3,
  "investor": "Stanley Druckenmiller",
  "engines": [
   "buy-check",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Positioning principle: step aside instead of shorting.",
  "needs": ""
 },
 {
  "key": "g8_046",
  "theme": "Volatility",
  "idea": "Volatility is your friend: own volatile assets that are uncorrelated with one another and buy low / sell high; the best asset rises a lot without wild daily swings.",
  "stated": 3,
  "investor": "",
  "engines": [
   "quant-tools",
   "pick-models"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Portfolio-construction principle.",
  "needs": ""
 },
 {
  "key": "g8_047",
  "theme": "Discipline",
  "idea": "Sit still with a well-based winner: take a view on holdings relative to the market, not on market direction; don't sell a quiet, low-volume coil after accumulation out of boredom (Richard Wyckoff). His TSM lesson: the gatekeeper lagged at a low multiple then broke out; selling it to chase a hot name was a mistake.",
  "stated": 4,
  "investor": "Richard Wyckoff",
  "engines": [
   "sell-rules",
   "bottom",
   "watchlist"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-stock sell discipline.",
  "needs": ""
 },
 {
  "key": "g8_051",
  "theme": "Discipline",
  "idea": "Sell rule (Jesse Livermore, Stanley Druckenmiller): sit with a winning trend instead of locking small gains, but sell when price action shifts, volume dries up and momentum weakens after a run; never go all in, keep cash, and follow written rules for entry, exit, size and loss.",
  "stated": 1,
  "investor": "Jesse Livermore; Stanley Druckenmiller",
  "engines": [
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-position sell rule.",
  "needs": ""
 },
 {
  "key": "g8_052",
  "theme": "Discipline",
  "idea": "Every new position carries a written exit before buying (a stop-loss, a valuation target or a macro trigger); cut small losses early instead of riding a collapse, and ignore your own cost basis when judging a position.",
  "stated": 1,
  "investor": "",
  "engines": [
   "buy-check",
   "sell-rules"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-position rule.",
  "needs": ""
 },
 {
  "key": "g8_053",
  "theme": "Discipline",
  "idea": "Only take a trade when the potential gain at least equals the risk (minimum 1:1 reward to risk).",
  "stated": 1,
  "investor": "",
  "engines": [
   "buy-check"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-trade rule.",
  "needs": ""
 },
 {
  "key": "g8_054",
  "theme": "Discipline",
  "idea": "Riskiest stock categories, sized smaller: small caps, EM stocks, tech and biotech, penny stocks, highly leveraged companies, and cyclicals tied to the economy (autos, housing, luxury).",
  "stated": 2,
  "investor": "",
  "engines": [
   "buy-check",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-stock category flag.",
  "needs": ""
 },
 {
  "key": "g8_055",
  "theme": "Stocks",
  "idea": "Growth stocks are bought already overvalued on future growth and can drop hard the moment growth slows, with no way to know if the slowdown is temporary: a high-multiple stock with decelerating revenue growth is a sell / avoid flag; that risk rarely beats holding the S&P 500.",
  "stated": 2,
  "investor": "",
  "engines": [
   "sell-rules",
   "earnings-growth",
   "pick-models"
  ],
  "placement": "checklist",
  "same_as": "",
  "reason": "Per-stock condition: high multiple plus revenue growth slowing.",
  "needs": ""
 },
 {
  "key": "g8_062",
  "theme": "Trend",
  "idea": "Technical indicators are noise filters: they work in quiet markets and fail around news and policy shocks; macro sets the direction and indicators only time entries and exits.",
  "stated": 1,
  "investor": "",
  "engines": [
   "decision-desk",
   "chart"
  ],
  "placement": "weighting",
  "same_as": "",
  "reason": "Design principle for combining signals.",
  "needs": ""
 },
 {
  "key": "g8_064",
  "theme": "Discipline",
  "idea": "Hedges vanish in credit crises: counterparties that owe you fail (Lehman as CDS seller), correlations go to one (even gold and Treasuries fell in 2008 forced selling), hedges turn illiquid, margin calls force early unwinds and VaR models understate tails; diversification helps least when needed, so plan for protection failing.",
  "stated": 35,
  "investor": "",
  "engines": [
   "alarm-board",
   "crisis-scorecard",
   "sell-rules"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Correlation-in-crisis claim needs daily cross-asset data.",
  "needs": "daily cross-asset correlation series"
 },
 {
  "key": "g8_065",
  "theme": "Discipline",
  "idea": "LTCM lesson: 'market-neutral' leveraged convergence trades (25-50x) are really long liquidity and short volatility; in a panic both legs lose, liquidity vanishes and a 3% spread move can wipe out 75% of capital.",
  "stated": 29,
  "investor": "",
  "engines": [
   "alarm-board",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Leverage lesson.",
  "needs": ""
 },
 {
  "key": "g8_066",
  "theme": "Discipline",
  "idea": "Passive investing raises correlation: steady retirement flows push indexes to repeated highs, but with everyone in the same stocks a shock triggers flash crashes and sharp rebounds.",
  "stated": 3,
  "investor": "",
  "engines": [
   "alarm-board"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Structural claim; no passive-share series.",
  "needs": "passive share of fund assets; daily crash counts"
 },
 {
  "key": "g8_067",
  "theme": "Discipline",
  "idea": "Rising leverage is the first warning of financial stress and a big dump follows; the deleveraging that cleans the system takes one to two years, hits every asset class and lifts only the dollar as collateral runs short.",
  "stated": 2,
  "investor": "",
  "engines": [
   "canary",
   "alarm-board",
   "brain-check"
  ],
  "placement": "risk_check",
  "same_as": "",
  "reason": "Only total NFCI is in the vocabulary; margin_surge covers margin debt but not this leverage gauge.",
  "needs": "Chicago Fed NFCI leverage subindex (NFCILEVERAGE)"
 },
 {
  "key": "g8_070",
  "theme": "Growth",
  "idea": "In real estate a coming foreclosure wave is a big opportunity, but keep powder dry: stretched owners are forced to sell and the price reset takes about 2-3 years, so don't buy too early.",
  "stated": 3,
  "investor": "",
  "engines": [
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "No foreclosure series or housing target.",
  "needs": "foreclosure filings and a home-price target"
 },
 {
  "key": "g8_071",
  "theme": "Discipline",
  "idea": "Options are far riskier than stock: use them mainly as insurance (protective puts on winners) or income (covered calls lower cost basis, with only opportunity risk). Naked selling has near-unlimited risk; never sell calls into a bull market or puts into a bear; beginners should buy, not sell.",
  "stated": 11,
  "investor": "",
  "engines": [
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Instrument rules.",
  "needs": ""
 },
 {
  "key": "g8_072",
  "theme": "Rates",
  "idea": "Covered calls for income: holding TLT and selling ~1-month at-the-money calls collects about 2-2.5% a month in premium while keeping Treasury safety, at the cost of capped upside; suits holders who expect little near-term gain.",
  "stated": 2,
  "investor": "",
  "engines": [
   "bond-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Income figure needs options data.",
  "needs": "option premium history"
 },
 {
  "key": "g8_073",
  "theme": "Discipline",
  "idea": "Brent Johnson: hedge with staggered put strikes below spot (e.g. on SLV) and take profit on each strike as it moves into the money, rather than one big strike.",
  "stated": 1,
  "investor": "Brent Johnson",
  "engines": [
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Hedge mechanics.",
  "needs": ""
 },
 {
  "key": "g8_074",
  "theme": "Discipline",
  "idea": "Anticipation moves markets more than the event (buy the rumour, sell the news): bitcoin rose ~96% from BlackRock's ETF filing (June 2023) to approval, then stalled.",
  "stated": 6,
  "investor": "",
  "engines": [
   "crypto",
   "sell-rules"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Event-study claim; needs a dated event list.",
  "needs": "event dates"
 },
 {
  "key": "g8_076",
  "theme": "Other",
  "idea": "Seasonality: big sell-offs cluster in the autumn (September is the worst month for stocks and bitcoin, crises cluster around September quarter-ends), the low usually lands late October to early December, and stocks then rally into the new year.",
  "stated": 7,
  "investor": "",
  "engines": [
   "brain-check",
   "decision-desk"
  ],
  "placement": "tested_rule",
  "same_as": "",
  "reason": "The rule language has no month-of-year function; test once one is added (Sep-Oct on, target spx_3m dir -1).",
  "needs": "a calendar-month flag in the rule language"
 },
 {
  "key": "g8_077",
  "theme": "Other",
  "idea": "Stocks almost always rally into US presidential elections; bitcoin halving years line up with election years and strong stock gains.",
  "stated": 2,
  "investor": "",
  "engines": [
   "brain-check",
   "crypto"
  ],
  "placement": "tested_rule",
  "same_as": "halving",
  "reason": "No election calendar in the rule language.",
  "needs": "a presidential-election-year flag"
 },
 {
  "key": "g8_078",
  "theme": "Trend",
  "idea": "A bullish stance going into the year-end holidays should be kept through them, and a bearish one likewise.",
  "stated": 1,
  "investor": "",
  "engines": [
   "decision-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Calendar rule; no month function.",
  "needs": "a calendar-month flag"
 },
 {
  "key": "g8_079",
  "theme": "Dollar",
  "idea": "When a country's currency is in serious trouble, hold stocks and gold rather than cash in that currency.",
  "stated": 1,
  "investor": "",
  "engines": [
   "global-markets",
   "dollar-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "No local-currency stock target.",
  "needs": "forward returns for local-currency stock indexes (e.g. Bovespa) as targets"
 },
 {
  "key": "g8_081",
  "theme": "Dollar",
  "idea": "Stick with major currencies: they are liquid and less likely to blow up in a crunch or crowded exit.",
  "stated": 1,
  "investor": "",
  "engines": [
   "dollar-desk"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Instrument choice.",
  "needs": ""
 },
 {
  "key": "g8_082",
  "theme": "Breadth",
  "idea": "Invest in the current hot theme (AI at the time of writing).",
  "stated": 1,
  "investor": "",
  "engines": [
   "leaders"
  ],
  "placement": "behavior",
  "same_as": "",
  "reason": "Theme-following principle; the leaders desk shows the theme.",
  "needs": ""
 }
]
