"""The facts: every QE and QT program of the Federal Reserve with its dates and sizes as the Fed published them, the limits on what could roll off,
and the days the Fed started. Checked Jan 2 2027 against the Fed's own timeline of balance sheet policies, the New York Fed's record of purchases and
its monthly amounts since 2018. A change after the last line is recognised from the data (qq_core.state), so the page does not wait for an edit here."""

# kind: QE = new money for long bonds; TW = long bonds for short ones, no new money; RES = short bills so that banks don't run out of cash, not meant to
# push yields down; QT = bonds roll off. In between: steady (what comes due is replaced).
PROGRAMS = [
    {"id": "qe1", "k": "QE", "n": "QE1", "said": "2008-11-25", "a": "2008-11-25", "b": "2010-03-31", "size": "$1.25T of mortgage bonds, $175B of agency debt, $300B of Treasuries",
     "t": "Announced with mortgage bonds in the financial crisis, widened to Treasuries on Mar 18, 2009.", "u": "https://www.newyorkfed.org/markets/programs-archive/large-scale-asset-purchases"},
    {"id": "qe2", "k": "QE", "n": "QE2", "said": "2010-11-03", "a": "2010-11-03", "b": "2011-06-30", "size": "$600B of longer Treasuries, about $75B a month",
     "t": "First hinted on Aug 10, 2010, when the Fed began replacing mortgage bonds with Treasuries.", "u": "https://www.federalreserve.gov/monetarypolicy/timeline-balance-sheet-policies.htm"},
    {"id": "tw", "k": "TW", "n": "Operation Twist", "said": "2011-09-21", "a": "2011-09-21", "b": "2012-12-31", "size": "$667B of long Treasuries, paid for with short ones",
     "t": "Long bonds bought with the money from short ones: yields pushed down with no new money. Not QE in the strict sense.", "u": "https://www.federalreserve.gov/monetarypolicy/timeline-balance-sheet-policies.htm"},
    {"id": "qe3", "k": "QE", "n": "QE3", "said": "2012-09-13", "a": "2012-09-13", "b": "2014-10-29", "size": "$823B of mortgage bonds and $790B of Treasuries, up to $85B a month",
     "t": "Open-ended: $40B a month of mortgage bonds, and $45B of Treasuries added from January 2013. Slowed from January 2014.", "u": "https://www.newyorkfed.org/markets/programs-archive/large-scale-asset-purchases"},
    {"id": "qt1", "k": "QT", "n": "QT1", "said": "2017-09-20", "a": "2017-10-01", "b": "2019-07-31", "size": "up to $50B a month could roll off",
     "t": "Limits rose from $10B to $50B a month. Slowed from May 2019 and ended two months early, on Jul 31, 2019.", "u": "https://www.federalreserve.gov/monetarypolicy/timeline-balance-sheet-policies.htm"},
    {"id": "res1", "k": "RES", "n": "Reserve purchases, 2019", "said": "2019-10-11", "a": "2019-10-15", "b": "2020-03-14", "size": "$60B of Treasury bills a month",
     "t": "Banks had run short of cash and overnight repo jumped to 5% on Sep 17, 2019. The Fed lent cash the same day and bought bills a month later. It said this was not QE.", "u": "https://www.newyorkfed.org/markets/domestic-market-operations/monetary-policy-implementation/treasury-securities/treasury-securities-operational-details"},
    {"id": "qe4", "k": "QE", "n": "QE4", "said": "2020-03-15", "a": "2020-03-15", "b": "2022-03-09", "size": "$700B at first, unlimited from Mar 23, 2020, then $120B a month",
     "t": "The Covid crash. The largest of all: as much as $75B of Treasuries in a single day.", "u": "https://www.newyorkfed.org/markets/domestic-market-operations/monetary-policy-implementation/treasury-securities/treasury-securities-operational-details"},
    {"id": "qt2", "k": "QT", "n": "QT2", "said": "2022-05-04", "a": "2022-06-01", "b": "2025-11-30", "size": "up to $95B a month could roll off",
     "t": "Limits of $47.5B a month doubled to $95B in September 2022, were cut to $60B in June 2024 and to $40B in April 2025, and it ended on Dec 1, 2025.", "u": "https://www.newyorkfed.org/markets/domestic-market-operations/monetary-policy-implementation/treasury-securities/treasury-securities-operational-details"},
    {"id": "res2", "k": "RES", "n": "Reserve purchases, 2025 to 2026", "said": "2025-12-10", "a": "2025-12-12", "b": "2026-08-13", "size": "$215B of Treasury bills: $40B a month, $25B from April, $10B from May",
     "t": "Bills bought to keep enough cash in the banks after QT2. Cut to zero in August 2026.", "u": "https://www.newyorkfed.org/markets/opolicy/operating_policy_251210a"},
    {"id": "res3", "k": "RES", "n": "Reserve purchases, since December 2026", "said": "2026-12-11", "a": "2026-12-14", "b": None, "size": "about $10B of Treasury bills a month",
     "t": "Restarted two days after a rate rise. Small, short bills only, and meant to keep cash in the banks, not to push yields down.", "u": "https://www.newyorkfed.org/markets/domestic-market-operations/monetary-policy-implementation/treasury-securities/treasury-securities-operational-details"}]

# the most that could roll off in a month without being replaced, in billions: from, Treasuries, mortgage bonds and agency debt (None = nothing rolls off)
CAPS = [("2017-10-01", 6, 4), ("2018-01-01", 12, 8), ("2018-04-01", 18, 12), ("2018-07-01", 24, 16), ("2018-10-01", 30, 20), ("2019-05-01", 15, 20), ("2019-08-01", None, None),
        ("2022-06-01", 30, 17.5), ("2022-09-01", 60, 35), ("2024-06-01", 25, 35), ("2025-04-01", 5, 35), ("2025-12-01", None, None)]

# the days every sign is held against
STARTS = [("QE1", "2008-11-25", "QE"), ("QE2", "2010-11-03", "QE"), ("Twist", "2011-09-21", "TW"), ("QE3", "2012-09-13", "QE"), ("QE4", "2020-03-15", "QE"),
          ("2019 bills", "2019-10-11", "RES"), ("2025 bills", "2025-12-10", "RES"), ("2026 bills", "2026-12-11", "RES")]
# the crises Khalid asks every test to go through, and the day the Fed acted in each
CRISES = [("1998", "1998: Russia and the LTCM fund", "1998-09-29", "its first rate cut; QE did not exist yet"), ("2008", "2008: the financial crisis", "2008-11-25", "QE1"),
          ("2019", "September 2019: repo ran short of cash", "2019-09-17", "emergency cash in repo, bills from Oct 15"), ("2020", "2020: the Covid crash", "2020-03-15", "QE4")]

BANKS = {"US": "Federal Reserve", "XM": "European Central Bank", "JP": "Bank of Japan", "GB": "Bank of England", "CN": "People's Bank of China", "CH": "Swiss National Bank", "CA": "Bank of Canada", "AU": "Reserve Bank of Australia",
         "SE": "Sweden's Riksbank", "KR": "Bank of Korea", "IN": "Reserve Bank of India", "BR": "Central Bank of Brazil"}
STATE = {"QE": "QE", "QT": "QT", "TW": "Operation Twist", "RES": "Reserve purchases", "STEADY": "Steady"}
