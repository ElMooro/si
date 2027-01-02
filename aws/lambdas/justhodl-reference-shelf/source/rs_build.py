"""rs_build - the pure half of justhodl-reference-shelf: Nasdaq Trader's directory, Massive's last copies, companies'
own filed share counts and the funds' ledger -> the shelf's list of listings and one details document a ticker.

No network, no AWS, no clock of its own.  Everything measured here is in ops 7159 and 7160 (2026-12-02).
"""
from datetime import date
import hashlib
import json
import re

VERSION = "1.1.0"               # dry run ops 7161 (2026-12-02): 13,271 documents; the stand-in's answers from them equal Massive's live ones on 8 of 8
FREEZE_DAYS = 3                 # Massive's list unwritten this many days: the directory makes the list
MIN_LISTED = 10000              # a list shorter than this is not the list (13,271 on 2026-12-02)
MAX_MOVE = 0.05                 # the list may not grow or shrink by more than this in one run
MAX_GONE = 0.02                 # nor may more than this share of it leave the directory in one run
DIRECTORY_MAX_AGE = 6           # days: an older copy of the directory makes no list
MIN_READ = 0.9                  # details: at least this share of Massive's documents must be read
IDENTIFIERS = ("cik", "composite_figi", "share_class_figi", "figi", "cusip", "isin", "lei", "sedol")    # never kept on the shelf
EXCHANGES = {"Q": "XNAS", "N": "XNYS", "P": "ARCX", "Z": "BATS", "A": "XASE", "V": "IEXG"}              # 13,240 of 13,240 agree with Massive
FUND_TYPES = ("ETF", "ETN", "ETV", "ETS")
STEP = 0.10                     # a newer count within this of the kept one is the same count, moved
REWRITE_DAYS = 30               # a document is written again by this age: the stand-in refuses one older than 45 days
SPREAD_DAYS = 10                # ... spread over these days, so the whole shelf is not rewritten in one night
NEAR_DAYS = 3                   # FMP's split within this many days of one Massive has is the same split


def rows_of(doc):
    if isinstance(doc, list):
        return [x for x in doc if isinstance(x, dict)]
    if isinstance(doc, dict):
        for name in ("results", "data", "rows"):
            if isinstance(doc.get(name), list):
                return [x for x in doc[name] if isinstance(x, dict)]
    return []


def _number(value):
    if isinstance(value, bool) or value is None:
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if out == out and out not in (float("inf"), float("-inf")) else None


def plain(row):
    """A list row or a details document without the identifiers the shelf never keeps."""
    return {k: v for k, v in row.items() if k not in IDENTIFIERS and not k.endswith(("_figi", "_cusip", "_isin"))}


# ----------------------------------------------------------------------------------------------- the list
def directory(text):
    """Nasdaq Trader's nasdaqtraded.txt -> {ticker: {"name", "etf", "exchange"}}, test issues left out.

    The consolidated tape's symbol (CQS Symbol: BRK.B, HPEpC) is Massive's spelling too; a Nasdaq-listed name has none
    and goes by its own symbol.  On 2026-12-01 this gave 13,266 tickers, every one of them on Massive's list of 13,271."""
    out = {}
    lines = [x for x in (text or "").splitlines() if x.strip()]
    if not lines or "|" not in lines[0]:
        return out
    head = [h.strip() for h in lines[0].split("|")]
    if any(n not in head for n in ("Symbol", "Security Name", "Listing Exchange", "ETF", "Test Issue")):
        return out
    ix = {h: i for i, h in enumerate(head)}
    for line in lines[1:]:
        cells = line.split("|")
        if len(cells) < len(head) or line.startswith("File Creation Time"):
            continue
        if cells[ix["Test Issue"]].strip().upper() == "Y":
            continue
        t = (cells[ix["CQS Symbol"]].strip() if "CQS Symbol" in ix else "") or cells[ix["Symbol"]].strip()
        if not t or " " in t:
            continue
        out[t] = {"name": cells[ix["Security Name"]].strip(), "etf": cells[ix["ETF"]].strip().upper() == "Y", "exchange": cells[ix["Listing Exchange"]].strip().upper()}
    return out


def kind_by_name(name, etf):
    """A NEW listing's type told from the directory alone: its ETF flag, then words in its name.

    Only a ticker neither Massive's last list nor the shelf's own has typed goes through this.  Scored every run on
    the tickers both lists hold (the manifest keeps the score)."""
    n = re.sub(r"\s+", " ", " " + re.sub(r"[^a-z0-9 ]", " ", str(name or "").lower()) + " ")
    has = lambda *words: any(w in n for w in words)                                    # noqa: E731
    if etf:
        return "ETN" if has(" etn ", " etns ", " exchange traded note") else "ETF"
    if has(" warrant"):
        return "WARRANT"
    if has(" unit ", " units "):
        return "UNIT"
    if has(" right ", " rights "):
        return "RIGHT"
    if has(" american depositary", " american depository", " ads ", " adr ", " adrs ", " new york registry"):
        return "ADRC"
    if has(" preferred", " depositary share", " pfd ", " cumulative ", " perpetual "):
        return "PFD"
    if has(" notes due", " senior notes", " subordinated notes", " debentures", " notes ", " note ", " bond ", " bonds "):
        return "SP"
    if has(" fund ", " income trust ", " municipal ", " closed end "):
        return "FUND"
    return "CS"


def list_row(ticker, entry, as_of):
    """A listing only the directory knows, in the list's own field names.  Nothing the directory does not say is filled in."""
    row = {"ticker": ticker, "name": entry["name"], "market": "stocks", "locale": "us", "type": kind_by_name(entry["name"], entry["etf"]),
           "active": True, "currency_name": "usd", "stand_in_source": "nasdaqtrader symbol directory"}
    if EXCHANGES.get(entry["exchange"]):
        row["primary_exchange"] = EXCHANGES[entry["exchange"]]
    if as_of:
        row["last_updated_utc"] = as_of
    return row


def frozen(bank_written, today):
    """Has Massive's list gone unwritten for FREEZE_DAYS (both are dates)?"""
    return bank_written is None or (today - bank_written).days > FREEZE_DAYS


def the_list(massive_rows, shelf_rows, listing, is_frozen, as_of):
    """(the list's rows by ticker, an account).  While Massive feeds the bank the list is Massive's own; after, the
    directory says who is listed and each ticker keeps the row Massive last gave it."""
    massive = {r["ticker"]: r for r in massive_rows if r.get("ticker") and r.get("active", True)}
    account = {"massive_list": len(massive), "directory": len(listing)}
    if listing and massive:
        both = [t for t in listing if t in massive]
        account["beside_the_directory"] = {"on_both": len(both), "only_massive": len(massive) - len(both), "only_directory": len(listing) - len(both),
                                           "type_rule_agrees": sum(1 for t in both if kind_by_name(listing[t]["name"], listing[t]["etf"]) == massive[t].get("type")),
                                           "exchange_agrees": sum(1 for t in both if EXCHANGES.get(listing[t]["exchange"]) == massive[t].get("primary_exchange"))}
    if not is_frozen:
        rows = [plain(massive[t]) for t in sorted(massive)]
        account.update({"from": "massive", "rows": len(rows), "gone": 0})
        return rows, account
    shelf = {r["ticker"]: r for r in shelf_rows if r.get("ticker")}
    rows, new, carried = [], [], [0, 0]
    for t in sorted(listing):
        if t in massive:
            rows.append(plain(massive[t]))
            carried[0] += 1
        elif t in shelf:
            rows.append(plain(shelf[t]))            # first listed after Massive stopped: the row the directory gave it then
            carried[1] += 1
        else:
            rows.append(list_row(t, listing[t], as_of))
            new.append(t)
    gone = sorted(set(shelf or massive) - set(listing))
    account.update({"from": "directory", "rows": len(rows), "rows_massive_gave": carried[0], "rows_the_directory_gave_earlier": carried[1],
                    "new_from_the_directory": len(new), "new_e_g": new[:30], "gone": len(gone), "gone_e_g": gone[:30]})
    return rows, account


def check_list(rows, kept_before, is_frozen, directory_age, gone):
    """Reasons not to write the list this run (none = write).  A bad read must never replace a good list."""
    why = []
    if len(rows) < MIN_LISTED:
        why.append("the list holds %d tickers (under %d)" % (len(rows), MIN_LISTED))
    if kept_before and abs(len(rows) / kept_before - 1) > MAX_MOVE:
        why.append("the list moved from %d to %d tickers in one run" % (kept_before, len(rows)))
    if is_frozen:
        if directory_age is None or directory_age > DIRECTORY_MAX_AGE:
            why.append("the directory was last written %s days ago" % directory_age)
        if kept_before and gone > MAX_GONE * kept_before:
            why.append("%d tickers left the directory in one run" % gone)
    return why


# ----------------------------------------------------------------------------------------------- share counts
def spell(symbol):
    """FMP writes a share class with a dash (BRK-B); the list and Massive write a dot (BRK.B)."""
    return str(symbol or "").strip().upper().replace("-", ".")


def _days_apart(a, b):
    return abs((date.fromisoformat(a) - date.fromisoformat(b)).days)


def splits_of(massive_months, fmp_months):
    """{ticker: [(day, from, to)] oldest first} from the banks' monthly files.  FMP's row is left out where Massive has the split."""
    out = {}
    for rows in massive_months:
        for r in rows:
            day, a, b = str(r.get("execution_date") or "")[:10], _number(r.get("split_from")), _number(r.get("split_to"))
            if r.get("ticker") and len(day) == 10 and a and b and a > 0 and b > 0:
                out.setdefault(str(r["ticker"]), set()).add((day, a, b))
    for rows in fmp_months:
        for r in rows:
            t, day, b, a = spell(r.get("symbol")), str(r.get("date") or "")[:10], _number(r.get("numerator")), _number(r.get("denominator"))
            if not t or len(day) != 10 or not a or not b or a <= 0 or b <= 0:
                continue
            held = out.setdefault(t, set())
            if not any(_days_apart(x[0], day) <= NEAR_DAYS for x in held):
                held.add((day, a, b))
    return {t: sorted(v) for t, v in out.items() if v}


def factor(splits, after, through):
    """What a share count as of `after` is multiplied by to be the count on `through` (splits executed in between)."""
    f = 1.0
    for day, a, b in splits or ():
        if after < day <= through:
            f *= b / a
    return f


def newest_count(doc):
    """A company's SEC fundamentals document -> [count, period end, filed, form] of the share count it filed last, or None."""
    best = None
    for o in ((doc or {}).get("concepts") or {}).get("shares_outstanding") or []:
        if not isinstance(o, dict):
            continue
        v, end, filed = _number(o.get("val")), str(o.get("end") or "")[:10], str(o.get("filed") or "")[:10]
        if v and v > 0 and len(end) == 10 and len(filed) == 10 and (best is None or (filed, end) > (best[2], best[1])):
            best = [v, end, filed, str(o.get("form") or "")]
    return best


def fund_reading(entry):
    """The funds' ledger entry -> [shares outstanding, the day] of its newest row, or None."""
    rows = (entry or {}).get("rows") if isinstance(entry, dict) else None
    if not rows or not isinstance(rows[0], list) or len(rows[0]) < 3:
        return None
    day, shares = str(rows[0][0])[:10], _number(rows[0][2])
    return [shares, day] if shares and shares > 0 and len(day) == 10 else None


def base_of(results, read_day):
    """Massive's own counts, as of the day the Polygon bank last read the document."""
    return {"w": _number(results.get("weighted_shares_outstanding")), "c": _number(results.get("share_class_shares_outstanding")), "d": read_day, "s": "massive"}


def note(tally, source, ours, theirs):
    """Keep score: a count this engine carried from a filing or the ledger, beside the one Massive gave when it next read the ticker."""
    t = tally.setdefault(source, {"n": 0, "within_1_percent": 0, "within_5_percent": 0})
    off = abs(ours / theirs - 1)
    t["n"] += 1
    t["within_1_percent"] += off <= 0.01
    t["within_5_percent"] += off <= 0.05


def advance(cur, base, through, today, splits, is_fund, sec=None, fund=None, tally=None):
    """One ticker's share counts brought to today.  -> (counts or None, [what happened]).

    cur      what the run before kept: {"w" weighted, "c" one class, "d" as of, "s" source, "ok", "held"} or None
    base     Massive's own counts as the Polygon bank last read them (base_of) or None
    through  the day the run before brought every count to (splits after it are still to apply)
    A count Massive read later than the kept one always wins.  Otherwise a split is applied, and a NEWER count from
    the company's own filing (a stock) or the funds' ledger (a fund) replaces the kept one when it is within STEP of
    it - the same count, moved.  A count further away is held: it replaces the kept one only if this ticker has agreed
    with that source before and the source's next reading says the same."""
    events, field = [], ("c" if is_fund else "w")
    if base and (cur is None or base["d"] > cur["d"]):
        if cur and cur.get("s") != "massive" and tally is not None and cur.get(field) and base.get(field):
            note(tally, cur["s"], cur[field], base[field])
        fresh = dict(base)
        if cur and cur.get("ok"):
            fresh["ok"] = True
        cur, after = fresh, base["d"]
    elif cur is None:
        return None, events
    else:
        cur, after = dict(cur), (through or cur["d"])
    f = factor(splits, after, today)
    if f != 1.0:
        for k in ("w", "c"):
            if cur.get(k):
                cur[k] = round(cur[k] * f)
        if cur.get("held"):
            cur["held"] = [cur["held"][0] * f, cur["held"][1]]
        events.append("split")
    cand = None
    if is_fund and fund and fund[1] > cur["d"]:
        cand = (fund[0], "ledger " + fund[1], fund[1], "ledger")
    elif not is_fund and sec and sec[2] > cur["d"]:
        cand = (sec[0] * factor(splits, sec[2], today), "sec " + sec[1], sec[2], "sec")          # a filing gives the count before a later split
    if cand and cur.get(field):
        value, tag, day, source = cand
        held = cur.get("held")
        if abs(value / cur[field] - 1) <= STEP:
            how = "moved"
        elif cur.get("ok") and held and held[1] != tag and abs(value / held[0] - 1) <= STEP:
            how = "confirmed"
        else:
            cur["held"], how = [value, tag], "held"
        if how != "held":
            was = cur[field]
            cur[field] = round(value)
            if not is_fund and cur.get("c") and abs(cur["c"] / was - 1) < 0.01:
                cur["c"] = cur[field]                 # one share class: the two counts are one
            cur.update({"d": day, "s": source, "ok": True})
            cur.pop("held", None)
        events.append(how)
    return cur, events


# ----------------------------------------------------------------------------------------------- documents
def details(results, cur):
    """A ticker's details document for the shelf: Massive's last document without identifiers, its share counts brought to today."""
    res = plain(results)
    kept = {"base": "massive"}
    if cur and (cur.get("w") or cur.get("c")):
        was = _number(res.get("weighted_shares_outstanding"))
        for name, k in (("weighted_shares_outstanding", "w"), ("share_class_shares_outstanding", "c")):
            if cur.get(k):
                res[name] = int(cur[k]) if float(cur[k]).is_integer() else cur[k]
        if was and cur.get("w") and cur["w"] != was and _number(res.get("market_cap")):
            res["market_cap"] = round(res["market_cap"] * cur["w"] / was, 2)      # the stand-in works it again from the newest close
        kept["shares"] = {"source": cur["s"], "as_of": cur["d"]}
    return {"results": res, "status": "OK", "request_id": "stand-in", "kept": kept}


def details_new(row):
    """A listing Massive never described: what the list's own row says, and no more."""
    res = {k: row[k] for k in ("ticker", "name", "market", "locale", "primary_exchange", "type", "active", "currency_name") if k in row}
    return {"results": res, "status": "OK", "request_id": "stand-in", "kept": {"base": "nasdaqtrader symbol directory"}}


def digest(doc):
    return hashlib.sha1(json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:16]


def encode(doc):
    return json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()


def due(kept, now_digest, today, ticker):
    """Write this document?  When it changed - or when the one on the shelf is getting old."""
    if not kept or kept[0] != now_digest:
        return True
    age = (date.fromisoformat(today) - date.fromisoformat(kept[1])).days
    return age >= REWRITE_DAYS - (sum(ord(ch) for ch in ticker) % SPREAD_DAYS)


def months(first, last):
    """["YYYY-MM", ...] from the month of `first` to the month of `last` (ISO days)."""
    y, m = int(first[:4]), int(first[5:7])
    out = []
    while (y, m) <= (int(last[:4]), int(last[5:7])):
        out.append("%04d-%02d" % (y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


# ---------------------------------------------------------------- tickers that changed
CHANGES_FROM = "2022-01-01"     # an older change is history: the old letters have often been given to someone else since
CHANGES_MIN = 1000              # the kept list holds thousands of changes; fewer means it was not read


def merge_changes(kept, recent):
    """Every change FMP has listed, once each, oldest first.  FMP's own list shows the last hundred only, so the ones already
    seen are kept.  Pure."""
    seen = {}
    for x in list(kept or []) + list(recent or []):
        if not isinstance(x, dict):
            continue
        old, new, on = (str(x.get(k) or "").strip().upper() for k in ("oldSymbol", "newSymbol", "date"))
        old, new = (t[:-2] + "." + t[-1] if len(t) > 2 and t[-2] == "-" else t for t in (old, new))      # FMP writes BRK-B, the listings BRK.B
        if old and new and old != new and len(on) >= 10:
            seen[(on[:10], old, new)] = {"date": on[:10], "oldSymbol": old, "newSymbol": new, "companyName": x.get("companyName")}
    return [seen[k] for k in sorted(seen)]


def now_called(changes, listed, since=CHANGES_FROM):
    """{old ticker: {to, on, name}} for listings that only changed their letters: nobody trades under the old ticker today, somebody
    does under the new one.  A ticker that changed twice is followed to its last.  Where the old letters were given to another company, or
    the new listing has gone too, there is no answer.  Pure."""
    last = {}
    for x in changes:
        if x["date"] >= since:
            last[x["oldSymbol"]] = x                      # oldest first: the newest change of a ticker stays
    out = {}
    for old, x in last.items():
        if old in listed:
            continue
        to, on, name, walked = x["newSymbol"], x["date"], x.get("companyName"), {old}
        while to not in listed and to in last and to not in walked and last[to]["date"] >= on:
            walked.add(to)
            on, name, to = last[to]["date"], last[to].get("companyName"), last[to]["newSymbol"]
        if to in listed and to != old:
            out[old] = {"to": to, "on": x["date"], "name": name}
    return out
