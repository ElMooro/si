"""ob_build - the pure half of justhodl-options-bank: a provider's delayed option chain -> the bank's own document.

Two providers' answers are read: Cboe's delayed chain (one JSON a chain; the shape chain() reads) and Alpaca's option
snapshots with its contract list (alpaca_payload() turns them into that same shape first, so one builder and one set
of checks serve both).

No network, no AWS, no clock of its own: every function is handed what it works on.

One document a chain:
    {"schema": "options-bank-chain.v1", "symbol": "SPY", "source": "cboe-delayed", "session": "2026-12-01",
     "captured_at": "...Z", "provider_timestamp": "...", "underlying": {"price": ..., "prev_close": ..., "iv30": ...},
     "fields": FIELDS, "rows": [[...], ...], "counts": {...}}
rows are sorted by the contract's OCC symbol, one list a contract in the order of FIELDS.  A figure the provider did not
give is null; nothing is computed, filled or carried forward here.
"""
from datetime import datetime, timedelta, timezone
import math
import re

VERSION = "2.0.0"
SCHEMA = "options-bank-chain.v1"
# o = the contract's OCC symbol; bs / as = bid and ask size; lt = last trade time as the provider wrote it; pc = the
# contract's close of the session before
FIELDS = ["o", "bid", "bs", "ask", "as", "iv", "oi", "vol", "delta", "gamma", "theta", "vega", "rho", "theo",
          "open", "high", "low", "last", "lt", "pc"]
TAKES = {"bid": "bid", "bs": "bid_size", "ask": "ask", "as": "ask_size", "iv": "iv", "oi": "open_interest", "vol": "volume",
         "delta": "delta", "gamma": "gamma", "theta": "theta", "vega": "vega", "rho": "rho", "theo": "theo", "open": "open",
         "high": "high", "low": "low", "last": "last_trade_price", "pc": "prev_day_close"}
UNDERLYING = {"price": "current_price", "prev_close": "prev_day_close", "open": "open", "high": "high", "low": "low", "close": "close",
              "volume": "volume", "iv30": "iv30", "bid": "bid", "ask": "ask"}
OCC = re.compile(r"^([A-Z][A-Z0-9]{0,5})(\d{2})(\d{2})(\d{2})([CP])(\d{8})$")
SYMBOL = re.compile(r"^[A-Z][A-Z0-9.]{0,9}$")
MIN_CONTRACTS = 20          # fewer than this is not a chain
MIN_QUOTED = 0.10           # ... nor one where fewer than a tenth of the contracts carry a bid or an ask
SAME = 0.98                 # a chain repeating the one before on this share of its contracts is the same session again
DYNAMIC_CAP = 60

# Every underlying an engine of ours asks a chain for (audit of 2026-12-01): the options desk's list, the regime,
# tail-risk, implied-move and volatility engines' funds.  A name is added here, never asked for by an engine.
CORE = (
    "SPY QQQ IWM DIA HYG LQD TLT GLD SLV USO IBIT VXX EEM FXI EWZ TQQQ SQQQ ARKK GDX SMH SOXX KRE XBI "
    "XLF XLE XLK XLV XLI XLY XLP XLU XLB XLRE XLC "
    "AAPL MSFT NVDA AMZN META GOOGL TSLA AMD AVGO NFLX MU INTC SMCI ARM PLTR CRM ORCL ADBE QCOM MRVL "
    "GME AMC COIN MARA RIOT MSTR HOOD SOFI RIVN LCID CVNA UPST AFRM RBLX SNAP DKNG CHWY ASTS RGTI IONQ "
    "BA DIS BAC JPM XOM CVX UNH LLY WMT F GM PYPL UBER NKE DELL "
    "V MA JNJ PG HD COST KO PEP MRK ABBV PFE TMO CSCO IBM TXN AMAT LRCX KLAC TSM ASML BABA GS MS C WFC SCHW "
    "CAT DE GE RTX LMT T VZ CMCSA TMUS MCD SBUX TGT LOW BKNG ABNB SHOP PANW CRWD SNOW NOW DDOG NET APP "
    "MRNA GILD AMGN COP OXY SLB FCX NEM DAL UAL CCL FSLR ENPH CEG VST HIMS RDDT NIO"
).split()


def num(v):
    """A finite number, or None.  Booleans and words are not numbers."""
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        return v if math.isfinite(v) else None
    try:
        f = float(str(v).strip())
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def occ(symbol):
    """'SPY261218C00500000' -> {'root', 'expiry' (ISO), 'kind' (call | put), 'strike'}; None when it is not one."""
    m = OCC.match(str(symbol or "").replace(" ", ""))
    if not m:
        return None
    root, yy, mm, dd, cp, strike = m.groups()
    try:
        expiry = datetime(2000 + int(yy), int(mm), int(dd)).date().isoformat()
    except ValueError:
        return None
    return {"root": root, "expiry": expiry, "kind": "call" if cp == "C" else "put", "strike": int(strike) / 1000.0}


def new_york(now):
    """A UTC time -> New York's wall clock (naive).  Told from the US daylight-saving rule, no zone file needed."""
    year = now.year
    march = datetime(year, 3, 8, 7, tzinfo=timezone.utc)
    march += timedelta(days=(6 - march.weekday()) % 7)                  # second Sunday of March, 07:00 UTC
    november = datetime(year, 11, 1, 6, tzinfo=timezone.utc)
    november += timedelta(days=(6 - november.weekday()) % 7)            # first Sunday of November, 06:00 UTC
    return (now - timedelta(hours=4 if march <= now < november else 5)).replace(tzinfo=None)


def utc(text):
    """An RFC 3339 time as a provider writes it ('2026-12-01T20:59:58.123456789Z', or with an offset) -> aware UTC, or None."""
    t = str(text or "").strip()
    m = re.match(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.\d+)?(Z|[+-]\d{2}:\d{2})$", t)
    if not m:
        return None
    try:
        at = datetime.fromisoformat(m.group(1)).replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    if m.group(2) != "Z":
        sign = 1 if m.group(2)[0] == "+" else -1
        at -= sign * timedelta(hours=int(m.group(2)[1:3]), minutes=int(m.group(2)[4:6]))
    return at


def session_of(now):
    """The US session a capture belongs to: the New York day once that day's options have stopped trading (16:15),
    else the weekday before."""
    local = new_york(now)
    day = local.date()
    if local.hour * 60 + local.minute < 16 * 60 + 15:
        day -= timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day.isoformat()


def ny_day(text):
    """A provider's RFC 3339 time -> its New York date (ISO), or None."""
    at = utc(text)
    return new_york(at).date().isoformat() if at else None


def alpaca_payload(symbol, snapshots, contracts, stock, session, captured_at):
    """Alpaca's answers for one underlying -> the shape chain() reads (Cboe's).

    snapshots  {OCC: {latestQuote, latestTrade, dailyBar, prevDailyBar, impliedVolatility, greeks}}  (option snapshots)
    contracts  [{symbol, open_interest, ...}]                                                          (contract list)
    stock      {latestTrade, dailyBar, prevDailyBar} of the underlying, or None                       (stock snapshot)
    A day's figures (volume, open, high, low) are taken only from a daily bar of the session itself; a contract that did
    not trade that day has none.  Nothing is computed or filled."""
    oi = {}
    for c in contracts or []:
        if isinstance(c, dict) and c.get("symbol"):
            oi[str(c["symbol"]).replace(" ", "")] = num(c.get("open_interest"))
    options = []
    for name in sorted(set(oi) | set(snapshots or {})):
        snap = (snapshots or {}).get(name) or {}
        q, t, g = snap.get("latestQuote") or {}, snap.get("latestTrade") or {}, snap.get("greeks") or {}
        bar, prev = snap.get("dailyBar") or {}, snap.get("prevDailyBar") or {}
        today = bar if bar and ny_day(bar.get("t")) == session else {}
        traded_at = utc(t.get("t"))
        row = {"option": name, "bid": q.get("bp"), "bid_size": q.get("bs"), "ask": q.get("ap"), "ask_size": q.get("as"),
               "iv": snap.get("impliedVolatility"), "open_interest": oi.get(name),
               "delta": g.get("delta"), "gamma": g.get("gamma"), "theta": g.get("theta"), "vega": g.get("vega"), "rho": g.get("rho"),
               "volume": today.get("v"), "open": today.get("o"), "high": today.get("h"), "low": today.get("l"),
               "last_trade_price": t.get("p"),
               "last_trade_time": new_york(traded_at).isoformat(timespec="seconds") if traded_at else None,
               "prev_day_close": prev.get("c") if today else bar.get("c")}
        options.append(row)
    stock = stock or {}
    sbar, sprev, strade = stock.get("dailyBar") or {}, stock.get("prevDailyBar") or {}, stock.get("latestTrade") or {}
    on_session = bool(sbar) and ny_day(sbar.get("t")) == session
    traded_at = utc(strade.get("t"))
    data = {"options": options,
            "current_price": sbar.get("c") if on_session else strade.get("p"),
            "prev_day_close": sprev.get("c") if on_session else sbar.get("c"),
            "open": sbar.get("o") if on_session else None, "high": sbar.get("h") if on_session else None,
            "low": sbar.get("l") if on_session else None, "close": sbar.get("c") if on_session else None,
            "last_trade_time": new_york(traded_at).isoformat(timespec="seconds") if traded_at else None, "symbol": symbol}
    # the underlying's volume and IV30 are left out: the free stock feed counts one exchange's volume only, and Alpaca
    # quotes no index volatility
    return {"timestamp": captured_at, "symbol": symbol, "data": data}


def idle(doc):
    """The reason the first chain says there was no session, or None: not one of its contracts traded that day."""
    i = {f: n for n, f in enumerate(doc["fields"])}
    if any(str(r[i["lt"]] or "")[:10] == doc["session"] for r in doc["rows"]):
        return None
    return "not one of %d contracts of %s traded on %s: no session" % (len(doc["rows"]), doc["symbol"], doc["session"])


def chain(symbol, payload, captured_at, session, source="cboe-delayed"):
    """The provider's answer for one underlying -> the bank's document.  ValueError says why it is not a chain."""
    if not SYMBOL.match(str(symbol or "")):
        raise ValueError("not an underlying's symbol")
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), dict):
        raise ValueError("no data block")
    data = payload["data"]
    options = data.get("options")
    if not isinstance(options, list):
        raise ValueError("no list of contracts")
    rows, seen, bad = [], set(), 0
    for raw in options:
        if not isinstance(raw, dict):
            bad += 1
            continue
        name = str(raw.get("option") or "").replace(" ", "")
        if not occ(name) or name in seen:
            bad += 1
            continue
        seen.add(name)
        row = [name]
        for f in FIELDS[1:]:
            if f == "lt":
                lt = raw.get("last_trade_time")
                row.append(str(lt)[:32] if lt else None)
            else:
                row.append(num(raw.get(TAKES[f])))
        rows.append(row)
    rows.sort(key=lambda r: r[0])
    doc = {
        "schema": SCHEMA, "symbol": symbol, "source": source, "session": session, "captured_at": captured_at,
        "provider_timestamp": str(payload.get("timestamp") or "")[:40] or None,
        "underlying": {k: num(data.get(src)) for k, src in UNDERLYING.items()},
        "fields": list(FIELDS), "rows": rows,
    }
    doc["underlying"]["last_trade_time"] = str(data.get("last_trade_time") or "")[:32] or None
    doc["counts"] = counts(doc, bad)
    return doc


def counts(doc, bad=0):
    i = {f: n for n, f in enumerate(doc["fields"])}
    rows = doc["rows"]
    parsed = [occ(r[0]) for r in rows]
    return {
        "contracts": len(rows), "not_read": bad,
        "calls": sum(1 for p in parsed if p["kind"] == "call"), "puts": sum(1 for p in parsed if p["kind"] == "put"),
        "expirations": len({p["expiry"] for p in parsed}),
        "other_roots": sum(1 for p in parsed if p["root"] != doc["symbol"].replace(".", "")),
        "quoted": sum(1 for r in rows if (r[i["bid"]] or 0) > 0 or (r[i["ask"]] or 0) > 0),
        "with_iv": sum(1 for r in rows if (r[i["iv"]] or 0) > 0),
        "with_delta": sum(1 for r in rows if r[i["delta"]] not in (None, 0)),
        "with_open_interest": sum(1 for r in rows if (r[i["oi"]] or 0) > 0),
        "traded": sum(1 for r in rows if (r[i["vol"]] or 0) > 0),
        "open_interest": int(sum(r[i["oi"]] or 0 for r in rows)),
        "volume": int(sum(r[i["vol"]] or 0 for r in rows)),
    }


def check(doc, before=None):
    """None when the document is a chain of its session; else the reason it is not kept."""
    c = doc["counts"]
    if c["contracts"] < MIN_CONTRACTS:
        return "%d contracts: not a chain" % c["contracts"]
    if c["quoted"] < MIN_QUOTED * c["contracts"]:
        return "%d of %d contracts carry a bid or an ask: not a chain" % (c["quoted"], c["contracts"])
    if not (doc["underlying"].get("price") or 0) > 0:
        return "no price for the underlying"
    if before and before.get("session") != doc["session"] and same_again(doc, before):
        return "the chain repeats the session of %s contract for contract: no session" % before.get("session")
    return None


def same_again(doc, before):
    """True when nothing traded between the two: the same volume and the same last trade on nearly every contract that
    traded at all.  (Open interest alone repeats over a quiet day; a session always moves the day's volume.)"""
    i = {f: n for n, f in enumerate(doc["fields"])}
    j = {f: n for n, f in enumerate(before.get("fields") or [])}
    if "vol" not in j or "last" not in j:
        return False
    old = {r[0]: (r[j["vol"]], r[j["last"]], r[j.get("lt", j["last"])]) for r in before.get("rows") or []}
    traded = [(r[0], (r[i["vol"]], r[i["last"]], r[i["lt"]])) for r in doc["rows"] if (r[i["vol"]] or 0) > 0]
    if len(traded) < MIN_CONTRACTS:
        return False
    return sum(1 for k, v in traded if old.get(k) == v) >= SAME * len(traded)


def pick(core, dynamic, cap=DYNAMIC_CAP):
    """The underlyings of a run: the core list first, then the names our own desks are watching (the same four
    documents the unusual-flow engine picks from), capped.  Returns (names, how many came from the desks)."""
    out, seen = [], set()

    def add(t):
        t = str(t or "").upper().strip()
        if SYMBOL.match(t) and t not in seen:
            seen.add(t)
            out.append(t)
            return True
        return False
    for t in core:
        add(t)
    tickets, cascade, radar, momentum = (dynamic.get(k) or {} for k in ("tickets", "cascade", "radar", "momentum"))
    wanted = []
    for t in (tickets.get("open") or tickets.get("tickets") or tickets.get("positions") or []):
        wanted.append((t.get("ticker") or t.get("symbol")) if isinstance(t, dict) else t)
    for c in (cascade.get("alert_tier") or []):
        wanted.append(c.get("ticker") if isinstance(c, dict) else c)
    for it in (radar.get("items") or radar.get("tickers") or []):
        if isinstance(it, dict) and it.get("tier") in ("ULTRA", "HIGH"):
            wanted.append(it.get("ticker"))
    for c in (cascade.get("medium_tier") or []):
        wanted.append(c.get("ticker") if isinstance(c, dict) else c)
    for m in (momentum.get("leaders") or [])[:30]:
        wanted.append(m.get("ticker") if isinstance(m, dict) else m)
    for c in (cascade.get("watch_tier") or []) + (cascade.get("laggards_hot_themes") or []):
        wanted.append(c.get("ticker") if isinstance(c, dict) else c)
    extra = 0
    for t in wanted:
        if extra >= cap:
            break
        if add(t):
            extra += 1
    return out, extra
