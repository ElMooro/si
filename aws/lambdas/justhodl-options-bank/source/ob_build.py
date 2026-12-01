"""ob_build - the pure half of justhodl-options-bank: a provider's delayed option chain -> the bank's own document.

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

VERSION = "1.0.0"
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


def session_of(now):
    """The US session a capture belongs to: the New York day once that day's options have stopped trading (16:15),
    else the weekday before.  New York's clock is told from the US daylight-saving rule, no zone file needed."""
    year = now.year
    march = datetime(year, 3, 8, 7, tzinfo=timezone.utc)
    march += timedelta(days=(6 - march.weekday()) % 7)                  # second Sunday of March, 07:00 UTC
    november = datetime(year, 11, 1, 6, tzinfo=timezone.utc)
    november += timedelta(days=(6 - november.weekday()) % 7)            # first Sunday of November, 06:00 UTC
    local = now - timedelta(hours=4 if march <= now < november else 5)
    day = local.date()
    if local.hour * 60 + local.minute < 16 * 60 + 15:
        day -= timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day.isoformat()


def chain(symbol, payload, captured_at, session):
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
        "schema": SCHEMA, "symbol": symbol, "source": "cboe-delayed", "session": session, "captured_at": captured_at,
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
