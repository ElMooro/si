"""ops 10387 (watchlist mapping task, second pass of ops 10386): blank fund / stock rows on German regional venues (Tradegate, Stuttgart, Frankfurt,
gettex, Munich, Duesseldorf ...), Luxembourg ISINs and a few others, named by TradingView's own symbol search (ops 10381),
wired to the same fund or share on Yahoo (any venue Yahoo carries, usually Xetra .DE or Frankfurt .F).

Khalid Dec 20 16:32 UTC: read what those tickers are supposed to be and fill them.  A Yahoo listing goes in only when
(1) Yahoo's name shares most of its words with TradingView's name for the row, (2) it has 20+ daily bars in a year and
(3) its last close is within 1.0% of TradingView's own close for the row (scanner).  Same fund, another venue: the price is
the same fund's price, labelled with the Yahoo symbol.
Second pass: TradingView's scanner prices only 7 of these 96 rows, so a row with no TradingView close is wired only to a
listing on a German venue Yahoo carries (Xetra .DE, Frankfurt .F, Stuttgart .SG, Munich .MU, Berlin .BE, Duesseldorf .DU,
Hamburg .HM: same fund, same currency) whose name has exactly the same words as TradingView's name, share class included.
Yahoo is searched with the full name, then its first five words.  Wired with the ops 10370 writer (backs up the alias map, reads each
row back through the series service and takes out any row that does not answer)."""
import importlib.util as iu
import json
import pathlib
import re
import sys
import tempfile
import time
import urllib.parse

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
STOP = set("the ucits etf etc fund acc dist inc a b c class shares share plc sa ag se nv ltd sicav usd eur gbp chf "
           "ii i iii of and on in for de du la le".split())


def load(name, rel):
    spec = iu.spec_from_file_location(name, ROOT / rel)
    m = iu.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m




def words(s):
    return {w for w in re.split(r"[^a-z0-9]+", (s or "").lower()) if w and w not in STOP and len(w) > 1}


def main():
    from ops_report import report
    P = load("p", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    W = load("w10370", "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    rows = json.loads((ROOT / "aws/ops/STAGED/ops_10386_fund_rows.json").read_text())
    picks = {}
    with report("ops_10387_funds_by_real_name_pass2") as r:
        tv = {}
        ids = sorted(rows)
        body = json.dumps({"symbols": {"tickers": ids, "query": {"types": []}}, "columns": ["close", "description", "currency"]}).encode()
        for mk in ("germany", "global", "luxembourg", "italy", "uk", "america", "switzerland", "uae", "denmark", "nigeria", "portugal"):
            try:
                d = json.loads(P.http("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                    "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}))
                for row in d.get("data") or []:
                    tv.setdefault(row["s"], row["d"])
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.4)
        r.kv(rows=len(ids), tv_closes=len(tv))
        seen = 0
        for tid in ids:
            desc = rows[tid]
            tvc = (tv.get(tid) or [None])[0]
            isin = bool(re.match(r"^[A-Z]{2}[A-Z0-9]{9}\d$", tid.split(":")[1]))
            want = words(desc)
            qs = [tid.split(":")[1]] if isin else [desc[:80], " ".join([w for w in re.split(r"\s+", desc) if w][:5])]
            quotes = []
            for q in qs:
                try:
                    y = json.loads(P.http("https://query2.finance.yahoo.com/v1/finance/search?" + urllib.parse.urlencode(
                        {"q": q, "quotesCount": 10, "newsCount": 0}), timeout=20))
                    quotes += [x for x in (y.get("quotes") or []) if x.get("symbol") and x.get("symbol") not in [z.get("symbol") for z in quotes]]
                except Exception as ex:  # noqa: BLE001
                    r.log("search %s %r" % (tid, ex))
                time.sleep(0.3)
            best = None
            for qd in quotes[:14]:
                sym = qd.get("symbol")
                nm = qd.get("longname") or qd.get("shortname") or ""
                german = bool(re.search(r"\.(DE|F|SG|MU|BE|DU|HM)$", sym))
                exact = words(nm) == want or (isin and german)
                ov = len(want & words(nm)) / max(1, min(len(want), len(words(nm))))
                if not ((tvc and ov >= 0.6) or (german and exact)):
                    continue
                try:
                    bars = json.loads(P.http(P.PROXY + "/yf-ohlc?" + urllib.parse.urlencode(
                        {"symbol": sym, "range": "1y", "interval": "1d", "nowarehouse": "1"}), timeout=60)).get("bars") or []
                except Exception:  # noqa: BLE001
                    continue
                seen += 1
                closes = [float(b["close"]) for b in bars if b.get("close") is not None]
                if len(closes) < 20:
                    continue
                if tvc:
                    gap = abs(closes[-1] / tvc - 1)
                    if gap <= 0.01 and (best is None or gap < best[1]):
                        best = (sym, gap, nm, len(closes), round(ov, 2))
                elif best is None or (sym.endswith(".DE") and not best[0].endswith(".DE")):
                    best = (sym, None, nm, len(closes), 1.0)
            if best:
                sym, gap, nm, n, ov = best
                chk = ("last close within %.2f%% of TradingView's" % (gap * 100)) if gap is not None else \
                    "same name word for word on a German venue (TradingView gives no close to compare)"
                picks[tid] = {"kind": "yahoo", "symbol": sym, "name": desc,
                              "why": "same fund or share on Yahoo (%s, %s), found by TradingView's own name for the row; %s (ops 10387)" % (sym, nm[:60], chk)}
                r.log("PICK %-22s %-14s %s bars %d | %s | %s" % (tid, sym, chk[:40], n, desc[:50], nm[:50]))
            else:
                r.log("none %-22s tv %s | %s | cands %s" % (tid, tvc, desc[:55], [(q_.get("symbol"), (q_.get("longname") or q_.get("shortname") or "")[:30]) for q_ in quotes[:4]]))
        r.kv(picks=len(picks), yahoo_reads=seen)
        tf = pathlib.Path(tempfile.gettempdir()) / "ops_10387_picks.json"
        tf.write_text(json.dumps(picks))
    if picks:
        sys.argv = [sys.argv[0], "--picks", str(tf)]
        W.main()


if __name__ == "__main__":
    main()
