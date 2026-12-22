"""One Form 4 line counts once.

The banked FMP insider feed (insider-trading-latest, a file a day) holds the same filing line in several day files, and
again under every ticker the vendor still keeps for the company (Mallinckrodt: MNK, MNKKQ, MNKPF). On 2026-12-22 the
insider radar listed one $425.6M purchase of KYMR three times, and its totals with it.

fold(rows) keeps one row per real line. Two equal lots of one filing stay two rows: the shares held after each differ.
A filing by several owners together (a fund, its manager and its partners report the same shares) is one purchase, and the
first owner carries it. Pure: no reads, no clock."""


def _num(x):
    try:
        return round(float(x), 4)
    except (TypeError, ValueError):
        return None


def _digits(x):
    return "".join(c for c in str(x or "") if c.isdigit()).lstrip("0")


def _sym(r):
    return str(r.get("symbol") or r.get("ticker") or "").strip().upper()


def line(r):
    """What makes two rows the same line of the same trade, whoever reports it and under whatever ticker."""
    return (_digits(r.get("companyCik")) or _sym(r), str(r.get("transactionType") or "").upper()[:1],
            str(r.get("transactionDate") or r.get("filingDate") or "")[:10], _num(r.get("securitiesTransacted")),
            _num(r.get("price")), _num(r.get("securitiesOwned")))


def _owner(r):
    return _digits(r.get("reportingCik")) or str(r.get("reportingName") or "").strip().upper()


def _best_symbol(syms, known=None):
    """The ticker the company trades under now: one the price book knows, then one without the bankruptcy (Q), foreign (F)
    or preferred look of a five-letter code, then the shortest."""
    def rank(s):
        return (0 if known and known(s) else 1, 1 if len(s) >= 5 and s[-1] in "QFYP" else 0, len(s), s)
    return min(syms, key=rank)


def fold(rows, known=None):
    """The rows with every repeated line counted once, in their first order. known(symbol) -> bool says which tickers trade."""
    first, syms, filed, order = {}, {}, {}, []
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        ln = line(r)
        if ln[3] is None:                                   # no share count: nothing to compare, keep it as it is
            order.append(r)
            continue
        url = str(r.get("url") or r.get("link") or "")
        k = (ln, _owner(r))
        if url and ln[5] is not None:                       # the same line of one filing under a second owner is the same shares
            k = filed.setdefault((ln, url), k)
        syms.setdefault(k, set()).add(_sym(r))
        if k not in first:
            first[k] = r
            order.append(k)
    out = []
    for k in order:
        if isinstance(k, dict):
            out.append(k)
            continue
        r = first[k]
        if len(syms[k]) > 1:
            best = _best_symbol(syms[k], known)
            if best != _sym(r):
                r = dict(r, **{("symbol" if r.get("symbol") else "ticker"): best})
        out.append(r)
    return out
