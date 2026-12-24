"""One fund's money in and out, read from the ETF universe's own file (data/etf-universe/f/<FUND>.json, justhodl-etf-universe:
the issuers' daily share counts and NAV). The paid flow history the desks used stopped on 2026-12-09; this one goes on every day.
Pure except read()."""
from datetime import date
import json

ROOT = "data/etf-universe/f/"
STALE_DAYS = 7


def _num(v):
    try:
        v = float(v)
        return v if v == v and abs(v) != float("inf") else None
    except (TypeError, ValueError):
        return None


def universe_flow(doc, ticker, last_session, stale_days=STALE_DAYS):
    """{source, current, effective, aum_usd, w1, w5, w21, w63} in the shape the leaders and strength rows carry, or None when the
    file is another fund's or has no flow. A window is the sum of the fund's last n reported days; it is left out when a day in
    it has no figure, and every window is left out when the newest day is over `stale_days` before the last session."""
    if not isinstance(doc, dict) or str(doc.get("t") or "").upper() != str(ticker).upper():
        return None
    cols = doc.get("series_columns") or []
    if cols[:2] != ["date", "flow_usd"]:
        return None
    rows = sorted((r for r in doc.get("series") or [] if isinstance(r, list) and len(r) >= 2 and len(str(r[0])) == 10), key=lambda r: r[0])
    if not rows:
        return None
    end, aum = rows[-1][0], _num(doc.get("aum"))
    try:
        age = (date.fromisoformat(last_session) - date.fromisoformat(end)).days if last_session else None
    except ValueError:
        age = None
    current = age is not None and age <= stale_days

    def window(n):
        part = [_num(r[1]) for r in rows[-n:]]
        if not current or len(part) < n or any(v is None for v in part):
            return None
        usd = sum(part)
        return {"usd": round(usd), "pct_aum": round(100.0 * usd / aum, 3) if aum and aum > 0 else None, "start": rows[-n][0], "end": end}
    return {"source": "etf-universe", "current": current, "valid_until": None, "effective": end, "age_days": age, "observations": len(rows),
            "aum_usd": round(aum) if aum else None, "w1": window(1), "w5": window(5), "w21": window(21), "w63": window(63)}


def read(s3, bucket, ticker, last_session, stale_days=STALE_DAYS):
    """universe_flow of one fund from the bucket, or None when it has no file there."""
    try:
        doc = json.loads(s3.get_object(Bucket=bucket, Key="%s%s.json" % (ROOT, ticker))["Body"].read())
    except Exception as exc:  # noqa: BLE001 - a fund outside the universe has no file
        code = str(getattr(exc, "response", {}).get("Error", {}).get("Code") or type(exc).__name__)
        if code in ("NoSuchKey", "404", "AccessDenied", "KeyError"):
            return None
        raise
    return universe_flow(doc, ticker, last_session, stale_days)
