"""The checked grades of past calls, in place of the ones an older grader wrote.

Until Dec 11 2026 calls were graded against whatever price was at hand (a fund's 63 dollar price against a coin's
90,000), and those results are still stored on the signals and outcomes tables, where finished rows are never
rewritten. The outcome checker regrades every call from dated closes into its ledger and publishes the part readers
need here. wrap() gives a reader the same table with every result taken from that file: a result with no checked
grade is left out (never repaired, never guessed).

  table = graded_signals.wrap(dynamodb.Table("justhodl-signals"))          # resource (plain values)
  client = graded_signals.wrap_client(boto3.client("dynamodb"))            # client (typed values)
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal
import gzip
import io
import json
import re

CONTRACT = "signal-grade-ledger.v1"
BUCKET = "justhodl-dashboard-live"
KEY = "data/signal-grades/by-signal.json.gz"
SIGNALS, OUTCOMES = "justhodl-signals", "justhodl-outcomes"
RELATIVE = ("OUTPERFORM", "UNDERPERFORM")
_EPOCH = date(1970, 1, 1).toordinal()
_cache = {}


def encode(rows, idx, generated_at):
    """{signal_id: {window: [right?, return %, over benchmark %, entry price, exit price, exit day]}} from ledger rows,
    gzipped as it is built (the checker already holds the whole ledger). Rows of one signal must stand together."""
    r5 = lambda v: None if v is None else float("%.7g" % v)  # noqa: E731
    buf, n, sid, cur = io.BytesIO(), 0, None, {}
    with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=6) as z:
        def flush():
            if cur:
                z.write((("," if n else "") + json.dumps(sid) + ":" + json.dumps(cur, separators=(",", ":"))).encode())
        z.write(b'{"contract":%s,"generated_at":%s,"grades":{' % (json.dumps(CONTRACT).encode(), json.dumps(generated_at).encode()))
        for r in rows:
            if r[idx["status"]] != "graded":
                continue
            if r[idx["signal_id"]] != sid:
                flush()
                n += bool(cur)
                sid, cur = r[idx["signal_id"]], {}
            entry = None if r[idx["entry_raw"]] is None else r[idx["entry_raw"]] * (r[idx["entry_factor"]] or 1.0)
            cur[r[idx["window_key"]]] = [
                None if r[idx["correct"]] is None else int(bool(r[idx["correct"]])), r5(r[idx["return_pct"]]),
                r5(r[idx["excess_pct"]]), r5(entry), r5(r[idx["exit_raw"]]), int((r[idx["exit_t"]] or 0) // 86400000)]
        flush()
        n += bool(cur)
        z.write(b'},"n_signals":%d}' % n)
    return buf.getvalue()


def load(s3=None, bucket=BUCKET, key=KEY):
    """The grades by signal. Raises when they can't be read: old results are never used in their place."""
    if (bucket, key) in _cache:
        return _cache[(bucket, key)]
    if s3 is None:
        import boto3
        s3 = boto3.client("s3", region_name="us-east-1")
    raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    if doc.get("contract") != CONTRACT or not doc.get("grades"):
        raise RuntimeError("checked grades of past calls are missing")
    _cache[(bucket, key)] = doc["grades"]
    return doc["grades"]


def _outcome(g, direction):
    """One result in the shape the outcome checker stores."""
    right, ret, over, p0, p1, _ = g
    out = {"correct": None if right is None else bool(right), "price_at_signal": p0, "price_at_check": p1, "source": CONTRACT}
    if str(direction or "").upper() in RELATIVE:
        out.update(excess_return=over, asset_return_pct=ret)
    else:
        out["return_pct"] = ret
        if over is not None:
            out["alpha_vs_spy_pct"] = over
    return out


def signal(item, grades):
    """A signals-table item whose results are the checked ones (an empty set while none is decided)."""
    if "outcomes" not in item and item.get("signal_id") not in grades:
        return item
    d = item.get("predicted_direction") or item.get("direction")
    item["outcomes"] = {w: _outcome(g, d) for w, g in (grades.get(item.get("signal_id")) or {}).items()}
    return item


def outcome(row, grades):
    """An outcomes-table row with its checked result, or None when there is no checked grade for it."""
    oid = str(row.get("outcome_id") or "")
    sid, w = row.get("signal_id"), row.get("window_key")
    if not (sid and w):
        m = re.fullmatch(r"(.*)_(day_\d+)", oid)
        if not m:
            return None
        sid, w = m.groups()
    g = (grades.get(sid) or {}).get(str(w))
    if g is None:
        return None
    old = row.get("outcome") if isinstance(row.get("outcome"), dict) else {}
    keep = {k: old[k] for k in ("ticker", "symbol") if k in old}
    row["outcome"] = dict(keep, **_outcome(g, row.get("predicted_dir") or row.get("predicted_direction")))
    row["correct"] = row["outcome"]["correct"]
    if "checked_at" in row and g[5]:
        row["checked_at"] = date.fromordinal(_EPOCH + g[5]).isoformat() + "T20:00:00+00:00"
    return row


_NEED = {SIGNALS: ("signal_id", "predicted_direction"),
         OUTCOMES: ("outcome_id", "signal_id", "window_key", "predicted_dir")}


def _project(kw, name):
    """The reader's own projection plus the fields a grade is looked up by."""
    expr = kw.get("ProjectionExpression")
    if not expr:
        return kw
    have = {p.strip() for p in expr.split(",")}
    names = dict(kw.get("ExpressionAttributeNames") or {})
    have |= {names.get(p, p) for p in have}
    add = [f for f in _NEED[name] if f not in have]
    return dict(kw, ProjectionExpression=", ".join([expr] + add)) if add else kw


def _dec(v):
    if isinstance(v, float):
        return Decimal(repr(v))
    if isinstance(v, dict):
        return {k: _dec(x) for k, x in v.items()}
    return v


def _page(items, name, grades):
    if name == SIGNALS:
        return [signal(i, grades) for i in items]
    return [r for r in (outcome(i, grades) for i in items) if r is not None]


class _Table:
    def __init__(self, table, grades):
        self._t, self._g = table, grades

    def __getattr__(self, k):
        return getattr(self._t, k)

    def scan(self, **kw):
        r = self._t.scan(**_project(kw, self._t.name))
        out = _page(r.get("Items") or [], self._t.name, self._g)
        for i in out:
            for f in ("outcomes", "outcome"):
                if f in i:
                    i[f] = _dec(i[f])
        return dict(r, Items=out)


def wrap(table, s3=None):
    return _Table(table, load(s3)) if getattr(table, "name", None) in _NEED else table


class _Client:
    def __init__(self, client, grades):
        self._c, self._g = client, grades

    def __getattr__(self, k):
        return getattr(self._c, k)

    def scan(self, **kw):
        name = kw.get("TableName")
        if name not in _NEED:
            return self._c.scan(**kw)
        from boto3.dynamodb.types import TypeDeserializer, TypeSerializer
        de, se = TypeDeserializer().deserialize, TypeSerializer().serialize
        r = self._c.scan(**_project(kw, name))
        out = []
        for raw in r.get("Items") or []:
            small = {k: de(raw[k]) for k in ("signal_id", "outcome_id", "window_key", "predicted_direction", "direction",
                                             "predicted_dir", "checked_at", "outcome") if k in raw}
            if "outcomes" in raw:
                small["outcomes"] = {}
            row = _page([small], name, self._g)
            if not row:
                continue
            for k in ("outcomes", "outcome", "correct", "checked_at"):
                if k in row[0]:
                    raw[k] = se(_dec(row[0][k]))
            out.append(raw)
        return dict(r, Items=out)


def wrap_client(client, s3=None):
    return _Client(client, load(s3))
