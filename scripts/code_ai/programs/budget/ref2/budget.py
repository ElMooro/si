import argparse
import csv
import json
import re
import sys
from datetime import date
from decimal import Decimal, InvalidOperation


def amount(s):
    s = s.strip()
    neg = s.startswith("(") and s.endswith(")")
    s = s.strip("()").replace("$", "").replace(",", "").strip()
    if not re.fullmatch(r"[+-]?(\d+\.?\d*|\.\d+)", s):
        raise ValueError(s)
    v = Decimal(s)
    return -v if neg else v


def read(path, rules):
    out, skipped = [], 0
    with open(path, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            if not any((v or "").strip() for v in r.values() if isinstance(v, str)):
                continue
            try:
                d = date.fromisoformat(r["date"].strip())
                a = amount(r["amount"])
            except (ValueError, InvalidOperation, AttributeError, KeyError):
                skipped += 1
                continue
            t = r["description"].lower()
            out.append((d.isoformat()[:7], a, next((x["category"] for x in rules if x["match"].lower() in t), "Other")))
    return out, skipped


def months(rows, only=None):
    out = {}
    for m in sorted({r[0] for r in rows}):
        if only and m != only:
            continue
        inc = sum((a for k, a, _ in rows if k == m and a > 0), Decimal(0))
        cat = {}
        for k, a, c in rows:
            if k == m and a < 0:
                cat[c] = cat.get(c, 0) - a
        sp = sum(cat.values(), Decimal(0))
        out[m] = {"income": float(inc), "spent": float(sp), "net": float(inc - sp), "categories": {c: float(v) for c, v in sorted(cat.items(), key=lambda x: (-x[1], x[0]))}}
    return out


def main():
    p = argparse.ArgumentParser()
    s = p.add_subparsers(dest="cmd", required=True)
    for n in ("report", "limits"):
        q = s.add_parser(n)
        q.add_argument("file")
        q.add_argument("--rules", required=True)
        q.add_argument("--month")
        if n == "limits":
            q.add_argument("--limits", required=True)
    a = p.parse_args()
    try:
        rows, skipped = read(a.file, json.load(open(a.rules)))
        limits = json.load(open(a.limits)) if a.cmd == "limits" else {}
    except FileNotFoundError as e:
        print("no such file:", e.filename, file=sys.stderr)
        sys.exit(2)
    M = months(rows, a.month)
    if a.cmd == "report":
        print(json.dumps({"months": M, "skipped": skipped}))
        return
    c = M.get(a.month, {"categories": {}})["categories"]
    print(json.dumps([{"category": k, "limit": v, "spent": c.get(k, 0), "left": round(v - c.get(k, 0), 2), "over": c.get(k, 0) > v} for k, v in limits.items()]))


main()
