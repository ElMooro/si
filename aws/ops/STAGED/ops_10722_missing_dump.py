"""ops 10722 (watchlist task, read only): one fresh list of everything still missing. Reads the watch-barometers index and every
list document (blank rows, live rows), colors.json, menu.json, and the TradingView vault (data/tradingview.json) rows with no
value. Puts the dump in aws/ops/reports/10722-missing.json.gz (committed by the runner) for the thread to merge. Nothing else
is written."""
import gzip
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"


def main():
    import boto3
    s3 = boto3.client("s3")

    def get(k):
        try:
            b = s3.get_object(Bucket=B, Key=k)["Body"].read()
            if b[:2] == b"\x1f\x8b":
                b = gzip.decompress(b)
            return json.loads(b)
        except Exception as e:  # noqa: BLE001
            return {"_err": repr(e)[:200]}
    with report("ops_10722_missing_dump") as r:
        idx = get("data/watch-barometers.json")
        lists = idx.get("lists") or idx.get("index") or []
        r.kv(counts=idx.get("counts"), keys=sorted(idx.keys())[:30], n_lists=len(lists))
        out = {"index_counts": idx.get("counts"), "lists": {}, "colors": get("data/watch-barometers/colors.json"),
               "menu": get("data/watch-barometers/menu.json")}
        for x in lists:
            lid = x.get("id")
            d = get("data/watch-barometers/%s.json" % lid)
            rows = [{k: rw.get(k) for k in ("s", "n", "q", "y", "src", "l") if k in rw} for rw in d.get("rows") or []]
            out["lists"][lid] = {"n": x.get("n"), "g": x.get("g"), "k": x.get("k"), "t": x.get("t"), "vd": x.get("vd"),
                                 "blank": d.get("blank") or [], "missing": d.get("missing") or d.get("dead") or [], "rows_s": [a.get("s") for a in rows],
                                 "rows_n": d.get("rows_n"), "keys": sorted(d.keys())[:40] if not out["lists"] else None}
        tv = get("data/tradingview.json")
        vrows = []
        for k, v in (tv.get("observations") or tv.get("rows") or tv.get("symbols") or {}).items() if isinstance(tv.get("observations") or tv.get("rows") or tv.get("symbols"), dict) else []:
            if isinstance(v, dict) and v.get("value") is None:
                vrows.append({"s": k, "name": v.get("name") or v.get("description"), "why": v.get("why") or v.get("source") or v.get("status")})
        out["vault_keys"] = sorted(tv.keys())[:40]
        out["vault_blank"] = vrows
        blob = gzip.compress(json.dumps(out).encode())
        allb = set()
        for v in out["lists"].values():
            allb.update(v["blank"] if isinstance(v["blank"], list) else [])
        r.kv(blank_union=len(allb), vault_blank=len(vrows), vault_keys=out["vault_keys"][:20])
        r.ok("dumped %d lists" % len(out["lists"]))
    import base64
    md = ROOT / "aws/ops/reports/latest/ops_10722_missing_dump.md"
    with open(md, "a") as f:
        f.write("\n\n## DATA\n\n```\n" + base64.b64encode(blob).decode() + "\n```\n")


if __name__ == "__main__":
    main()
