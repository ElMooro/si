"""ops 10378 - READ-ONLY.  What each still-blank watchlist row really is, from Khalid's own TradingView data already in
the bucket (Khalid Dec 20 16:32 UTC: read what those tickers are supposed to be from his TradingView data):
data/tv-descriptions.json (TradingView descriptions captured by his JustHodl extension), data/tv-sources.json
(TradingView's own source attribution per symbol), data/tv-watchlists.json and data/tv-workbench.json (per-symbol
fields only).  Note text is never read into this report."""
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NOTE_FIELDS = {"note", "notes", "text", "body", "content", "note_text", "brain", "html"}


def main():
    import boto3
    import importlib.util as iu
    from ops_report import report
    spec = iu.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(spec)
    spec.loader.exec_module(A)
    s3 = boto3.client("s3")
    rows = json.loads((ROOT / "aws/ops/STAGED/ops_10378_blank_rows.json").read_text())
    ids = [r[0] for r in rows]
    want = set(ids) | {i.split(":", 1)[-1] for i in ids}

    def get(k):
        try:
            return json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read())
        except Exception as ex:  # noqa: BLE001
            return {"_error": repr(ex)[:200]}
    out = {"desc": {}, "src": {}, "wl": {}, "wb": {}, "shapes": {}}
    with report("ops_10378_tv_meta_for_blanks") as r:
        d = get("data/tv-descriptions.json")
        dd = d.get("descriptions") or {}
        out["shapes"]["descriptions"] = [len(dd), list(dd.items())[:5]]
        for k, v in dd.items():
            if k in want or k.split(":", 1)[-1] in want:
                out["desc"][k] = v
        s = get("data/tv-sources.json")
        ss = s.get("sources") or {}
        out["shapes"]["sources"] = [len(ss), list(ss.items())[:5]]
        for k, v in ss.items():
            if k in want or k.split(":", 1)[-1] in want:
                out["src"][k] = v
        w = get("data/tv-watchlists.json")
        out["shapes"]["watchlists_keys"] = list(w)[:20] if isinstance(w, dict) else type(w).__name__

        def walk(o, depth=0):
            if depth > 6:
                return
            if isinstance(o, dict):
                sym = o.get("symbol") or o.get("s") or o.get("ticker") or o.get("id")
                if isinstance(sym, str) and (sym in want or sym.split(":", 1)[-1] in want):
                    out["wl"].setdefault(sym, {k: v for k, v in o.items() if k not in NOTE_FIELDS and not isinstance(v, (dict, list))})
                for v in o.values():
                    walk(v, depth + 1)
            elif isinstance(o, list):
                for v in o[:20000]:
                    walk(v, depth + 1)
        walk(w)
        b = get("data/tv-workbench.json")
        out["shapes"]["workbench_keys"] = list(b)[:20] if isinstance(b, dict) else type(b).__name__
        tmp = out["wl"]
        out["wl"] = {}
        walk(b)
        out["wb"], out["wl"] = out["wl"], tmp
        r.kv(blank=len(ids), with_description=len(out["desc"]), with_source=len(out["src"]), in_watchlists=len(out["wl"]), in_workbench=len(out["wb"]))
        r.log("shapes: %s" % json.dumps(out["shapes"], default=str)[:2500])
        A.embed(r, "t78", out)
        r.ok("read")


if __name__ == "__main__":
    main()
