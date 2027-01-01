import sys; sys.path[:0] = ["si/aws/lambdas/justhodl-risk-on-off/source", "si/aws/shared"]
import lambda_function as E
for i in ("bisfx:CLP:USD:D", "bisfx:HKD:USD:D"):
    for u in ("/series?id=" + i,):
        try: o = E.http(E.PROXY + u, timeout=90); print(i, str({k: (v if not isinstance(v, (list, dict)) else len(v)) for k, v in o.items()})[:500]); b = o.get("bars") or o.get("obs") or []; print(b[:2], b[-2:], len(b))
        except Exception as ex: print("NO", i, repr(ex)[:200])
