"""ops 16608 (Khalid Dec 24, found while proving the Sharadar page): the trade journal's and watchlist's own route answered 503 to
everybody, because Cloudflare refuses redirect 'error'. Read-only: status and size, and that a stranger still gets nothing."""
import json
import pathlib
import sys
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))


def main():
    from ops_report import report
    import private_artifact as PA
    tok, bad = PA.service_headers(), []                                   # never printed

    def ask(url, head):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=dict({"User-Agent": "Mozilla/5.0 justhodl-ops"}, **head)), timeout=60) as h:
                return h.status, h.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()

    with report("ops_16608_owner_route_check") as r:
        for q in ("watchlist", "trades", "sharadar/board"):
            u = "https://justhodl-data-proxy.raafouis.workers.dev/owner-api/" + q
            (c, b), (c2, b2) = ask(u, tok), ask(u, {})
            good = c == 200 and isinstance(json.loads(b or b"null"), dict) and c2 == 401 and len(b2) < 400
            (r.ok if good else r.fail)("%s: our own service %s (%d bytes), a stranger %s" % (q, c, len(b), c2))
            if not good:
                bad.append(q)
        fake = "Bearer " + "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJub2JvZHkifQ.bm90LWEtc2lnbmF0dXJl"      # nobody's: a working check says 401
        c, b = ask("https://api.justhodl.ai/ai/status", {"Authorization": fake, "Origin": "https://justhodl.ai"})
        r.log("the AI page's own sign-in check, asked with a made-up token: %s (401 = it checks, 503 = it cannot reach the sign-in service)" % c)
        r.kv(problems=len(bad))
        if bad:
            sys.exit(1)


main()
