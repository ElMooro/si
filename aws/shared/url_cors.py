"""One answer to "may this page read me", not two.

An engine's own web address (Lambda function URL) that is set up for browsers already names the site in its answer. When the
code names it as well the browser sees two and refuses the whole answer: on Dec 22 2026 the tax plan, the wealth plan, options
flow and the on-demand half of the stock research page got nothing for that reason, though each engine answered correctly.
`once` takes the code's copy out when, and only when, the request came through such an address."""
import functools


def through_url(event):
    ctx = event.get("requestContext") if isinstance(event, dict) else None
    return isinstance(ctx, dict) and ".lambda-url." in str(ctx.get("domainName") or "")


def once(handler):
    @functools.wraps(handler)
    def wrapped(event=None, context=None):
        out = handler(event, context)
        if through_url(event) and isinstance(out, dict) and isinstance(out.get("headers"), dict):
            out = {**out, "headers": {k: v for k, v in out["headers"].items() if not str(k).lower().startswith("access-control-")}}
        return out
    return wrapped
