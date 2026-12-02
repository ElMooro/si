"""The entry point of this engine: Massive's stand-in is put in place, then the engine's own handler answers.

The engine's own file belongs to other lanes' ledgers and is not edited.  While Massive answers, nothing changes.  When
it refuses (HTTP 401 / 402 / 403) or is switched off, the same request is answered from the warehouse, in Massive's own
envelope (aws/shared/massive_standin.py; a request that module's rules leave alone still goes to Massive).

To take the door out: config.json's handler back to lambda_function.lambda_handler.
"""
try:
    import massive_standin
    massive_standin.install()
except Exception as _exc:  # noqa: BLE001 - the engine starts whatever happens here
    print("[massive-door] the stand-in is not in place: %s" % str(_exc)[:120])

import lambda_function  # noqa: E402


def lambda_handler(event, context):
    return lambda_function.lambda_handler(event, context)
