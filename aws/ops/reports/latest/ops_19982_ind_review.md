- `18:17:19` installing playwright
- `18:17:39` before: {"uo": {"i": "uo", "lines": [["", 14344, 1798675200, 58.2238]], "words": "58.22"}, "adx": {"i": "adx", "lines": [["+DI", 14345, 1798675200, 24.7875], ["-DI", 14345, 1798675200, 33.8157], ["ADX", 14345, 1798675200, 20.9824], ["", 14372, 1798675200, 20]], "words": "ADX 21.0  +DI 24.8  \u2212DI 33.8"}, "atr": {"i": "atr", "lines": [["", 14359, 1798675200, 101.508]], "words": "101.51"}}
**Status:** failure  
**Duration:** 333.0s  
**Finished:** 2027-01-01T18:22:48+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19982_ind_review.py", line 257, in <module>
    br.close()
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/sync_api/_generated.py", line 1356, in close
    self._sync(self._impl_obj.close(reason=reason))
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/_sync_base.py", line 125, in _sync
    return task.result()
           ^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/browser.py", line 451, in close
    raise e
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/browser.py", line 446, in close
    await self._channel.close(reason=reason, timeout=NO_TIMEOUT)
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 159, in _call
    result = owner._wrap_api_call(func, ApiCallOptions(internal=is_internal))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 348, in _wrap_api_call
    awaitable = zone.run(lambda: func(api_zone))
                ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/utils/zones.py", line 49, in run
    return func()
           ^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 348, in <lambda>
    awaitable = zone.run(lambda: func(api_zone))
                                 ^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/channel_owner.py", line 142, in func
    return owner._connection.send_message_to_server(
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/connection.py", line 223, in send_message_to_server
    raise error
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/event_emitter.py", line 113, in on_done
    self._handle_listener_error(type, e)
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/event_emitter.py", line 122, in _handle_listener_error
    raise error
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/browser_context.py", line 407, in _on_route
    handled = await route_handler.handle(route)
              ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/network.py", line 1278, in handle
    return await self._saved_zone.run_async(lambda: self._handle_impl(route))
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/utils/zones.py", line 58, in run_async
    return await func()
           ^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/network.py", line 1299, in _handle_impl
    raise e
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/network.py", line 1284, in _handle_impl
    return await self._handle_internal(route)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/network.py", line 1335, in _handle_internal
    result = await run_in_greenlet(
             ^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/_greenlets.py", line 82, in body
    future.set_result(func())
                      ^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/network.py", line 1336, in <lambda>
    RouteGreenlet, lambda: handler(route, route.request)
                           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/_impl_to_api_mapping.py", line 166, in wrapper_func
    return handler(
           ^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19982_ind_review.py", line 245, in <lambda>
    ctx.route(re.compile(r"justhodl\.ai/" + f), lambda route, _t=txt: route.fulfill(status=200, content_type="text/html", body=_t))
                                                                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/sync_api/_generated.py", line 22978, in fulfill
    self._sync(
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/_sync_base.py", line 125, in _sync
    return task.result()
           ^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/network.py", line 547, in fulfill
    await self._handle_route(callback)
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/network.py", line 556, in _handle_route
    raise e
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/network.py", line 552, in _handle_route
    await callback()
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/network.py", line 537, in callback
    await self._inner_fulfill(
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/playwright/_impl/network.py", line 603, in _inner_fulfill
    length = len(body)
             ^^^^^^^^^
TypeError: object of type 'Request' has no len()

```

## Data

| mode | not_live_yet | trial_branch |
|---|---|---|
| early | jh-chart-labels.js, jh-chart-engine.js, jh-chart-more.js, jh-chart-ind-record.js, jh-fred-ui.js, jh-chart-dock-plus.js | True |

## Log
- `18:17:49` after: {"uo": {"i": "uo", "lines": [["", 14344, 1798675200, 58.2238], ["OB", 14372, 1798675200, 70], ["OS", 14372, 1798675200, 30]], "words": "58.22"}, "adx": {"i": "adx", "lines": [["+DI", 14345, 1798675200, 24.7875], ["-DI", 14345, 1798675200, 33.8157], ["ADX", 14345, 1798675200, 20.9824], ["", 14372, 1798675200, 20]], "words": "ADX 21.0  +DI 24.8  \u2212DI 33.8"}, "atr": {"i": "atr", "lines": [["", 14359, 1798675200, 108.242]], "words": "108.24"}}
- `18:17:49` PASS Ultimate Oscillator reads between 15 and 85: [['', 14344, 1798675200, 58.2238]]
- `18:17:54` PASS S&P 500 xstr: -1.9%, above 21 of 100 past days · rough months more likely, [['', 14372, 1798675200, 0], ['', 13673, 1798675200, -10.3482], ['', 13673, 1798675200, 14.6575], ['From the', 14173, 1798675200, -1.87942]]
- `18:17:54` PASS S&P 500 xsmi: 66.0, [['', 14372, 1798675200, 40], ['', 14372, 1798675200, -40], ['', 14350, 1798675200, 53.2264], ['SMI', 14359, 1798675200, 66.0363]]
- `18:17:54` PASS S&P 500 xrvix: 40.7, [['', 14372, 1798675200, 60], ['', 14372, 1798675200, 40], ['', 14350, 1798675200, 40.6553]]
- `18:17:59` PASS S&P 500 xyz: 15.7% a year, closes alone 20.6%, [['Closes', 14352, 1798675200, 20.5886], ['', 14352, 1798675200, 15.6742]]
- `18:17:59` PASS S&P 500 xcta: -0.31 short · rough months more likely, [['', 14372, 1798675200, 0.3], ['', 14372, 1798675200, 0], ['', 14372, 1798675200, -0.3], ['', 14025, 1798675200, -0.305175]]
- `18:18:57` windows of the S&P 500 chart without a line (180 looked at): xbeta: loading… | xcarry: loading… | xvrp: loading… | xcorr: loading… | xpick: GSPC is not ranked: the picking models rank S&P 500 members (ETFs, countries, commodities and bonds are on /pick-models.html) | xrgm: loading…
- `18:18:57` slow: none
- `18:19:38` PASS 116 studies on the price chart paint without an error []
- `18:19:50` PASS settings: the 50-day on closes and on middles differ, ATR shows its 14 and no source: [7377.743583984375, 7382.516806640625, 'hl2', 'none', '14']
- `18:19:52` PASS the list carries a chip per scored study: [37, 'No edge'] [49, 'No edge,Falls follow,Warns of falls,Better forecast']
- `18:19:52` PASS the question mark holds the record: On the S&P 500, three months after it crosses up under 20: +1.6% in 1996-2010 and +6.1% since 2011 (100 and 74 times). After the opposite: +1.9% in 1996-2010 and +2.4% since 2011 (225 and 298 times). 
- `18:19:52` PASS desktop S&P 500: no script errors []
- `18:20:05` PASS NVDA total return with its dividends differs from the price: 33.6% a year, no dividends on file [['', 7016, 1798675200, 328774], ['', 7016, 1798675200, 100]]
- `18:20:05` PASS NVDA season window: this year -27.7%, usual by now +53.8%
- `18:20:06` PASS NVDA: no script errors []
- `18:20:38` on free data (23): btc_exchange_netflow 2026-12-31 n5731 | btc_exchange_inflow 2026-12-31 n5731 | btc_exchange_outflow 2026-12-31 n5731 | btc_exchange_reserve 2026-12-31 n5731 | btc_exchange_supply_ratio 2026-12-31 n5731 | btc_mvrv 2026-12-31 n6011 | btc_nupl 2026-12-31 n6011 | btc_realized_price 2026-12-31 n6011 | btc_puell 2026-12-31 n5647 | btc_stock_to_flow 2026-12-31 n6537 | btc_tx_count 2026-12-31 n6572 | btc_addresses_active 2026-12-31 n6572 | btc_fees_total 2026-12-31 n6572 | btc_fees_tx_mean 2026-12-31 n6314 | btc_hashrate 2026-12-31 n6566 | btc_supply_total 2026-12-31 n6572 | eth_exchange_netflow 2026-12-31 n4173 | eth_exchange_inflow 2026-12-31 n4173 | eth_exchange_outflow 2026-12-31 n4173 | eth_exchange_reserve 2026-12-31 n4173 | eth_addresses_active 2026-12-31 n4173 | eth_tx_count 2026-12-31 n4173 | eth_mvrv 2026-12-31 n4164
- `18:20:38` still the old history (32): btc_exchange_addr_in 2026-11-24 n511 | btc_mpi 2026-11-23 n510 | btc_whale_ratio 2026-11-23 n510 | btc_fund_flow_ratio 2026-11-23 n510 | btc_stablecoins_ratio 2026-11-24 n511 | btc_sopr 2026-11-23 n510 | btc_sopr_ratio 2026-11-23 n510 | btc_ssr 2026-11-23 n439 | btc_nvt 2026-11-23 n510 | btc_nvt_golden 2026-11-23 n510 | btc_nvm 2026-11-23 n510 | btc_miner_netflow 2026-11-24 n511 | btc_miner_outflow 2026-11-24 n511 | btc_miner_reserve 2026-11-24 n511 | btc_blockreward 2026-11-23 n510 | btc_difficulty 2026-11-23 n510 | btc_utxo_count 2026-11-23 n510 | btc_velocity 2026-11-23 n510 | btc_tokens_transferred 2026-11-23 n510 | btc_open_interest 2026-11-23 n510 | btc_funding_rates 2026-11-23 n510 | btc_liquidations 2026-11-23 n510 | btc_taker_ratio 2026-11-23 n510 | btc_coinbase_premium 2026-11-23 n510 | eth_open_interest 2026-11-23 n510 | eth_funding_rates 2026-11-23 n510 | stablecoin_exchange_reserve 2026-11-23 n510 | stablecoin_exchange_netflow 2026-11-23 n510 | stablecoin_exchange_inflow 2026-11-23 n516 | stablecoin_exchange_outflow 2026-11-23 n516 | stablecoin_supply_total 2026-11-23 n510 | usdc_exchange_reserve 2026-11-23 n509
- `18:20:38` PASS 23 on-chain windows are current again
- `18:20:38` new over old on the same days (days, middle, lowest and highest tenth): {"btc_exchange_netflow": [511, 0.6749, -1.771, 3.326], "eth_exchange_netflow": [510, 0.8941, -0.9541, 2.822], "btc_exchange_inflow": [511, 0.8101, 0.6272, 1.064], "eth_exchange_inflow": [510, 0.2549, 0.1925, 0.3504], "btc_exchange_outflow": [511, 0.8415, 0.6504, 1.168], "eth_exchange_outflow": [510, 0.2686, 0.1973, 0.362], "btc_exchange_reserve": [511, 0.9308, 0.9212, 0.9839], "eth_exchange_reserve": [510, 1.048, 1.015, 1.062], "btc_exchange_supply_ratio": [511, 0.9308, 0.9212, 0.9833], "btc_mvrv": [510, 1, 0.9987, 1.001], "btc_nupl": [510, 1, 0.9975, 1.005], "btc_realized_price": [510, 0.9997, 0.999, 1], "btc_puell": [510, 1.004, 0.9891, 1.018], "btc_stock_to_flow": [510, 0.002732, 0.002423, 0.003084], "btc_tx_count": [510, 1, 0.9871, 1.012], "eth_tx_count": [510, 1, 1, 1], "btc_addresses_active": [510, 0.9987, 0.9776, 1.021], "eth_addresses_active": [510, 1.833, 1.555, 2.416], "btc_fees_total": [510, 144.2, 125.9, 163.1], "btc_fees_tx_mean": [510, 1.001, 0.9217, 1.087], "btc_hashrate": [510, 0.001, 0.001, 0.001], "btc_supply_total": [510, 44380, 39250, 50580]}
- `18:20:41` PASS Bitcoin: no script errors []
- `18:20:53` FAIL a currency says it has no volume: {'mfi': '', 'cmf': '', 'obv': 'Unavailable', 'xyz': '5.7% a year, closes alone 7.0%', 'xcta': '-0.85 short · rough months more likely'}
- `18:20:53` PASS EURUSD: no script errors []
- `18:21:04` PASS phone: {'xstr': '-31.7%, above 8 of 100 past days · rough months more likely', 'uo': '51.73'}
- `18:21:05` PASS phone: no script errors []
- `18:21:17` 5 minutes: {'hv': '15.10', 'atr': '0.11', 'htrsi': 'not enough bars at this interval'}
- `18:21:17` PASS 5 minutes: no script errors []
- `18:21:17` chart-pro.html: trial, the tag is put in here
- `18:22:48` FAIL stopped: Page.goto: Timeout 90000ms exceeded.
Call log:
  - navigating to "https://justhodl.ai/chart-pro.html?s=SPY", waiting until "domcontentloaded"

