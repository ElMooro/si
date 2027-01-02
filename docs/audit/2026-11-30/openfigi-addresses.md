# OpenFIGI's new API addresses - 2026-11-30

Khalid forwarded OpenFIGI's notice ("Update this"): from 2026-12-01 the Mapping / Search API answers at 69.187.80.97
(was 69.187.80.14) and the Filter API at 69.187.27.102 (was 69.187.27.14). OpenFIGI asks clients to reach it by its
name, `api.openfigi.com`, and not to store or allow-list addresses.

## What was read (ops 7111, read-only, 19:31 UTC)

- The repo, 13,339 text files: no file holds any of the four addresses or any address in 69.187.x.x. Every address the
  code uses is a name: `https://api.openfigi.com/v3/mapping` and `/v3/search` (the shared client `aws/shared/openfigi.py`
  and `justhodl-13f-positions`).
- Eight engines name OpenFIGI in their source (13f-book, 13f-positions, symbology-master, institutions, fund-owners,
  coverage-gap-report, provenance-rollup, provider-catalog). None runs inside a private network: of the account's 937
  functions, 0 are in a VPC, so no security group, network ACL, network firewall or DNS rule stands between them and
  OpenFIGI. None keeps an address in its settings.
- 12 security groups, 1 network ACL, 1 route table, no prefix list of our own: none names an OpenFIGI address.
- The parameter store keeps OpenFIGI's key (`/justhodl/openfigi/api-key`, a SecureString; not read) and nothing that
  names an address or an endpoint.
- From the runner, the name gave 69.187.27.14 and one anonymous request was answered there with HTTP 200: the move had
  not happened yet.
- No line in the eight engines' logs of the last 36 hours speaks of a failure reaching OpenFIGI.

Not read (the runner's user is not allowed): network firewalls, web ACL address sets, DNS forwarding rules, DNS zones.
The first, third and fourth act only on traffic of a private network, which no function is in; a web ACL address set
filters requests coming in, not requests going out.

## What was changed

Nothing: there was no address to update. ops 7111 is run again after the move to see the new addresses answer.

## 2026-12-02 13:02 UTC - the move has happened (ops 7111, read-only, last scheduled check)

- `api.openfigi.com` now gives 69.187.27.102, one of the two new addresses in the notice (on 2026-12-01 21:01 UTC it
  still gave the old 69.187.80.14).
- One anonymous mapping request made by name was answered by that address: HTTP 200, one row (IBM).
- The eight engines' logs of the last 36 hours: 0 lines that speak of a failure reaching OpenFIGI.
- Nothing of ours was changed and nothing needs changing. No further check is scheduled.
