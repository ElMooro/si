# 7111 - OpenFIGI's new addresses (2026-12-01): is anything of ours tied to the old ones? 2026-12-01T21:01+00:00 (read-only)

**Status:** success  
**Duration:** 52.1s  
**Finished:** 2026-12-01T21:01:54+00:00  

## Data

| answered_by | engines | failed_checks | http | moved | name_gives | not_read |
|---|---|---|---|---|---|---|
| 69.187.80.14 | 8 | 0 | 200 | False | ["69.187.80.14"] | 4 |

## Log
## 1. The repo

- `21:01:11` 13376 text files read; files that name an address in 69.187.x.x: none
- `21:01:11` ✅ no file of the repo holds any of the four addresses, or any address of OpenFIGI's range
- `21:01:11` every address the code uses for OpenFIGI: {'https://api.openfigi.com/v3/mapping': 8, 'https://api.openfigi.com/v3/search': 2, 'https://www.openfigi.com/docs/figi-allocation-rules.pdf': 2, 'https://www.openfigi.com/about/overview': 1, 'https://www.openfigi.com/api/documentation': 1}
- `21:01:11` ✅ OpenFIGI is reached by its name only (api.openfigi.com), as OpenFIGI recommends
- `21:01:11` engines whose own source names OpenFIGI: ['justhodl-13f-book', 'justhodl-13f-positions', 'justhodl-coverage-gap-report', 'justhodl-fund-owners', 'justhodl-institutions', 'justhodl-provenance-rollup', 'justhodl-provider-catalog', 'justhodl-symbology-master']
## 2. The functions that reach it

- `21:01:21` functions in the account: 939; inside a private network (a VPC): 0 []
- `21:01:21` justhodl-13f-book                  private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `21:01:21` ✅ justhodl-13f-book keeps no address of OpenFIGI in its settings
- `21:01:22` justhodl-13f-positions             private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `21:01:22` ✅ justhodl-13f-positions keeps no address of OpenFIGI in its settings
- `21:01:22` justhodl-coverage-gap-report       private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `21:01:22` ✅ justhodl-coverage-gap-report keeps no address of OpenFIGI in its settings
- `21:01:22` justhodl-fund-owners               private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `21:01:22` ✅ justhodl-fund-owners keeps no address of OpenFIGI in its settings
- `21:01:22` justhodl-institutions              private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `21:01:22` ✅ justhodl-institutions keeps no address of OpenFIGI in its settings
- `21:01:22` justhodl-provenance-rollup         private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `21:01:22` ✅ justhodl-provenance-rollup keeps no address of OpenFIGI in its settings
- `21:01:22` justhodl-provider-catalog          private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `21:01:22` ✅ justhodl-provider-catalog keeps no address of OpenFIGI in its settings
- `21:01:23` justhodl-symbology-master          private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `21:01:23` ✅ justhodl-symbology-master keeps no address of OpenFIGI in its settings
- `21:01:23` ✅ no function that reaches OpenFIGI runs inside a private network: none of them is behind an address rule (none)
## 3. The account's network rules

- `21:01:23` ✅ security groups: 12 read, none names an OpenFIGI address 
- `21:01:23` ✅ network ACLs: 1 read, none names an OpenFIGI address 
- `21:01:23` ✅ prefix lists of our own: 0 read, none names an OpenFIGI address 
- `21:01:23` ✅ route tables: 1 read, none routes an OpenFIGI address apart 
- `21:01:23` NOT READ - network firewalls: ClientError An error occurred (AccessDeniedException) when calling the ListFirewalls operation: User: arn:aws:iam::857687956942:user/github-actions-just
- `21:01:23` NOT READ - web ACL address sets: ClientError An error occurred (AccessDeniedException) when calling the ListIPSets operation: User: arn:aws:iam::857687956942:user/github-actions-justhod
- `21:01:23` NOT READ - DNS forwarding rules and DNS firewall lists: AccessDeniedException An error occurred (AccessDeniedException) when calling the ListResolverRules operation: User: arn:aws:iam::857687956942:user/github-actions-
- `21:01:24` NOT READ - DNS zones: ClientError An error occurred (AccessDenied) when calling the ListHostedZones operation: User: arn:aws:iam::857687956942:user/github-actions-justhodl is
## 4. The parameter store (names and types only; no value is read)

- `21:01:24` parameters named for OpenFIGI: [('/justhodl/openfigi/api-key', 'SecureString')]
- `21:01:24` ✅ the store keeps OpenFIGI's key and nothing that names an address or an endpoint
## 5. What api.openfigi.com answers to, from the runner

- `21:01:24` the name gives: [('69.187.80.14', 'old Mapping / Search')]
- `21:01:24` ONE anonymous mapping request (IBM, no key): answered by 69.187.80.14 (the old address); HTTP 200; 1 rows; first ('INTL BUSINESS MACHINES CORP', 'IBM')
- `21:01:24` ✅ OpenFIGI answers a request made by its name
- `21:01:24` the move has not happened yet (the notice's date is 2026-12-01) from where the runner stands
## 6. The engines' logs, last 36 hours: lines about OpenFIGI that speak of a failure (counts only)

- `21:01:29` justhodl-13f-book                  runs 5; lines naming OpenFIGI 0; of them speaking of an error or a timeout 0
- `21:01:34` justhodl-13f-positions             runs 6; lines naming OpenFIGI 0; of them speaking of an error or a timeout 0
- `21:01:36` justhodl-coverage-gap-report       runs 1; lines naming OpenFIGI 1; of them speaking of an error or a timeout 0
- `21:01:41` justhodl-fund-owners               runs 2; lines naming OpenFIGI 0; of them speaking of an error or a timeout 0
- `21:01:46` justhodl-institutions              runs 2; lines naming OpenFIGI 2; of them speaking of an error or a timeout 0
- `21:01:49` justhodl-provenance-rollup         runs 1; lines naming OpenFIGI 0; of them speaking of an error or a timeout 0
- `21:01:51` justhodl-provider-catalog          runs 1; lines naming OpenFIGI 0; of them speaking of an error or a timeout 0
- `21:01:54` justhodl-symbology-master          runs 1; lines naming OpenFIGI 0; of them speaking of an error or a timeout 0
- `21:01:54` lines that speak of a failure reaching OpenFIGI, all engines: 0
- `21:01:54` the security master OpenFIGI fills (data/13f-security-master.json): written 2026-11-17T03:37+00:00; 0 identities by status {}
- `21:01:54` readings the runner was not allowed: ['network firewalls', 'web ACL address sets', 'DNS forwarding rules and DNS firewall lists', 'DNS zones']
