# 7111 - OpenFIGI's new addresses (2026-12-01): is anything of ours tied to the old ones? 2026-12-02T13:02+00:00 (read-only)

**Status:** success  
**Duration:** 54.3s  
**Finished:** 2026-12-02T13:02:55+00:00  

## Data

| answered_by | engines | failed_checks | http | moved | name_gives | not_read |
|---|---|---|---|---|---|---|
| 69.187.27.102 | 8 | 0 | 200 | True | ["69.187.27.102"] | 4 |

## Log
## 1. The repo

- `13:02:07` 13413 text files read; files that name an address in 69.187.x.x: none
- `13:02:07` ✅ no file of the repo holds any of the four addresses, or any address of OpenFIGI's range
- `13:02:07` every address the code uses for OpenFIGI: {'https://api.openfigi.com/v3/mapping': 8, 'https://api.openfigi.com/v3/search': 2, 'https://www.openfigi.com/docs/figi-allocation-rules.pdf': 2, 'https://www.openfigi.com/about/overview': 1, 'https://www.openfigi.com/api/documentation': 1}
- `13:02:07` ✅ OpenFIGI is reached by its name only (api.openfigi.com), as OpenFIGI recommends
- `13:02:07` engines whose own source names OpenFIGI: ['justhodl-13f-book', 'justhodl-13f-positions', 'justhodl-coverage-gap-report', 'justhodl-fund-owners', 'justhodl-institutions', 'justhodl-provenance-rollup', 'justhodl-provider-catalog', 'justhodl-symbology-master']
## 2. The functions that reach it

- `13:02:18` functions in the account: 940; inside a private network (a VPC): 0 []
- `13:02:18` justhodl-13f-book                  private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `13:02:18` ✅ justhodl-13f-book keeps no address of OpenFIGI in its settings
- `13:02:18` justhodl-13f-positions             private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `13:02:18` ✅ justhodl-13f-positions keeps no address of OpenFIGI in its settings
- `13:02:19` justhodl-coverage-gap-report       private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `13:02:19` ✅ justhodl-coverage-gap-report keeps no address of OpenFIGI in its settings
- `13:02:19` justhodl-fund-owners               private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `13:02:19` ✅ justhodl-fund-owners keeps no address of OpenFIGI in its settings
- `13:02:19` justhodl-institutions              private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `13:02:19` ✅ justhodl-institutions keeps no address of OpenFIGI in its settings
- `13:02:19` justhodl-provenance-rollup         private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `13:02:19` ✅ justhodl-provenance-rollup keeps no address of OpenFIGI in its settings
- `13:02:19` justhodl-provider-catalog          private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `13:02:19` ✅ justhodl-provider-catalog keeps no address of OpenFIGI in its settings
- `13:02:20` justhodl-symbology-master          private network: no; settings named for OpenFIGI: none; settings holding an address: none
- `13:02:20` ✅ justhodl-symbology-master keeps no address of OpenFIGI in its settings
- `13:02:20` ✅ no function that reaches OpenFIGI runs inside a private network: none of them is behind an address rule (none)
## 3. The account's network rules

- `13:02:20` ✅ security groups: 12 read, none names an OpenFIGI address 
- `13:02:20` ✅ network ACLs: 1 read, none names an OpenFIGI address 
- `13:02:20` ✅ prefix lists of our own: 0 read, none names an OpenFIGI address 
- `13:02:20` ✅ route tables: 1 read, none routes an OpenFIGI address apart 
- `13:02:21` NOT READ - network firewalls: ClientError An error occurred (AccessDeniedException) when calling the ListFirewalls operation: User: arn:aws:iam::857687956942:user/github-actions-just
- `13:02:21` NOT READ - web ACL address sets: ClientError An error occurred (AccessDeniedException) when calling the ListIPSets operation: User: arn:aws:iam::857687956942:user/github-actions-justhod
- `13:02:21` NOT READ - DNS forwarding rules and DNS firewall lists: AccessDeniedException An error occurred (AccessDeniedException) when calling the ListResolverRules operation: User: arn:aws:iam::857687956942:user/github-actions-
- `13:02:21` NOT READ - DNS zones: ClientError An error occurred (AccessDenied) when calling the ListHostedZones operation: User: arn:aws:iam::857687956942:user/github-actions-justhodl is
## 4. The parameter store (names and types only; no value is read)

- `13:02:21` parameters named for OpenFIGI: [('/justhodl/openfigi/api-key', 'SecureString')]
- `13:02:21` ✅ the store keeps OpenFIGI's key and nothing that names an address or an endpoint
## 5. What api.openfigi.com answers to, from the runner

- `13:02:22` the name gives: [('69.187.27.102', 'new Filter')]
- `13:02:22` ONE anonymous mapping request (IBM, no key): answered by 69.187.27.102 (the NEW address); HTTP 200; 1 rows; first ('INTL BUSINESS MACHINES CORP', 'IBM')
- `13:02:22` ✅ OpenFIGI answers a request made by its name
- `13:02:22` the move has happened from where the runner stands
## 6. The engines' logs, last 36 hours: lines about OpenFIGI that speak of a failure (counts only)

- `13:02:26` justhodl-13f-book                  runs 2; lines naming OpenFIGI 0; of them speaking of an error or a timeout 0
- `13:02:30` justhodl-13f-positions             runs 4; lines naming OpenFIGI 0; of them speaking of an error or a timeout 0
- `13:02:35` justhodl-coverage-gap-report       runs 2; lines naming OpenFIGI 2; of them speaking of an error or a timeout 0
- `13:02:37` justhodl-fund-owners               runs 1; lines naming OpenFIGI 0; of them speaking of an error or a timeout 0
- `13:02:42` justhodl-institutions              runs 2; lines naming OpenFIGI 1; of them speaking of an error or a timeout 0
- `13:02:47` justhodl-provenance-rollup         runs 2; lines naming OpenFIGI 0; of them speaking of an error or a timeout 0
- `13:02:51` justhodl-provider-catalog          runs 1; lines naming OpenFIGI 0; of them speaking of an error or a timeout 0
- `13:02:54` justhodl-symbology-master          runs 2; lines naming OpenFIGI 0; of them speaking of an error or a timeout 0
- `13:02:54` lines that speak of a failure reaching OpenFIGI, all engines: 0
- `13:02:55` the security master OpenFIGI fills (data/13f-security-master.json): written 2026-11-17T03:37+00:00; 0 identities by status {}
- `13:02:55` readings the runner was not allowed: ['network firewalls', 'web ACL address sets', 'DNS forwarding rules and DNS firewall lists', 'DNS zones']
