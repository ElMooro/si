## 1. the stored key's last four characters (encrypted)

**Status:** success  
**Duration:** 12.2s  
**Finished:** 2026-12-23T22:50:24+00:00  

## Data

| curl_at_utc | curl_http | runner_ip |
|---|---|---|
| 2026-12-23T22:50:12+00:00 | 429 | 135.119.239.39 |

## Log
- `22:50:12` stored key length 32
- `22:50:12` last4_enc: 8470eaddbbfc0ba47459e1de5acb5574a4ff2172b49a7498c28dabb9da82767bb6baf62a430c090079df6064ddff5c92671064ea792880dee32f8efceb7da5d9488d1336f73c18e1e10496c7b1b3422b45a4ef756f69649cf90514b5cf9ae6128bc75b7eaf3e89e08413b79b5458fa250d5c91b557fe72c5f7b6b7b2c966c896a1b422b2f53f719b2563d1c74c2e4894da44216f0ba117a2799d2760ad2c7c294e6dea154ff2479cf7e7b8eb13d3a7f9602d4f7a38017529cdeac55f70fcb103c9715a21fbbdc70a2a5e6a119a1fca3c9cc262bb9cddb5a299f9a49423e11b4d22474e6be892af7c5f83b4e2bcdd1932aa5484f78b0ffd07e676280c2d982ca4
## 2. one plain curl request from this runner

- `22:50:12` runs on: GitHub-hosted runner (ubuntu-latest, workflow run-ops-direct), public IP 135.119.239.39; tool: curl 8.18.0 (x86_64-pc-linux-gnu) libcurl/8.18.0 OpenSSL/3.5.5 zlib/1.3.1 brotli/1.2.0 zstd/1.5.7 libidn2/2.3.8 libpsl/0.21.2 libssh2/1.11.1 nghttp2/1.68.0 librtmp/2.3 mit-krb5/1.22.1 OpenLDAP/2.6.13
- `22:50:12` curl request at 2026-12-23T22:50:12+00:00: GET https://data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?qopts.per_page=1&api_key=<KEY>
- `22:50:12` HTTP 429
- `22:50:12` response headers: server: istio-envoy | date: Wed, 23 Dec 2026 22:50:12 GMT | content-type: application/json; charset=utf-8
- `22:50:12` full answer: 
## 3. could the stored key be older, or another account's?

- `22:50:12` parameter /justhodl/nasdaq-datalink/api-key: version 2, last changed 2026-12-15 19:57:54, type SecureString
- `22:50:12`   version 1 set 2026-09-09 03:22:41: a DIFFERENT key, length 20, last4_enc 192245b74e50ac875ec4d97c650be75e8ba33a0373ee235b2a13902cd97d0031aaacfbeb5fbd4c576c80979389fb1bf65e1a2f0a2bc6bce2970bee2e1a345312c5d71daff801b9405380d129ae18871c6095846d9f3a55a6c3547480d8b0e84cabc10f729be9b56dfa61d5f1f803ca04fb2a7f58831481fbaab2b8ec4dcecd722acb60e2a93e8c4eb3607b1f6cac45326f8abfc1db62d1c7a4140c6bb322d565851e96cd9595fd67a006903467b700010f90a984b6d0a268a922596588432d75a8d3ac84d23f48fc964ed70545c8f187c8946f957ff48769c4f2676d366f6fa8488fde2a3d1c79dd1fea3cb7e7d960b365e277e6ab8e91ed7b396f0583119752
- `22:50:12`   version 2 set 2026-12-15 19:57:54: same as today's key
- `22:50:13` other Parameter Store entries naming Nasdaq/Quandl: 0
- `22:50:13` Secrets Manager entries naming Nasdaq/Quandl: 0 []
- `22:50:24` Lambda environment variables naming Nasdaq/Quandl or holding the key: 1
- `22:50:24`   nasdaq-datalink-agent NASDAQ_API_KEY: DIFFERENT value, length 20, last4_enc 5ade53de873f1622d0565261d2f6609434f8e84f0f40eed698525de598fee1b3a6c3944f7835f0afcc4536e749b8e50febd16e5af1357bb4a7fe1a5e40f40b7cdea9bb1b6cd52b0a08f0311c7ba04f99f45b1133219c152ec3a9813947160ddd85b3ce5c27d4bc6fba18a5b496a58dc781d374e112717175de851af66caa3c5bccbe1e665d6b78e5cae1a96484ccaf01589a7b692be0cff14f9542e0daaf1b02bdeebb73e323640d20f5e83bb07e1f5c13a90a52bf2f4b995ee7bc15777bdbfe0b54bdd45fccda623d8e6873ffc749bd07553975ede15cd68647927a7986bd6efa6e8da4320ea98ccd97af1441c970c8dbc40f1dabdf15a72bea9843f173e03e
- `22:50:24` ✅ curl HTTP 429 at 2026-12-23T22:50:12+00:00
