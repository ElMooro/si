# ops 7204 - the engine list in the bucket brought up to the repository's (one object)

**Status:** success  
**Duration:** 0.5s  
**Finished:** 2026-12-03T14:33:34+00:00  

## Data

| documents | documents_added | engines | replaced_version |
|---|---|---|---|
| 1564 | 117 | 945 | FYSZt11b3ilFGhpKfHrh4LfIBUFRDXNT |

## Log
## 1. before (dry-run view: nothing written yet)

- `14:33:34` in the bucket: version FYSZt11b3ilFGhpKfHrh4LfIBUFRDXNT, written 2026-10-17T03:42:17, 3,169,891 B, type application/json, cache max-age=900 | {"generated_at": "2026-10-17T03:42:15.190917+00:00", "schema": "engine-manifest.v3", "engines": 927, "documents": 1457}
- `14:33:34` in the repository: 3,360,205 B, sha256 24d5542ff6b4a79b | {"generated_at": "2026-12-03T14:22:10.745337+00:00", "schema": "engine-manifest.v3", "engines": 945, "documents": 1564}
- `14:33:34` documents the bucket's list lacks: 117 | documents only the bucket's list names: 10
- `14:33:34`     only in the bucket's: data/_council/log.json, data/ai-council.json, data/fleet-audit-history.json, data/fleet-audit-queue.json, data/fleet-audit.json, data/ici-fund-flows.json, data/soma-cusip-status.json, data/warm/ecb/catalog-summary.json, data/warm/ecb/catalog.json.gz, data/warm/nyfed-markets/soma-cusip/_state.json
## 2. the write (the same one run-ops.yml makes)

- `14:33:34` written: version 8KDklZglr4A_eHA8SK.ZklFDBcYOmBuI, 3,360,205 B, read back identical
- `14:33:34` way back: restore version FYSZt11b3ilFGhpKfHrh4LfIBUFRDXNT of data/engine-manifest.json
- `14:33:34` ✅ the bucket's engine list is the repository's
