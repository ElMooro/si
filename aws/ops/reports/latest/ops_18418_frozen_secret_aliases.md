# ops 18418 - frozen versions with the old service secret

**Status:** success  
**Duration:** 85.8s  
**Finished:** 2026-12-27T11:14:35+00:00  

## Data

| aliases_checked | left_listed | moved |
|---|---|---|
| 12 | 1 | 1 |

## Log
- `11:14:11` ✅ justhodl-portfolio-snapshot:live moved from version 24 to 25 (same code, current secret). UNDO: update_alias FunctionVersion=24
- `11:14:18` ⚠ justhodl-risk-sizer:live (version 7) holds the old secret; $LATEST differs in code - left as is
