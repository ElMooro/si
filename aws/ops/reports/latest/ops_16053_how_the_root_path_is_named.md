- `16:02:06` the root itself: / implicitDeny, (none) allowed, /toy allowed, /toy/a allowed, /ours allowed, /ours/a allowed
- `16:02:07` root, any region: / implicitDeny, (none) allowed, /toy allowed, /toy/a allowed, /ours allowed, /ours/a allowed
**Status:** success  
**Duration:** 2.0s  
**Finished:** 2026-12-30T16:02:08+00:00  

## Log
- `16:02:07` without the slash: / implicitDeny, (none) explicitDeny, /toy allowed, /toy/a allowed, /ours allowed, /ours/a allowed
- `16:02:07` both: / implicitDeny, (none) explicitDeny, /toy allowed, /toy/a allowed, /ours allowed, /ours/a allowed
- `16:02:08` all but toy: / implicitDeny, (none) explicitDeny, /toy allowed, /toy/a allowed, /ours explicitDeny, /ours/a explicitDeny
- `16:02:08` everything: / implicitDeny, (none) explicitDeny, /toy explicitDeny, /toy/a explicitDeny, /ours explicitDeny, /ours/a explicitDeny
