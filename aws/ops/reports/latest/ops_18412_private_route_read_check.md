# ops 18412 - private file route, read only

**Status:** success  
**Duration:** 1.0s  
**Finished:** 2026-12-27T09:52:29+00:00  

## Log
- `09:52:28` risk-sizer with service secret: HTTP 200 
- `09:52:28` risk-sizer with engine pass: HTTP 401 auth required
- `09:52:28` risk-sizer with secret + pass: HTTP 200 
- `09:52:28` portfolio-snapshot with service secret: HTTP 200 
- `09:52:28` portfolio-snapshot with engine pass: HTTP 401 auth required
- `09:52:28` portfolio-snapshot with secret + pass: HTTP 200 
- `09:52:29` portfolio-risk with service secret: HTTP 200 
- `09:52:29` portfolio-risk with engine pass: HTTP 401 auth required
- `09:52:29` portfolio-risk with secret + pass: HTTP 200 
- `09:52:29` portfolio-sizer with service secret: HTTP 404 unknown artifact
- `09:52:29` portfolio-sizer with engine pass: HTTP 401 auth required
- `09:52:29` portfolio-sizer with secret + pass: HTTP 404 unknown artifact
