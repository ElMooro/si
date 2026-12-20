- `17:03:27` 2/providers -> HTTP 500 b'{"_meta":{"version":"22.1.17"},"message":"500 Internal Server Error: The server encountered an internal error and was unable to complete your request. Either the server is overloaded or there is an error in the application."}'
- `17:03:27` 2/search?q=finland -> HTTP 500 b'{"_meta":{"version":"22.1.17"},"message":"500 Internal Server Error: The server encountered an internal error and was unable to complete your request. Either the server is overloaded or there is an error in the application."}'
**Status:** success  
**Duration:** 5.8s  
**Finished:** 2026-12-20T17:03:32+00:00  

## Log
- `17:03:28` 2/search?q=Finland+Export+Prices -> HTTP 500 b'{"_meta":{"version":"22.1.17"},"message":"500 Internal Server Error: The server encountered an internal error and was unable to complete your request. Either the server is overloaded or there is an error in the application."}'
- `17:03:29` 2/search?q=Finland%20Export%20Prices&limit=8 -> HTTP 500 b'{"_meta":{"version":"22.1.17"},"message":"500 Internal Server Error: The server encountered an internal error and was unable to complete your request. Either the server is overloaded or there is an error in the application."}'
- `17:03:29` 2/search?q=export+prices+finland&limit=5&offset=0 -> HTTP 500 b'{"_meta":{"version":"22.1.17"},"message":"500 Internal Server Error: The server encountered an internal error and was unable to complete your request. Either the server is overloaded or there is an error in the application."}'
- `17:03:30` 2/series?q=finland+export+prices&limit=3&observations=1 -> HTTP 400 b'{"_meta":{"args":{"limit":["3"],"observations":["1"],"q":["finland export prices"]},"version":"22.1.17"},"message":"Invalid value {\'q\': \'finland export prices\', \'limit\': \'3\', \'observations\': \'1\'} (dict): additional properties: [\'q\']"}'
- `17:03:30` 2/series/Eurostat?q=finland+export+prices&limit=3 -> HTTP 404 b'{"_meta":{"version":"22.1.17"},"message":"404 Not Found: The requested URL was not found on the server. If you entered the URL manually please check your spelling and try again."}'
- `17:03:31` 2/series/IMF/IFS?q=finland&limit=2&observations=1 -> HTTP 500 b'{"_meta":{"version":"22.1.17"},"message":"500 Internal Server Error: The server encountered an internal error and was unable to complete your request. Either the server is overloaded or there is an error in the application."}'
- `17:03:31` 2/datasets/BCEAO?limit=5 -> HTTP 500 b'{"_meta":{"version":"22.1.17"},"message":"500 Internal Server Error: The server encountered an internal error and was unable to complete your request. Either the server is overloaded or there is an error in the application."}'
- `17:03:32` 2/providers/BCEAO -> HTTP 500 b'{"_meta":{"version":"22.1.17"},"message":"500 Internal Server Error: The server encountered an internal error and was unable to complete your request. Either the server is overloaded or there is an error in the application."}'
- `17:03:32` 2/series/BCEAO?q=niger&limit=3 -> HTTP 404 b'{"_meta":{"version":"22.1.17"},"message":"404 Not Found: The requested URL was not found on the server. If you entered the URL manually please check your spelling and try again."}'
- `17:03:32` ✅ probed 11 forms
