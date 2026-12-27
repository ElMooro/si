- `15:04:21` 5185 rows, left out: {'not its own answer, or not checked': 2126, 'on a trial or exam shelf': 545}
- `15:04:21` problems: {'python': 334, 'hard': 68}
**Status:** success  
**Duration:** 14.8s  
**Finished:** 2026-12-27T15:04:21+00:00  

## Data

| added | library |
|---|---|
| 402 | 402 |

## Log
- `15:04:21` [{"id": "mb/python/511", "kind": "python", "words": "Write a python function to find minimum sum of factors of a given number.", "ask": "Write this Python function.\n\n```python\ndef find_Min_Sum(num):\n    \"\"\"\n    Write a python function to find minimum sum of factors of a given number.\n    >>> find_Min_Sum(12)\n    7\n    >>> find_Min_Sum(105)\n    15\n    >>> find_Min_Sum(2)\n    2\n    \"\"\"\n```\nKeep its name and its parameters. Give the whole function in one Python code block, without examples or a main program.", "answer": "```python\ndef find_Min_Sum(N): \n    # Base case \n    if (N <= 1): \n        return N \n    # Minimum sum of factors of N \n    minSum = N \n    # Loop through possible factors \n    i = 2\n    while (i * i <= N): \n        # If i is a factor of N \n        if (N % i == 0): \n            # Recursively find the sum of factors of N/i and N/i \n            minSum = min(minSum, i + find_Min_Sum(N // i)) \n        i += 1\n    return minSum\n```", "tries": 1, "day": "2026-09-21", "by": "september"}]
