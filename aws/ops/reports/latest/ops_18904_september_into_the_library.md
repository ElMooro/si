- `15:07:01` 5185 rows, left out: {'on a trial or exam shelf': 637, 'not checked, or too long': 11}
- `15:07:01` problems: {'python, its own answer': 334, 'hard, a published answer': 1468, 'hard, its own answer': 68, 'python, a published answer': 38}
**Status:** success  
**Duration:** 12.6s  
**Finished:** 2026-12-27T15:07:01+00:00  

## Data

| added | library |
|---|---|
| 1506 | 1908 |

## Log
- `15:07:01` [{"id": "mb/python/519", "kind": "python", "words": "Write a function to calculate volume of a tetrahedron.", "ask": "Write this Python function.\n\n```python\ndef volume_tetrahedron(num):\n\t\"\"\"\n\tWrite a function to calculate volume of a tetrahedron.\n\t>>> volume_tetrahedron(10)\n\t117.85\n\t>>> volume_tetrahedron(15)\n\t397.75\n\t>>> volume_tetrahedron(20)\n\t942.81\n\t\"\"\"\n```\nKeep its name and its parameters. Give the whole function in one Python code block, without examples or a main program.", "answer": "```python\nimport math\ndef volume_tetrahedron(num):\n\tvolume = (num ** 3 / (6 * math.sqrt(2)))\n\treturn round(volume, 2)\n```", "tries": 1, "day": "2026-09-21", "by": "september", "own": false}]
