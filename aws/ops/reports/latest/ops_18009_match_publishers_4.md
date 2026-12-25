
**Status:** failure  
**Duration:** 2.4s  
**Finished:** 2026-12-25T00:42:46+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_18009_match_publishers_4.py", line 30, in main
    left = set(build_map.main([L / "ops_18006_match_publishers_2.md", L / "ops_18008_match_publishers_3.md", L / "ops_18004_match_world.md"]))
               ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/scripts/direct_sources/build_map.py", line 127, in main
    x = {"f": r["f"], "s": r["s"], "p": who(r["f"]), "n": (u[-1] or r["name"])[:90], "u": int(u[1] or 0) + int(u[2] or 0)}
                                        ^^^^^^^^^^^
  File "/home/runner/work/si/si/scripts/direct_sources/build_map.py", line 87, in who
    return PUBLISHER.get(f) or PUBLISHER.get(kind) or PUBLISHER_X[kind]
                                                      ~~~~~~~~~~~^^^^^^
KeyError: 'boj'

```

## Log

