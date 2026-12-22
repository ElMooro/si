## before

**Status:** success  
**Duration:** 84.9s  
**Finished:** 2026-12-22T05:47:22+00:00  

## Data

| before | fails | restored | second_before_first | second_before_script_errors | second_kept_first | second_kept_script_errors | second_restored_first | second_restored_script_errors | second_saved_first | second_saved_script_errors | second_update_first | second_update_script_errors | update |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| {'ready': True, 'bars': 99, 'box': {'pro': True, 'x': 45, 'y': 239.59375, 'w': 1394, 'h': 420.3125, 'vh': 900, 'n': 1, 'v': '', 'dv': '', 'k': '1.0.0'}, 'v': '', 'dv': '', 'k': '1.0.0'} |  |  |  |  |  |  |  |  |  |  |  |  |  |
|  |  |  | [] | 0 |  |  |  |  |  |  |  |  |  |
|  |  |  |  |  |  |  |  |  |  |  |  |  | {'ready': True, 'bars': 99, 'box': {'pro': True, 'x': 45, 'y': 239.59375, 'w': 1394, 'h': 420.3125, 'vh': 900, 'n': 8529, 'v': '2.0.0', 'dv': '1.0.0', 'k': '1.1.0'}, 'v': '2.0.0', 'dv': '1.0.0', 'k': '1.1.0'} |
|  |  |  |  |  |  |  |  |  |  |  | [] | 0 |  |
|  |  | {'ready': True, 'bars': 99, 'box': {'pro': True, 'x': 45, 'y': 239.59375, 'w': 1394, 'h': 420.3125, 'vh': 900, 'n': 8529, 'v': '2.1.0', 'dv': '1.1.0', 'k': '1.1.0'}, 'v': '2.1.0', 'dv': '1.1.0', 'k': '1.1.0'} |  |  |  |  |  |  |  |  |  |  |  |
|  |  |  |  |  |  |  | [] | 0 |  |  |  |  |  |
|  |  |  |  |  |  |  |  |  | [] | 0 |  |  |  |
|  |  |  |  |  | [] | 0 |  |  |  |  |  |  |  |
|  | [] |  |  |  |  |  |  |  |  |  |  |  |  |

## Log
- `05:46:10` ✅ second_before: fib is placed [{"id": "dmxya6cce0", "k": "fib", "pts": [{"t": 1771891200, "p": 670.7326324259737}, {"t": 1780358400, "p": 769.0968074559154}]}]
- `05:46:12` ✅ second_before: fibext is placed [{"id": "dmxya6dsp1", "k": "fibx", "pts": [{"t": 1769731200, "p": 680.100649095492}, {"t": 1775001600, "p": 755.044782451638}, {"t": 1779753600, "p": 708.2046991040468}]}]
- `05:46:14` ✅ second_before: fibfan is placed [{"id": "dmxya6fi82", "k": "ffan", "pts": [{"t": 1771286400, "p": 670.7326324259737}, {"t": 1779753600, "p": 740.9927574473606}]}]
- `05:46:16` ✅ second_before: fibtz is placed [{"id": "dmxya6gvb3", "k": "ftz", "pts": [{"t": 1770336000, "p": 684.7846574302512}, {"t": 1771891200, "p": 708.2046991040468}]}]
## update

- `05:46:28` ✅ second_update: fib is placed [{"kind": "fib", "v": 2, "color": "#f7931a", "w": 2, "style": "solid", "id": "dmxya6qvb0", "points": [{"time": 1771877800, "price": 670.7326324259737}, {"time": 1780388489, "price": 769.0968074559154}]}]
- `05:46:31` ✅ second_update: fibext is placed [{"kind": "fibext", "v": 2, "color": "#f7931a", "w": 2, "style": "solid", "id": "dmxya6sn41", "points": [{"time": 1769740646, "price": 680.100649095492}, {"time": 1775018219, "price": 755.044782451638}, {"time": 1779760405, "price": 708.2046991040468}]}]
## restored

- `05:46:43` ✅ second_restored: fib is placed [{"kind": "fib", "id": "dmxya72800", "points": [{"time": 1771891200, "price": 670.7326324259737}, {"time": 1780358400, "price": 769.0968074559154}]}]
- `05:46:45` ✅ second_restored: fibext is placed [{"kind": "fibext", "id": "dmxya73zb1", "points": [{"time": 1769731200, "price": 680.100649095492}, {"time": 1775001600, "price": 755.044782451638}, {"time": 1779753600, "price": 708.2046991040468}]}]
- `05:46:47` ✅ second_restored: fibfan is placed [{"kind": "fibfan", "id": "dmxya75fm2", "points": [{"time": 1771286400, "price": 670.7326324259737}, {"time": 1779753600, "price": 740.9927574473606}]}]
- `05:46:49` ✅ second_restored: fibtz is placed [{"kind": "fibtz", "id": "dmxya76ul3", "points": [{"time": 1770336000, "price": 684.7846574302512}, {"time": 1771891200, "price": 708.2046991040468}]}]
- `05:46:51` ✅ second_restored: the new bar opens over the fib ["tpl", "color", "fill", "width", "style", "set", "lock", "del", "more"]
- `05:46:52` ✅ second_restored: an end can be dragged {"from": 340.46874999999994, "to": 310.46875000000006}
- `05:46:53` ✅ second_restored: colour and thickness still work on it {"d": {"kind": "fib", "id": "dmxya78954", "points": [{"time": 1771891200, "price": 670.7326324259737}, {"time": 1780963200, "price": 785.8129710297769}], "w": 4, "wpick": true, "color": "#20d0f3", "cpick": true, "cl": 1}, "l": [{"t": "line", "fill": "", "st": "rgb(32, 208, 243)", "sw": "4px", "da": "none", "op": "1", "tx": "", "xy": [null, null, null, null, 223.9, 70.9, 1328, 70.9, null, null, null]}, {"t": "line", "
- `05:46:53` ✅ second_restored: undo takes the colour back {"kind": "fib", "id": "dmxya78954", "points": [{"time": 1771891200, "price": 670.7326324259737}, {"time": 1780963200, "price": 785.8129710297769}], "w": 4, "wpick": true}
- `05:46:54` ✅ second_restored: the settings window opens
- `05:46:57` ✅ second_restored: a saved template goes on it and it stays the earlier fib {"kind": "fib", "id": "dmxya7cud5", "points": [{"time": 1771891200, "price": 670.7326324259737}, {"time": 1780358400, "price": 769.0968074559154}], "w": 4, "wpick": true}
- `05:46:58` ✅ second_restored: Delete on the bar removes it
- `05:46:59` ✅ second_restored: one drag places it as well [{"kind": "fib", "id": "dmxya7ep26", "points": [{"time": 1771891200, "price": 670.7326324259737}, {"time": 1780358400, "price": 769.0968074559154}]}]
- `05:47:00` ✅ second_restored: other tools keep the new look [{"kind": "trend", "v": 2, "color": "#f7931a", "w": 2, "style": "solid", "id": "dmxya7fgr7", "points": [{"time": 1771877800, "price": 670.7326324259737}, {"time": 1780388489, "price": 769.0968074559154}]}]
- `05:47:00` ✅ second fib: the same as before the update, all 27 shapes
- `05:47:00` ✅ second fib selected: the same as before the update, all 29 shapes
- `05:47:00` ✅ second fibext: the same as before the update, all 16 shapes
- `05:47:00` ✅ second fibext selected: the same as before the update, all 19 shapes
- `05:47:00` ✅ second fibfan: the same as before the update, all 12 shapes
- `05:47:00` ✅ second fibfan selected: the same as before the update, all 14 shapes
- `05:47:00` ✅ second fibtz: the same as before the update, all 22 shapes
- `05:47:00` ✅ second fibtz selected: the same as before the update, all 24 shapes
## fibs saved earlier

- `05:47:10` ✅ second_saved: fibs saved earlier open with every level in its own colour [{"id": "u0", "c": 8, "tx": 9}, {"id": "u1", "c": 7, "tx": 7}]
- `05:47:21` ✅ second_kept: fibs saved earlier open with every level in its own colour [{"id": "o2", "c": 8, "tx": 9}, {"id": "o3", "c": 7, "tx": 7}]
- `05:47:22` ✅ The earlier fibs are back
