## before

**Status:** failure  
**Duration:** 140.2s  
**Finished:** 2026-12-22T05:58:24+00:00  

## Error

```
SystemExit: 1
```

## Data

| before | fails | restored | secondphone_before_first | secondphone_before_script_errors | secondphone_kept_first | secondphone_kept_script_errors | secondphone_restored_first | secondphone_restored_script_errors | secondphone_saved_first | secondphone_saved_script_errors | secondphone_update_first | secondphone_update_script_errors | update |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| {'ready': True, 'bars': 99, 'box': {'pro': True, 'x': 39, 'y': 267.640625, 'w': 350, 'h': 307.8125, 'vh': 844, 'n': 1, 'v': '', 'dv': '', 'k': '1.0.0'}, 'v': '', 'dv': '', 'k': '1.0.0'} |  |  |  |  |  |  |  |  |  |  |  |  |  |
|  |  |  | [] | 0 |  |  |  |  |  |  |  |  |  |
|  |  |  |  |  |  |  |  |  |  |  |  |  | {'ready': True, 'bars': 99, 'box': {'pro': True, 'x': 39, 'y': 267.640625, 'w': 350, 'h': 307.8125, 'vh': 844, 'n': 8529, 'v': '2.0.0', 'dv': '1.0.0', 'k': '1.1.0'}, 'v': '2.0.0', 'dv': '1.0.0', 'k': '1.1.0'} |
|  |  |  |  |  |  |  |  |  |  |  | [] | 0 |  |
|  |  | {'ready': True, 'bars': 99, 'box': {'pro': True, 'x': 39, 'y': 267.640625, 'w': 350, 'h': 307.8125, 'vh': 844, 'n': 8529, 'v': '2.1.0', 'dv': '1.1.0', 'k': '1.1.0'}, 'v': '2.1.0', 'dv': '1.1.0', 'k': '1.1.0'} |  |  |  |  |  |  |  |  |  |  |  |
|  |  |  |  |  |  |  | [] | 0 |  |  |  |  |  |
| {'ready': True, 'bars': 99, 'box': {'pro': True, 'x': 39, 'y': 267.640625, 'w': 350, 'h': 307.8125, 'vh': 844, 'n': 1, 'v': '', 'dv': '', 'k': '1.0.0'}, 'v': '', 'dv': '', 'k': '1.0.0'} |  |  |  |  |  |  |  |  |  |  |  |  |  |
|  |  |  | [] | 0 |  |  |  |  |  |  |  |  |  |
|  |  | {'ready': True, 'bars': 99, 'box': {'pro': True, 'x': 39, 'y': 271.140625, 'w': 350, 'h': 301.3125, 'vh': 844, 'n': 8529, 'v': '2.1.0', 'dv': '1.1.0', 'k': '1.1.0'}, 'v': '2.1.0', 'dv': '1.1.0', 'k': '1.1.0'} |  |  |  |  |  |  |  |  |  |  |  |
|  |  |  |  |  |  |  | [] | 0 |  |  |  |  |  |
|  |  |  |  |  |  |  |  |  | [] | 0 |  |  |  |
|  |  |  |  |  | [] | 0 |  |  |  |  |  |  |  |
|  | ['secondphone fib differs', 'secondphone fib selected differs'] |  |  |  |  |  |  |  |  |  |  |  |  |

## Log
- `05:56:29` ✅ secondphone_before: fib is placed [{"id": "dmxyajm6r0", "k": "fib", "pts": [{"t": 1773187200, "p": 665.5109359397572}, {"t": 1783296000, "p": 767.2397677448367}]}]
- `05:56:31` ✅ secondphone_before: fibext is placed [{"id": "dmxyajnok1", "k": "fibx", "pts": [{"t": 1770768000, "p": 675.1993961116697}, {"t": 1776902400, "p": 752.7070774869683}, {"t": 1782345600, "p": 704.2647766274066}]}]
- `05:56:33` ✅ secondphone_before: fibfan is placed [{"id": "dmxyajpd82", "k": "ffan", "pts": [{"t": 1772496000, "p": 665.5109359397572}, {"t": 1782345600, "p": 738.1743872290997}]}]
- `05:56:35` ✅ secondphone_before: fibtz is placed [{"id": "dmxyajqpf3", "k": "ftz", "pts": [{"t": 1771545600, "p": 680.0436261976258}, {"t": 1773187200, "p": 704.2647766274066}]}]
## update

- `05:56:48` not placed: {"q": [[95, 470.796875], [186, 341.515625]], "st": {"place": {"kind": "fib", "pts": [{"time": 1772744552, "price": 665.5109359397572}], "need": 2, "cur": null}, "drag": false, "hover": null, "tool": "fib", "sel": null, "pop": null, "dlg": false, "editing": false, "sheet": false, "magnet": 0}, "tool": "fib", "cls": "jhds jhdp-draw jhdp-placing", "y": 0, "under": ["CANVAS.# in nch-chart-0", "BUTTON.jhfu-b open# in tv-container-0"]}
- `05:56:50` not placed: {"q": [[74, 458.484375], [130, 359.984375], [179, 421.546875]], "st": {"place": {"kind": "fibext", "pts": [{"time": 1770418141, "price": 675.1993961116697}, {"time": 1776713172, "price": 752.7070774869683}], "need": 3, "cur": null}, "drag": false, "hover": null, "tool": "fibext", "sel": null, "pop": null, "dlg": false, "editing": false, "sheet": false, "magnet": 0}, "tool": "fibext", "cls": "jhds jhdp-draw jhdp-placing", "y": 0, "under": ["CANVAS.# in nch-chart-0", "CANVAS.# in nch-chart-0", "CANVAS.# in nch-chart-0"]}
## restored

- `05:57:03` ✅ secondphone_restored: fib is placed [{"kind": "fib", "id": "dmxyakco30", "points": [{"time": 1772755200, "price": 665.5109359397572}, {"time": 1782864000, "price": 767.2397677448367}]}]
- `05:57:05` ✅ secondphone_restored: fibext is placed [{"kind": "fibext", "id": "dmxyakehb1", "points": [{"time": 1770336000, "price": 675.1993961116697}, {"time": 1776729600, "price": 752.7070774869683}, {"time": 1782172800, "price": 704.2647766274066}]}]
- `05:57:07` ✅ secondphone_restored: fibfan is placed [{"kind": "fibfan", "id": "dmxyakfxn2", "points": [{"time": 1772064000, "price": 665.5109359397572}, {"time": 1782172800, "price": 738.1743872290997}]}]
- `05:57:09` ✅ secondphone_restored: fibtz is placed [{"kind": "fibtz", "id": "dmxyakhbm3", "points": [{"time": 1771372800, "price": 680.0436261976258}, {"time": 1772755200, "price": 704.2647766274066}]}]
- `05:57:11` ✅ secondphone_restored: the new bar opens over the fib ["color", "fill", "width", "style", "set", "del", "more"]
- `05:57:12` ✅ secondphone_restored: an end can be dragged {"from": 341.515625, "to": 311.515625}
- `05:57:13` ✅ secondphone_restored: colour and thickness still work on it {"d": {"kind": "fib", "id": "dmxyakiq34", "points": [{"time": 1772755200, "price": 665.5109359397572}, {"time": 1785456000, "price": 790.8461681637094}], "w": 4, "wpick": true, "color": "#20d0f3", "cpick": true, "cl": 1}, "l": [{"t": "line", "fill": "", "st": "rgb(32, 208, 243)", "sw": "4px", "da": "none", "op": "1", "tx": "", "xy": [null, null, null, null, 56.1, 43.9, 284, 43.9, null, null, null]}, {"t": "line", "fi
- `05:57:15` ✅ secondphone_restored: undo takes the colour back {"kind": "fib", "id": "dmxyakiq34", "points": [{"time": 1772755200, "price": 665.5109359397572}, {"time": 1785456000, "price": 790.8461681637094}], "w": 4, "wpick": true}
- `05:57:15` ✅ secondphone_restored: the settings window opens
- `05:57:19` ✅ secondphone_restored: a saved template goes on it and it stays the earlier fib {"kind": "fib", "id": "dmxyako3e5", "points": [{"time": 1772755200, "price": 665.5109359397572}, {"time": 1782864000, "price": 767.2397677448367}], "w": 4, "wpick": true}
- `05:57:19` ✅ secondphone_restored: Delete on the bar removes it
- `05:57:21` ✅ secondphone_restored: one drag places it as well [{"kind": "fib", "id": "dmxyakqdz6", "points": [{"time": 1772755200, "price": 665.5109359397572}, {"time": 1782864000, "price": 767.2397677448367}]}]
- `05:57:22` ✅ secondphone_restored: other tools keep the new look [{"kind": "trend", "v": 2, "color": "#f7931a", "w": 2, "style": "solid", "id": "dmxyakrbu7", "points": [{"time": 1772744552, "price": 665.5109359397572}, {"time": 1782890163, "price": 767.2397677448367}]}]
- `05:57:24` ✅ secondphone_restored: the phone's tool sheet places it [{"kind": "fib", "id": "dmxyakt988", "points": [{"time": 1772755200, "price": 665.5109359397572}, {"time": 1782864000, "price": 767.2397677448367}]}]
## before

- `05:57:36` ✅ secondphone_before: fib is placed [{"id": "dmxyal26e0", "k": "fib", "pts": [{"t": 1772755200, "p": 670.625656030513}, {"t": 1782864000, "p": 767.210438505437}]}]
- `05:57:39` ✅ secondphone_before: fibext is placed [{"id": "dmxyal3nb1", "k": "fibx", "pts": [{"t": 1770336000, "p": 675.1157392732165}, {"t": 1776729600, "p": 752.6691818327517}, {"t": 1782172800, "p": 704.1982771647694}]}]
- `05:57:41` ✅ secondphone_before: fibfan is placed [{"id": "dmxyal5bz2", "k": "ffan", "pts": [{"t": 1772064000, "p": 665.421568158093}, {"t": 1782172800, "p": 738.1279006138841}]}]
- `05:57:42` ✅ secondphone_before: fibtz is placed [{"id": "dmxyal6o53", "k": "ftz", "pts": [{"t": 1771372800, "p": 679.9628248307782}, {"t": 1772755200, "p": 704.1982771647694}]}]
## restored

- `05:57:55` ✅ secondphone_restored: fib is placed [{"kind": "fib", "id": "dmxyalh410", "points": [{"time": 1772755200, "price": 665.421568158093}, {"time": 1782864000, "price": 767.210438505437}]}]
- `05:57:58` ✅ secondphone_restored: fibext is placed [{"kind": "fibext", "id": "dmxyaliwv1", "points": [{"time": 1770336000, "price": 675.1157392732165}, {"time": 1776729600, "price": 752.6691818327517}, {"time": 1782172800, "price": 704.1982771647694}]}]
- `05:58:00` ✅ secondphone_restored: fibfan is placed [{"kind": "fibfan", "id": "dmxyalkej2", "points": [{"time": 1772064000, "price": 665.421568158093}, {"time": 1782172800, "price": 738.1279006138841}]}]
- `05:58:02` ✅ secondphone_restored: fibtz is placed [{"kind": "fibtz", "id": "dmxyalltx3", "points": [{"time": 1771372800, "price": 679.9628248307782}, {"time": 1772755200, "price": 704.1982771647694}]}]
- `05:58:02` ⚠ secondphone fib: differs {"before": {"t": "line", "fill": "", "st": "rgb(255, 23, 68)", "sw": "1.1px", "da": "none", "op": "1", "tx": "", "xy": [null, null, null, null, 56.1, 100.7, 284, 100.7, null, null, null]}, "now": {"t": "line", "fill": "", "st": "rgb(255, 23, 68)", "sw": "1.1px", "da": "none", "op": "1", "tx": "", "xy": [null, null, null, null, 56.1, 102.2, 284, 102.2, null, null, null]}}
- `05:58:02` ⚠ secondphone fib selected: differs {"before": {"t": "circle", "fill": "rgb(0, 0, 0)", "st": "rgb(57, 255, 20)", "sw": "1.6px", "da": "none", "op": "1", "tx": "", "xy": [null, null, null, null, null, null, null, null, 56.1, 192.4, 5]}, "now": {"t": "circle", "fill": "rgb(0, 0, 0)", "st": "rgb(57, 255, 20)", "sw": "1.6px", "da": "none", "op": "1", "tx": "", "xy": [null, null, null, null, null, null, null, null, 56.1, 198.9, 5]}}
- `05:58:02` ✅ secondphone fibext: the same as before the update, all 16 shapes
- `05:58:02` ✅ secondphone fibext selected: the same as before the update, all 19 shapes
- `05:58:02` ✅ secondphone fibfan: the same as before the update, all 12 shapes
- `05:58:02` ✅ secondphone fibfan selected: the same as before the update, all 14 shapes
- `05:58:02` ✅ secondphone fibtz: the same as before the update, all 22 shapes
- `05:58:02` ✅ secondphone fibtz selected: the same as before the update, all 24 shapes
## fibs saved earlier

- `05:58:14` ✅ secondphone_saved: fibs saved earlier open with every level in its own colour [{"id": "u0", "c": 8, "tx": 9}, {"id": "u1", "c": 7, "tx": 7}]
- `05:58:24` ✅ secondphone_kept: fibs saved earlier open with every level in its own colour [{"id": "o2", "c": 8, "tx": 9}, {"id": "o3", "c": 7, "tx": 7}]
- `05:58:24` ✗ old fibs: secondphone fib differs; secondphone fib selected differs
