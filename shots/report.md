## desktop

**Status:** success  
**Duration:** 44.4s  
**Finished:** 2026-12-22T05:46:48+00:00  

## Data

| desktop_first | desktop_script_errors | fails | rail |
|---|---|---|---|
|  |  |  | {"l": 0, "w": 44, "b": [["btn-desks-rail", "TOP: every desk and page that used to sit on the top bar", 2, 4], ["cur", "Cursor \u00b7 Cursors (click picks it; hover or right click for the rest)", 4, 36], ["tr", "Trend line \u00b7 Lines (click picks it; hover or right click for the rest)", 4, 69], ["fib", "Fib retracement \u00b7 Fib and Gann (click picks it; hover or right click for the rest)", 4, 102], ["pt", "XABCD pattern \u00b7 Patterns (click picks it; hover or right click for the rest)", 4, 135], ["pos", "Long position \u00b7 Forecasting and positions (click picks it; hover or right click for the rest)", 4, 168], ["geo", "Rectangle \u00b7 Shapes and brushes (click picks it; hover or right click for the rest)", 4, 201], ["arr", "Arrow \u00b7 Arrows (click picks it; hover or right click for the rest)", 4, 234], ["ann", "Text \u00b7 Text and notes (click picks it; hover or right click for the rest)", 4, 267], ["ic", "Smile sticker \u00b7 Icons (click picks it; hover or right click for the rest)", 4, 300], ["ms", "Price range \u00b7 Measure (click picks it; hover or right click for the rest)", 4, 333], ["zm", "Zoom \u00b7 Zoom (click picks it; hover or right click for the rest)", 4, 366], ["mag", "Magnet off (right click lists the three)", 4, 409], ["stay", "Stay in drawing mode", 4, 442], ["lock", "Lock drawings", 4, 475], ["hide", "Hide drawings", 4, 508], ["", "Zoom in", 4, 541], ["", "Zoom out", 4, 574], ["und", "Undo (Ctrl+Z)", 4, 607], ["red", "Redo (Ctrl+Y)", 4, 640],  |
| [] | 0 |  |  |
|  |  | [] |  |

## Log
- `05:46:22` ✅ desktop: drawings saved on the main chart before are still there [["m1", "trend", 1], ["m2", "fib", 1], ["m3", "longpos", 1], ["m4", "text", 1]]
- `05:46:23` ✅ desktop: an old line keeps its own colour {"s": ["#39ff14"], "t": []}
- `05:46:23` ✅ desktop: an old line can be moved {"from": [[479.3300981704596, 708.2960893854749], [997.5417224453369, 345.90544956255934]], "to": [[479.3300981704596, 748.2960893854746], [997.5417224453369, 385.90544956255906]]}
- `05:46:24` ✅ desktop: and changed from the bar
- `05:46:24` ✅ desktop: version 2 of the tools is running {"v": "2.1.0", "bars": 8529, "box": {"x": 0, "y": 22, "w": 1372, "h": 878, "vh": 900}}
- `05:46:26` ✅ desktop: trend placed by one press, drag and release
- `05:46:26` ✅ desktop: the new line is selected with its bar open and the tool put down {"sel": "dh5p7wk", "bar": ["tpl", "color", "width", "style", "set", "alert", "lock", "del", "more"], "tool": "cursor"}
- `05:46:26` ✅ desktop: the line is the orange it was made in "#f7931a"
- `05:46:26` ✅ desktop: dragging the line moves both ends together {"from": [[301.8400021381824, 544.3599853515623], [795.7600340249888, 298.5199890136721]], "to": [[321.8400449018296, 594.359985351562], [815.7600449018296, 348.51998901367176]]}
- `05:46:27` ✅ desktop: dragging an end moves only that end {"from": [[321.8400449018296, 594.359985351562], [815.7600449018296, 348.51998901367176]], "to": [[321.8400449018296, 594.359985351562], [829.7600429495761, 308.5199890136721]]}
- `05:46:29` ✅ desktop: colour and thickness change from the bar {"w": 3, "color": "#20d0f3"}
- `05:46:29` ✅ desktop: undo takes back the last change {"before": {"undo": 11, "redo": 0, "last": "edit"}, "after": {"undo": 10, "redo": 1, "last": "edit"}, "w": 2}
- `05:46:30` ✅ desktop: the settings window opens
- `05:46:31` ✅ desktop: Cancel in the settings window puts everything back {"before": {"kind": "trend", "v": 2, "color": "#20d0f3", "w": 2, "style": "solid", "id": "dh5p7wk", "points": [{"time": 1782826055, "price": 714.148060457719}, {"time": 1790554870, "price": 749.6423542438127}], "cpick": true}, "mid": {"kind": "trend", "v": 2, "color": "#20d0f3", "w": 2, "style": "solid", "id": "dh5p7wk", "points": [{"time": 1782826055, "price": 714.148060457719}, {"time": 1790554870, "price": 749.642
- `05:46:33` ✅ desktop: fib placed by one press, drag and release
- `05:46:33` ✅ desktop: fib levels are labelled with ratio and price {"s": ["#ffffff", "none", "#000", "#f23645", "#f28c28", "#f6c25a", "#4cc5ab", "#33b5cf", "#6a4fd1", "#2962ff"], "t": ["0  (763.97)", "0.236  (752.65)", "0.382  (745.64)", "0.5  (739.98)", "0.618  (734.32)", "0.786  (726.26)", "1  (716.00)", "1.618  (686.35)", "2.618  (638.38)"]}
- `05:46:34` ✅ desktop: a long position lands with one click, stop and target set {"kind": "longpos", "v": 2, "color": "#f7931a", "w": 2, "style": "solid", "id": "d3lrdpy", "points": [{"time": 1785259094, "price": 738.8912466242925}, {"time": 1786440986, "price": 748.8252780379052}], "stop": 733.9242309174863}
- `05:46:35` ✅ desktop: rect placed by one press, drag and release
- `05:46:36` ✅ desktop: prange placed by one press, drag and release
- `05:46:38` ✅ desktop: the channel is finished {"kind": "channel", "v": 2, "color": "#f7931a", "w": 2, "style": "solid", "id": "d7iapu3", "points": [{"time": 1779945494, "price": 722.5373496833522}, {"time": 1786321814, "price": 744.3425456046059}, {"time": 1784196374, "price": 711.6347517227252}]}
- `05:46:40` ✅ desktop: text is typed on the chart itself {"kind": "text", "v": 2, "color": "#f7931a", "w": 2, "style": "solid", "tsz": 16, "id": "dxujaqc", "points": [{"time": 1784196374, "price": 749.7938483744516}], "label": "Buy zone"}
- `05:46:41` ✅ desktop: click, move, click places a line too
- `05:46:42` ✅ desktop: Delete removes the selected drawing
- `05:46:44` ✅ desktop: an icon over the chart works with a tool in hand {"before": "price", "after": "fu_pc1", "tool": "trend"}
- `05:46:48` ✅ desktop: the tool list has headings {"w": 283.015625, "h": ["Lines", "Channels", "Pitchforks"], "n": 18}
- `05:46:48` ✅ Drawing tools version 2 work on desktop and phone
