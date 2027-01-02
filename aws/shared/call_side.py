"""Which side a logged call is on, for every engine that grades, holds or turns one round.

The ledger's directions are UP, DOWN, OUTPERFORM, UNDERPERFORM and NEUTRAL. Four engines tested only for the word UP or only for
DOWN, so calls to lag the market were held as buys, calls to lead it were graded as sells, and no call counted as one."""
SIDE = {"UP": 1, "OUTPERFORM": 1, "LONG": 1, "BULLISH": 1, "DOWN": -1, "UNDERPERFORM": -1, "SHORT": -1, "BEARISH": -1}


def side(direction, missing=1):
    """1, -1 or 0 (no call). A row from before directions were written down (None or empty) is `missing`."""
    if direction in (None, ""):
        return missing
    return SIDE.get(str(direction).upper(), 0)
