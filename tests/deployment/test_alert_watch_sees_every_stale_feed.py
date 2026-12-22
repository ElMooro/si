"""The alert watch compares every stale feed, not the 40 first names of the 60 oldest."""
import ast
from pathlib import Path
import unittest

SRC = (Path(__file__).resolve().parents[2] /
       "aws/lambdas/justhodl-alert-sentinel/source/lambda_function.py").read_text(encoding="utf-8")


def piece(start, end):
    return SRC[SRC.index(start):SRC.index(end)]


class EveryStaleFeed(unittest.TestCase):
    def snapshot(self, feeds):
        import textwrap
        s = {}
        oldest = [f for f in feeds if f["stale"]][:60]
        block = piece('    fr = gj("data/feed-registry.json")', '    s["stale_feeds_whole"] = True')
        exec(textwrap.dedent(block), {"s": s, "gj": lambda _: {"feeds": feeds, "stale": oldest}})
        s["stale_feeds_whole"] = True
        return s

    def new_ones(self, new, old):
        import textwrap
        scope = {"new": new, "old": old}
        exec(textwrap.dedent(piece("    new_stale = [k for k", "    if new_stale:")), scope)
        return scope["new_stale"]

    def test_a_feed_that_went_stale_this_week_is_new(self):
        feeds = [{"key": f"data/a{i:03}.json", "stale": True, "retired": False} for i in range(300)]
        feeds.append({"key": "data/z.json", "stale": False, "retired": False})
        old = self.snapshot(feeds)
        self.assertEqual(len(old["stale_feeds"]), 300)
        feeds[-1] = {"key": "data/z.json", "stale": True, "retired": False}
        self.assertEqual(self.new_ones(self.snapshot(feeds), old), ["data/z.json"])

    def test_the_older_short_list_does_not_make_every_feed_new(self):
        feeds = [{"key": f"data/a{i:03}.json", "stale": True, "retired": False} for i in range(300)]
        self.assertEqual(self.new_ones(self.snapshot(feeds), {"stale_feeds": ["data/a000.json"]}), [])

    def test_source_parses(self):
        ast.parse(SRC)


if __name__ == "__main__":
    unittest.main()
