import asyncio
import unittest
from collections import Counter

from river.merge import TributaryMerger


def filled_queue(items):
    queue = asyncio.Queue()
    for item in items:
        queue.put_nowait(item)
    return queue


class TestTributaryMerger(unittest.IsolatedAsyncioTestCase):
    async def test_weighted_fairness_ratio(self):
        merger = TributaryMerger({"big": 3.0, "small": 1.0})
        merger.add("big", filled_queue(range(400)))
        merger.add("small", filled_queue(range(400)))
        counts = Counter()
        for _ in range(400):
            name, _ = await merger.next()
            counts[name] += 1
        # Smooth weighted round-robin: exact 3:1 over a whole number of
        # cycles; allow a small tolerance for implementation freedom.
        self.assertAlmostEqual(counts["big"], 300, delta=2)
        self.assertAlmostEqual(counts["small"], 100, delta=2)
        self.assertEqual(merger.picks, dict(counts))

    async def test_equal_weights_alternate(self):
        merger = TributaryMerger({"a": 1.0, "b": 1.0})
        merger.add("a", filled_queue(range(50)))
        merger.add("b", filled_queue(range(50)))
        counts = Counter()
        for _ in range(50):
            name, _ = await merger.next()
            counts[name] += 1
        self.assertEqual(counts, {"a": 25, "b": 25})

    async def test_no_starvation_bounded_picks(self):
        # A weight-1 tributary against weight 10 must be served within a
        # bounded number of picks (roughly total/weight = 11), never
        # starved while it holds items.
        merger = TributaryMerger({"flood": 10.0, "trickle": 1.0})
        merger.add("flood", filled_queue(range(1000)))
        merger.add("trickle", filled_queue(range(1000)))
        picks_since_trickle = 0
        worst_gap = 0
        trickle_picks = 0
        for _ in range(220):
            name, _ = await merger.next()
            if name == "trickle":
                trickle_picks += 1
                worst_gap = max(worst_gap, picks_since_trickle)
                picks_since_trickle = 0
            else:
                picks_since_trickle += 1
        self.assertGreaterEqual(trickle_picks, 15)
        self.assertLessEqual(worst_gap, 22)  # bounded: ~2x the ideal 11

    async def test_items_keep_per_tributary_order(self):
        merger = TributaryMerger({"a": 2.0, "b": 1.0})
        merger.add("a", filled_queue(range(30)))
        merger.add("b", filled_queue(range(30)))
        seen = {"a": [], "b": []}
        for _ in range(45):
            name, item = await merger.next()
            seen[name].append(item)
        for items in seen.values():
            self.assertEqual(items, sorted(items))
            self.assertEqual(items, list(range(len(items))))

    async def test_waits_for_late_item(self):
        merger = TributaryMerger({"a": 1.0, "b": 1.0})
        qa, qb = asyncio.Queue(), asyncio.Queue()
        merger.add("a", qa)
        merger.add("b", qb)
        task = asyncio.create_task(merger.next())
        await asyncio.sleep(0.02)
        self.assertFalse(task.done())
        qb.put_nowait("late")
        name, item = await asyncio.wait_for(task, timeout=1)
        self.assertEqual((name, item), ("b", "late"))

    async def test_empty_tributary_does_not_block_others(self):
        merger = TributaryMerger({"empty": 100.0, "full": 1.0})
        merger.add("empty", asyncio.Queue())
        merger.add("full", filled_queue(["x", "y"]))
        self.assertEqual(await merger.next(), ("full", "x"))
        self.assertEqual(await merger.next(), ("full", "y"))

    async def test_async_iterable_tributary_and_exhaustion(self):
        async def source(items):
            for item in items:
                yield item

        merger = TributaryMerger({"gen": 1.0, "queue": 1.0})
        merger.add("gen", source(["g1", "g2"]))
        merger.add("queue", filled_queue(["q1"]))
        merger.close("queue")
        got = []
        async for name, item in merger:
            got.append((name, item))
        self.assertEqual(sorted(got), [("gen", "g1"), ("gen", "g2"), ("queue", "q1")])
        with self.assertRaises(StopAsyncIteration):
            await merger.next()

    async def test_close_drains_then_stops(self):
        merger = TributaryMerger({"a": 1.0})
        merger.add("a", filled_queue([1, 2]))
        merger.close_all()
        self.assertEqual(await merger.next(), ("a", 1))
        self.assertEqual(await merger.next(), ("a", 2))
        with self.assertRaises(StopAsyncIteration):
            await merger.next()

    async def test_no_tributaries_raises(self):
        merger = TributaryMerger({})
        with self.assertRaises(RuntimeError):
            await merger.next()

    async def test_add_with_explicit_weight_and_default(self):
        merger = TributaryMerger()
        merger.add("a", filled_queue(range(10)), weight=2.0)
        merger.add("b", filled_queue(range(10)))  # default weight 1.0
        self.assertEqual(merger.weights, {"a": 2.0, "b": 1.0})
        self.assertEqual(merger.names, ["a", "b"])

    def test_invalid_weights_and_duplicates(self):
        with self.assertRaises(ValueError):
            TributaryMerger({"a": 0})
        with self.assertRaises(ValueError):
            TributaryMerger({"a": -1.0})
        merger = TributaryMerger({"a": 1.0})
        merger.add("a", asyncio.Queue())
        with self.assertRaises(ValueError):
            merger.add("a", asyncio.Queue())
        with self.assertRaises(TypeError):
            merger.add("b", object())


if __name__ == "__main__":
    unittest.main()
