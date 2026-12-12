import asyncio
import unittest

from river.flow import (
    SAMPLING_DIVISORS,
    AdaptiveChunker,
    CreditWindow,
    DegradationController,
    QualityLevel,
)


class TestCreditWindow(unittest.TestCase):
    def test_initial_and_consume(self):
        window = CreditWindow(3)
        self.assertEqual(window.available, 3)
        self.assertTrue(window.try_consume())
        self.assertTrue(window.try_consume(2))
        self.assertEqual(window.available, 0)

    def test_never_negative(self):
        window = CreditWindow(1)
        self.assertFalse(window.try_consume(2))
        self.assertEqual(window.available, 1)
        self.assertTrue(window.try_consume())
        for _ in range(5):
            self.assertFalse(window.try_consume())
            self.assertEqual(window.available, 0)
        self.assertGreaterEqual(window.available, 0)

    def test_grant(self):
        window = CreditWindow()
        self.assertEqual(window.available, 0)
        window.grant(0)
        self.assertEqual(window.available, 0)
        window.grant(5)
        self.assertEqual(window.available, 5)
        self.assertEqual(window.total_granted, 5)

    def test_invalid_counts(self):
        with self.assertRaises(ValueError):
            CreditWindow(-1)
        window = CreditWindow(1)
        with self.assertRaises(ValueError):
            window.grant(-1)
        with self.assertRaises(ValueError):
            window.try_consume(0)
        with self.assertRaises(ValueError):
            window.try_consume(-2)


class TestCreditWindowAsync(unittest.IsolatedAsyncioTestCase):
    async def test_wait_returns_immediately_with_credit(self):
        window = CreditWindow(1)
        await asyncio.wait_for(window.wait(), timeout=1)
        self.assertEqual(window.available, 1)  # wait does not consume

    async def test_wait_blocks_until_grant(self):
        window = CreditWindow(0)
        waiter = asyncio.create_task(window.wait())
        await asyncio.sleep(0.02)
        self.assertFalse(waiter.done())
        window.grant(1)
        await asyncio.wait_for(waiter, timeout=1)

    async def test_acquire_blocks_until_grant_then_consumes(self):
        window = CreditWindow(0)
        acquirer = asyncio.create_task(window.acquire())
        await asyncio.sleep(0.02)
        self.assertFalse(acquirer.done())
        window.grant(1)
        await asyncio.wait_for(acquirer, timeout=1)
        self.assertEqual(window.available, 0)

    async def test_acquire_multiple_waiters_one_credit_each(self):
        window = CreditWindow(0)
        acquirers = [asyncio.create_task(window.acquire()) for _ in range(3)]
        await asyncio.sleep(0.02)
        window.grant(2)
        await asyncio.sleep(0.02)
        done = [t for t in acquirers if t.done()]
        self.assertEqual(len(done), 2)
        self.assertEqual(window.available, 0)
        window.grant(1)
        await asyncio.wait_for(asyncio.gather(*acquirers), timeout=1)
        self.assertEqual(window.available, 0)
        self.assertEqual(window.total_consumed, 3)

    async def test_cancelled_waiter_does_not_eat_credit(self):
        window = CreditWindow(0)
        waiter = asyncio.create_task(window.acquire())
        await asyncio.sleep(0.02)
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        window.grant(1)
        self.assertEqual(window.available, 1)
        await asyncio.wait_for(window.acquire(), timeout=1)
        self.assertEqual(window.available, 0)


class TestDegradationController(unittest.TestCase):
    def test_levels_and_divisors(self):
        self.assertEqual(SAMPLING_DIVISORS, (1, 2, 4, 8))
        self.assertEqual([int(level) for level in QualityLevel], [0, 1, 2, 3])
        self.assertEqual([level.divisor for level in QualityLevel], [1, 2, 4, 8])
        controller = DegradationController()
        self.assertEqual(controller.level, 0)
        self.assertEqual(controller.divisor, 1)

    def test_steps_down_under_pressure_one_at_a_time(self):
        controller = DegradationController()
        self.assertEqual(controller.observe(90, 100), 1)
        self.assertEqual(controller.observe(100, 100), 2)
        self.assertEqual(controller.observe(76, 100), 3)

    def test_steps_up_when_drained_one_at_a_time(self):
        controller = DegradationController(initial_level=3)
        self.assertEqual(controller.observe(10, 100), 2)
        self.assertEqual(controller.observe(0, 100), 1)
        self.assertEqual(controller.observe(24, 100), 0)

    def test_clamped_at_both_ends(self):
        controller = DegradationController()
        for _ in range(10):
            controller.observe(100, 100)
        self.assertEqual(controller.level, 3)
        for _ in range(10):
            controller.observe(0, 100)
        self.assertEqual(controller.level, 0)

    def test_midrange_and_exact_thresholds_hold(self):
        controller = DegradationController(initial_level=1)
        self.assertEqual(controller.observe(50, 100), 1)
        self.assertEqual(controller.observe(75, 100), 1)  # not > 75%
        self.assertEqual(controller.observe(25, 100), 1)  # not < 25%

    def test_should_send_sampling(self):
        expected = {
            0: [0, 1, 2, 3, 4, 5, 6, 7],
            1: [0, 2, 4, 6],
            2: [0, 4],
            3: [0],
        }
        for level, sent in expected.items():
            controller = DegradationController(initial_level=level)
            got = [seq for seq in range(8) if controller.should_send(seq)]
            self.assertEqual(got, sent, f"level {level}")

    def test_set_level_clamps(self):
        controller = DegradationController()
        self.assertEqual(controller.set_level(99), 3)
        self.assertEqual(controller.set_level(-5), 0)
        self.assertEqual(controller.set_level(2), 2)
        self.assertEqual(controller.divisor, 4)

    def test_invalid_inputs(self):
        with self.assertRaises(ValueError):
            DegradationController(initial_level=4)
        controller = DegradationController()
        with self.assertRaises(ValueError):
            controller.observe(1, 0)
        with self.assertRaises(ValueError):
            controller.observe(-1, 100)
        with self.assertRaises(ValueError):
            controller.should_send(-1)


class TestAdaptiveChunker(unittest.TestCase):
    def test_defaults_within_bounds(self):
        chunker = AdaptiveChunker()
        self.assertGreaterEqual(chunker.size, 256)
        self.assertLessEqual(chunker.size, 65536)

    def test_grows_when_queue_empty_and_rtt_low(self):
        chunker = AdaptiveChunker(initial_size=1024)
        self.assertEqual(chunker.observe(rtt_ms=10, queued_bytes=0), 2048)
        self.assertEqual(chunker.observe(rtt_ms=50, queued_bytes=0), 4096)

    def test_shrinks_under_queue_pressure(self):
        chunker = AdaptiveChunker(initial_size=4096)
        shrunk = chunker.observe(rtt_ms=10, queued_bytes=100)
        self.assertLess(shrunk, 4096)
        chunker = AdaptiveChunker(initial_size=4096)
        self.assertEqual(chunker.observe(rtt_ms=10, queued_bytes=10**6), 2048)

    def test_shrinks_on_high_rtt_holds_on_moderate(self):
        chunker = AdaptiveChunker(initial_size=4096)
        self.assertEqual(chunker.observe(rtt_ms=100, queued_bytes=0), 4096)
        self.assertLess(chunker.observe(rtt_ms=500, queued_bytes=0), 4096)

    def test_clamped_to_min_and_max(self):
        chunker = AdaptiveChunker(min_size=256, max_size=1024, initial_size=1024)
        for _ in range(10):
            chunker.observe(rtt_ms=1, queued_bytes=0)
        self.assertEqual(chunker.size, 1024)
        for _ in range(20):
            chunker.observe(rtt_ms=1, queued_bytes=10**6)
        self.assertEqual(chunker.size, 256)

    def test_chunk_splits(self):
        chunker = AdaptiveChunker(min_size=4, max_size=4)
        self.assertEqual(chunker.chunk(b"abcdefghij"),
                         [b"abcd", b"efgh", b"ij"])
        self.assertEqual(chunker.chunk(b""), [])
        self.assertEqual(b"".join(chunker.chunk(b"x" * 100)), b"x" * 100)

    def test_invalid_bounds(self):
        with self.assertRaises(ValueError):
            AdaptiveChunker(min_size=0)
        with self.assertRaises(ValueError):
            AdaptiveChunker(min_size=100, max_size=50)
        chunker = AdaptiveChunker()
        with self.assertRaises(ValueError):
            chunker.observe(rtt_ms=-1, queued_bytes=0)
        with self.assertRaises(ValueError):
            chunker.observe(rtt_ms=1, queued_bytes=-1)


if __name__ == "__main__":
    unittest.main()
