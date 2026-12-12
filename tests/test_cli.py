"""Tests for river/cli.py + bin/river (Slice C). Exit codes: 0 ok, 2 usage, 1 error."""
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BIN = ROOT / "bin" / "river"
sys.path.insert(0, str(ROOT))


def run_bin(*args):
    return subprocess.run([str(BIN), *args], capture_output=True, text=True,
                          timeout=30, cwd=str(ROOT))


class TestCli(unittest.TestCase):
    def test_bin_river_exists_and_is_executable(self):
        self.assertTrue(BIN.is_file())
        self.assertTrue(BIN.stat().st_mode & 0o111, "bin/river not executable")

    def test_demo_runs_exit_0(self):
        result = run_bin("demo", "--ticks", "20")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("simulation", result.stdout)
        self.assertIn("delivered=", result.stdout)
        self.assertIn("dropped_degraded=", result.stdout)
        self.assertIn("peak_queue=", result.stdout)

    def test_demo_via_module_exit_0(self):
        result = subprocess.run(
            [sys.executable, "-m", "river.cli", "demo", "--ticks", "5", "--burst", "0"],
            capture_output=True, text=True, timeout=30, cwd=str(ROOT))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("summary:", result.stdout)

    def test_help_exit_0(self):
        result = run_bin("--help")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("demo", result.stdout)
        self.assertIn("bench", result.stdout)
        result = run_bin("demo", "--help")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("--consumer-speed", result.stdout)

    def test_bad_args_exit_2(self):
        for args in ((), ("nonsense",), ("demo", "--ticks", "abc"),
                     ("demo", "--ticks", "0"), ("demo", "--capacity", "-1"),
                     ("demo", "--unknown-flag")):
            result = run_bin(*args)
            self.assertEqual(result.returncode, 2,
                             f"{args} -> {result.returncode}: {result.stdout} {result.stderr}")

    def test_bench_delegates_or_honest_message(self):
        # Slice B provides bench.benchmark in parallel; either it runs (0)
        # or the CLI says honestly that it is unavailable (1). Never silent.
        result = run_bin("bench")
        self.assertIn(result.returncode, (0, 1), result.stderr)
        if result.returncode == 1:
            self.assertIn("not available", result.stderr)

    def test_demo_simulation_invariants(self):
        import io
        from river.cli import run_demo
        stats = run_demo(ticks=60, capacity=12, consumer_speed=1,
                         produce_per_tick=5, burst=30, out=io.StringIO())
        self.assertLessEqual(stats["peak_queue"], stats["capacity"],
                             "credits must bound the queue")
        self.assertGreater(stats["delivered"], 0)
        self.assertGreater(stats["dropped_degraded"], 0,
                           "slow consumer + burst should degrade quality")
        # No tributary starves under weighted merge.
        for name, count in stats["per_tributary_delivered"].items():
            self.assertGreater(count, 0, f"tributary {name} starved")


if __name__ == "__main__":
    unittest.main()
