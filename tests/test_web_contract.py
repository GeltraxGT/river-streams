"""Contract tests for the Slice C web demo (static files, no browser needed)."""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WEB = ROOT / "web"


def read(name):
    return (WEB / name).read_text(encoding="utf-8")


class TestWebContract(unittest.TestCase):
    def test_files_exist_and_nonempty(self):
        for name in ("index.html", "river.css", "river.js"):
            path = WEB / name
            self.assertTrue(path.is_file(), f"missing web/{name}")
            self.assertGreater(path.stat().st_size, 200, f"web/{name} too small")

    def test_no_external_resources(self):
        for name in ("index.html", "river.css", "river.js"):
            text = read(name)
            self.assertIsNone(re.search(r"https?://", text),
                              f"external URL in web/{name}")
            self.assertIsNone(re.search(r"""(?:src|href)\s*=\s*["']//""", text),
                              f"protocol-relative URL in web/{name}")
            self.assertNotIn("@import", text, f"CSS import in web/{name}")
        html = read("index.html")
        self.assertIn('href="river.css"', html)
        self.assertIn('src="river.js"', html)

    def test_controls_and_ids_present(self):
        html = read("index.html")
        for element_id in (
            "river-canvas", "loading", "status-text", "simulation-label",
            "consumer-speed", "consumer-speed-value", "burst-btn",
            "pause-btn", "reset-btn", "trib-north", "trib-east", "trib-west",
            "quality-indicator", "queue-depth", "queue-capacity",
            "credits-available", "delivered-count", "dropped-count",
            "blocked-count",
        ):
            self.assertIn(f'id="{element_id}"', html, f"missing #{element_id}")
        self.assertIn("<canvas", html)
        self.assertIn('type="range"', html)          # consumer speed slider
        self.assertIn('type="checkbox"', html)       # tributary toggles

    def test_labels_for_every_control(self):
        html = read("index.html")
        for control_id in ("consumer-speed", "trib-north", "trib-east", "trib-west"):
            self.assertIn(f'for="{control_id}"', html,
                          f"no <label for={control_id}>")
        for text in ("Consumer speed", "burst", "Tributaries",
                     "North", "East", "West", "Quality", "Queue depth",
                     "Dropped / degraded"):
            self.assertIn(text, html, f"missing visible label: {text}")

    def test_labelled_simulation_loading_and_status(self):
        html = read("index.html")
        self.assertIn("Simulation", html)
        self.assertIn("not a live network connection", html)
        self.assertIn("Loading simulation", html)     # loading state
        self.assertIn('aria-live="polite"', html)     # status announcements
        self.assertIn('role="status"', html)
        # Status is text, not colour-only: quality/queue/counters are in the DOM.
        self.assertIn("never colour alone", html)

    def test_keyboard_and_reduced_motion(self):
        html, css, js = read("index.html"), read("river.css"), read("river.js")
        self.assertIn('tabindex="0"', html)           # canvas focusable
        self.assertIn(":focus-visible", css)          # visible focus ring
        self.assertIn("prefers-reduced-motion", css)
        self.assertIn("prefers-reduced-motion", js)   # JS honours it too
        self.assertIn("keydown", js)                  # Space pause / B burst

    def test_js_mirrors_protocol_rules(self):
        js = read("river.js")
        self.assertIn("[1, 2, 4, 8]", js)             # sampling divisors
        self.assertIn("0.75", js)                     # degrade above 75%
        self.assertIn("0.25", js)                     # recover below 25%
        self.assertIn("credits", js)
        self.assertIn("SIMULATION", js)
        # Vanilla JS: no module imports / fetches to anywhere.
        self.assertNotIn("fetch(", js)
        self.assertNotIn("import ", js)


if __name__ == "__main__":
    unittest.main()
