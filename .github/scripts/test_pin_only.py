import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))

from pin_only import pin_only  # noqa: E402


class PinOnly(unittest.TestCase):
    def test_the_pin_alone(self):
        self.assertTrue(pin_only(["selfhost/versions.json"]))
        self.assertTrue(pin_only(["selfhost/versions.json", ""]))

    def test_nothing_changed_runs_everything(self):
        self.assertFalse(pin_only([]))
        self.assertFalse(pin_only(["", "  "]))

    def test_anything_else_runs_everything(self):
        for paths in [
            ["selfhost/versions.json", "README.md"],
            ["selfhost/versions.json", ".github/workflows/ci.yml"],
            ["selfhost/install.sh"],
            ["selfhost/versions.json.bak"],
            ["other/selfhost/versions.json"],
            ["scripts/check-dashboard-ref.mjs"],
        ]:
            self.assertFalse(pin_only(paths), paths)


if __name__ == "__main__":
    unittest.main()
