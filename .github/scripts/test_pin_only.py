import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))

from pin_only import pin_only, push_pin_only  # noqa: E402

PARENT = "a" * 40
PIN = ["selfhost/versions.json"]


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


def answers(verdict):
    asked = []

    def ci(sha):
        asked.append(sha)
        if isinstance(verdict, Exception):
            raise verdict
        return verdict

    return ci, asked


class PushPinOnly(unittest.TestCase):
    def test_the_pin_alone_on_a_green_parent(self):
        ci, asked = answers("green")
        self.assertTrue(push_pin_only(PIN, PARENT, PARENT, ci))
        self.assertEqual(asked, [PARENT])

    def test_a_parent_that_did_not_pass_runs_everything(self):
        for verdict in ["red", "pending", None, "", "success", RuntimeError("HTTP 403")]:
            ci, _ = answers(verdict)
            self.assertFalse(push_pin_only(PIN, PARENT, PARENT, ci), verdict)

    def test_anything_else_runs_everything(self):
        for paths in [
            [],
            ["selfhost/versions.json", "README.md"],
            ["services/Cargo.lock"],
            ["selfhost/versions.json.bak"],
        ]:
            ci, asked = answers("green")
            self.assertFalse(push_pin_only(paths, PARENT, PARENT, ci), paths)
            self.assertEqual(asked, [])

    def test_a_push_of_more_than_the_one_commit_runs_everything(self):
        ci, asked = answers("green")
        self.assertFalse(push_pin_only(PIN, PARENT, "b" * 40, ci))
        self.assertFalse(push_pin_only(PIN, PARENT, "", ci))
        self.assertEqual(asked, [])

    def test_no_parent_runs_everything(self):
        for parent in ["", "abc", None]:
            ci, asked = answers("green")
            self.assertFalse(push_pin_only(PIN, parent, parent, ci), parent)
            self.assertEqual(asked, [])


if __name__ == "__main__":
    unittest.main()
