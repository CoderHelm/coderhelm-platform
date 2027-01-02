import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))

from ui_proof_affected import FILES, affected  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), "..", "..")


class UiProofAffected(unittest.TestCase):
    def test_what_the_browser_test_covers(self):
        for path in [
            "services/common/src/ui_proof/decision.rs",
            "services/worker/ui_proof/driver.mjs",
            "services/worker/ui_proof/fixture/shop/server.mjs",
            *FILES,
        ]:
            self.assertTrue(affected([path, "docs/runs.md"]), path)

    def test_every_file_named_is_there(self):
        for path in FILES:
            self.assertTrue(os.path.exists(os.path.join(ROOT, path)), path)

    def test_other_changes_skip_it_and_no_answer_runs_it(self):
        self.assertFalse(affected(["services/gateway/src/main.rs", "docs/runs.md"]))
        self.assertTrue(affected([]))
        self.assertTrue(affected([""]))


if __name__ == "__main__":
    unittest.main()
