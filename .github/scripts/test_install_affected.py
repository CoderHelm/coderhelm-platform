import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))

from install_affected import affects_install, install_affected  # noqa: E402


def answer(paths):
    return "true" if install_affected(paths) else "false"


class InstallAffected(unittest.TestCase):
    def test_what_the_install_test_covers(self):
        for path in [
            "services/runner/src/main.rs",
            "services/runner/tests/setup_terminal.rs",
            "services/runner-api/src/lib.rs",
            "scripts/runner/install.sh",
            "services/gateway/src/routes/local_runs/e2e.rs",
            "services/common/src/local_runs/dashboard_routes.txt",
            "services/Cargo.lock",
            ".github/workflows/ci.yml",
            ".github/scripts/install_affected.py",
        ]:
            self.assertTrue(affects_install(path), path)
            self.assertEqual(answer([path]), "true", path)

    def test_other_changes_skip_it(self):
        for paths in [
            ["services/worker/src/main.rs"],
            ["services/gateway/src/routes/billing.rs"],
            ["services/common/src/runs.rs"],
            ["docs/local-runs.md", "selfhost/versions.json"],
            ["services/runner.md"],
            [".github/workflows/deploy.yml"],
        ]:
            self.assertEqual(answer(paths), "false", paths)

    def test_one_covered_file_among_others_runs_it(self):
        self.assertEqual(answer(["README.md", "scripts/runner/install.sh"]), "true")

    def test_no_files_runs_it(self):
        self.assertEqual(answer([]), "true")
        self.assertEqual(answer(["", "  "]), "true")


if __name__ == "__main__":
    unittest.main()
