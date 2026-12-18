import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))

from cache_budget import family, retired, superseded, total  # noqa: E402

MAIN = "refs/heads/main"


def c(key, created, ref=MAIN, size=100):
    return {"id": hash((key, ref, created)), "key": key, "ref": ref, "createdAt": created, "sizeInBytes": size}


class CacheBudget(unittest.TestCase):
    def test_families(self):
        self.assertEqual(family("v0-rust-rust-gateway-Linux-x64-bdcd9416-2d590c1b"), "v0-rust-rust-gateway-Linux-x64")
        self.assertEqual(
            family("install-e2e-incremental-macOS-ARM64-50eb3cdadd8c0453c1944faacf746ba2a482f894"),
            "install-e2e-incremental-macOS-ARM64",
        )
        self.assertEqual(
            family("setup-zig-cache-v2-build-zig-x86_64-linux-0.17.0--50148588998-2"),
            "setup-zig-cache-v2-build-zig-x86_64-linux-0.17.0",
        )
        self.assertEqual(
            family("codeql-overlay-base-database-2-a84155eaf49db831-python-2.27.7-"
                   "5fec36081c8fff5e59cc266c3114c636a7441107-50144704484-1"),
            "codeql-overlay-base-database-2-a84155eaf49db831-python-2.27.7",
        )
        # Two lockfiles are two caches, never one family.
        self.assertIsNone(family("node-cache-Linux-x64-npm-60b4ab2993e57f930697dba6b0d3ed78f33787fb499b1cb415445bae7e1eab02"))
        self.assertIsNone(family("setup-zig-tarball-zig-x86_64-linux-0.17.0"))

    def test_only_older_saves_of_a_family_on_main_go(self):
        old = c("v0-rust-rust-gateway-Linux-x64-bdcd9416-11111111", "2026-12-16T01:00:00Z")
        new = c("v0-rust-rust-gateway-Linux-x64-bdcd9416-22222222", "2026-12-17T01:00:00Z")
        other = c("v0-rust-rust-worker-Linux-x64-bdcd9416-11111111", "2026-12-15T01:00:00Z")
        pr = c("v0-rust-rust-gateway-Linux-x64-bdcd9416-00000000", "2026-12-14T01:00:00Z", ref="refs/pull/7/merge")
        node = c("node-cache-Linux-x64-npm-aaaa", "2026-12-01T01:00:00Z")
        self.assertEqual(superseded([old, new, other, pr, node]), [old])

    def test_retired_keys_on_main_go(self):
        gone = c("v0-rust-plan-Linux-x64-0c0b627b-2d590c1b", "2026-12-17T01:00:00Z")
        kept = c("v0-rust-rust-gateway-Linux-x64-bdcd9416-2d590c1b", "2026-12-17T01:00:00Z")
        pr = c("v0-rust-plan-Linux-x64-0c0b627b-2d590c1b", "2026-12-17T01:00:00Z", ref="refs/pull/7/merge")
        self.assertEqual(retired([gone, kept, pr]), [gone])

    def test_total(self):
        self.assertEqual(total([c("a", "1", size=3), c("b", "2", size=4)]), 7)


if __name__ == "__main__":
    unittest.main()
