import os
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(__file__))

from incremental_sessions import main, prune  # noqa: E402


def session(crate, stem, end, mtime):
    d = crate / f"{stem}-{end}"
    d.mkdir(parents=True)
    (d / "query-cache.bin").write_bytes(b"x" * 10)
    (crate / f"{stem}.lock").write_bytes(b"")
    os.utime(d, (mtime, mtime))
    return d


class IncrementalSessions(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self.tmp.name) / "incremental"

    def tearDown(self):
        self.tmp.cleanup()

    def names(self, crate):
        return sorted(p.name for p in crate.iterdir())

    def test_keeps_the_newest_finished_session_of_each_crate(self):
        gw = self.root / "gateway-06vz"
        old = session(gw, "s-hp68x71o7z-1jeehb6", "5rfb0tj7d2", 1000)
        new = session(gw, "s-hp68xz1j07-10ij7h8", "5rfb0tj7d2", 2000)
        common = self.root / "common-3inx"
        only = session(common, "s-hp68wu6jw8-01hc9rq", "bhfc1nnaer", 1500)

        kept = prune(self.root)

        self.assertEqual(sorted(kept), sorted([new, only]))
        self.assertFalse(old.exists())
        self.assertEqual(self.names(gw), ["s-hp68xz1j07-10ij7h8-5rfb0tj7d2", "s-hp68xz1j07-10ij7h8.lock"])
        self.assertEqual(self.names(common), ["s-hp68wu6jw8-01hc9rq-bhfc1nnaer", "s-hp68wu6jw8-01hc9rq.lock"])

    def test_a_session_still_being_written_is_never_kept(self):
        gw = self.root / "gateway-06vz"
        done = session(gw, "s-a-1", "svh", 1000)
        working = session(gw, "s-b-2", "working", 3000)

        self.assertEqual(prune(self.root), [done])
        self.assertFalse(working.exists())
        self.assertEqual(self.names(gw), ["s-a-1-svh", "s-a-1.lock"])

    def test_a_crate_with_no_finished_session_is_removed(self):
        gw = self.root / "gateway-06vz"
        session(gw, "s-b-2", "working", 3000)

        self.assertEqual(prune(self.root), [])
        self.assertFalse(gw.exists())

    def test_a_crate_this_build_did_not_use_is_removed(self):
        used = self.root / "gateway-06vz"
        new = session(used, "s-b-2", "svh", 2000)
        stale = self.root / "gateway-old1"
        session(stale, "s-a-1", "svh", 1000)
        marker = pathlib.Path(self.tmp.name) / "started"
        marker.write_bytes(b"")
        os.utime(marker, (1500, 1500))

        self.assertEqual(main(["incremental_sessions.py", "--since", str(marker), str(self.root)]), 0)
        self.assertFalse(stale.exists())
        self.assertTrue(new.exists())

    def test_no_directory_is_nothing_to_do(self):
        self.assertEqual(prune(self.root), [])
        self.assertEqual(main(["incremental_sessions.py", str(self.root)]), 0)
        self.assertEqual(main(["incremental_sessions.py"]), 2)
        self.assertEqual(main(["incremental_sessions.py", "--since"]), 2)


if __name__ == "__main__":
    unittest.main()
