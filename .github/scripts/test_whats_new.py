import json
import os
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(__file__))
import whats_new as w  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))


def note(date, title, body, **extra):
    head = [f"date: {date}", f"title: {title}"] + [f"{k}: {v}" for k, v in extra.items()]
    return "---\n" + "\n".join(head) + "\n---\n\n" + body + "\n"


class WhatsNew(unittest.TestCase):
    def test_a_note_with_its_own_fields(self):
        n = w.read_note("2030-03-07-epics-in-voyages.md", note(
            "2030-03-07", "Your open Jira epics show up in Voyages", "- **Your epics.** Each one is a voyage.",
            short="Jira epics in Voyages", area="Voyages", summary="Each open epic is a voyage, kept in sync.",
            link="/voyages/"))
        self.assertEqual(n, {"id": "2030-03-07-epics-in-voyages", "date": "2030-03-07",
                             "title": "Your open Jira epics show up in Voyages", "short": "Jira epics in Voyages",
                             "area": "Voyages", "summary": "Each open epic is a voyage, kept in sync.",
                             "link": "/voyages/"})

    def test_the_summary_falls_back_to_the_first_sentence_past_the_lead_in(self):
        n = w.read_note("2030-03-05-faster-reviews.md", note(
            "2030-03-05", "Reviews finish in half the time",
            "- **Faster reviews.** Reviews of large pull requests start [right away](https://x.example/a), "
            "with `review` on. The rest is the same.\n- **More.** Other things."))
        self.assertEqual(n["summary"], "Reviews of large pull requests start right away, with review on.")
        self.assertEqual((n["short"], n["area"], n["link"]), ("", "", ""))

    def test_left_out(self):
        self.assertIsNone(w.read_note("2030-03-05-pictures.md", note("2030-03-05", "Docs pictures", "x", email="no")))
        self.assertIsNone(w.read_note("2030-03-05-x.md", "no front matter"))
        self.assertIsNone(w.read_note("README.md", note("2030-03-05", "t", "x")))

    def test_only_app_pages_and_docs_are_links(self):
        self.assertEqual(w.link_of("/settings/system/#version"), "/settings/system/#version")
        self.assertEqual(w.link_of("https://docs.coderhelm.com/voyages/"), "https://docs.coderhelm.com/voyages/")
        for bad in ("//evil.example/", "https://evil.example/", "javascript:alert(1)", "/a b"):
            self.assertEqual(w.link_of(bad), "", bad)

    def test_the_file_is_newest_first_and_a_commit_without_notes_writes_nothing(self):
        with tempfile.TemporaryDirectory() as d:
            r = subprocess.run([sys.executable, os.path.join(HERE, "whats_new.py"), d], capture_output=True, text=True)
            self.assertEqual((r.returncode, r.stdout), (3, ""))
            folder = os.path.join(d, w.NOTES_DIR)
            os.makedirs(folder)
            for name, text in {
                "2030-03-01-older.md": note("2030-03-01", "Older", "- Older thing."),
                "2030-03-09-newer.md": note("2030-03-09", "Newer", "- Newer thing."),
                "README.md": "# How to add a note\n",
            }.items():
                with open(os.path.join(folder, name), "w") as f:
                    f.write(text)
            r = subprocess.run([sys.executable, os.path.join(HERE, "whats_new.py"), d], capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stderr)
            doc = json.loads(r.stdout)
            self.assertEqual(doc["schema"], 1)
            self.assertEqual([n["id"] for n in doc["notes"]], ["2030-03-09-newer", "2030-03-01-older"])


if __name__ == "__main__":
    unittest.main()
