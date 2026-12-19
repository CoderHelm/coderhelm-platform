"""Tests for domain_examples.py, on planted strings only.

The tests plant words from their own invented list (WORDS), hashed with
their own salt when the tests run; the guard's real list is only checked
for its shape and against plain shop text.
"""

import contextlib
import io
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import domain_examples as d  # noqa: E402

# An invented list in the shape of the real one: one-word and two-word
# entries, and one with a hyphen.
WORDS = ["lantern", "quill", "tea kettle", "kite string", "jam-jar", "ledger book", "moth"]
SALT = "test-salt"
HASHES = {d.digest(w, SALT) for w in WORDS}

# Indexes into WORDS: a place, a person, two two-word entries, a hyphened
# entry and two more two-word entries.
PLACE, PERSON, SHORT, LONG, HYPHENED, TOOL, RULE = 0, 1, 2, 3, 4, 5, 3


def W(i):
    return WORDS[i]


def K(i):
    return d.key(WORDS[i])


def words(text, path="services/worker/src/passes/replay/cases/x.json"):
    return [w for _, w in d.scan(path, d.lines_in_scope(path, text, d.scope(path)), HASHES, SALT)]


def camel(word):
    return "".join(p.capitalize() for p in word.replace("-", " ").split())


class Words(unittest.TestCase):
    def test_the_real_list_is_hashes_only(self):
        self.assertGreaterEqual(len(d.WORD_HASHES), 10)
        for h in d.WORD_HASHES:
            self.assertRegex(h, r"^[0-9a-f]{64}$")
        self.assertRegex(d.SALT, r"^[0-9a-f]{32}$")
        source = pathlib.Path(d.__file__).read_text()
        self.assertNotIn("DOMAIN_WORDS", source)

    def test_allow_entries_name_listed_hashes(self):
        for g, w in d.ALLOW:
            self.assertTrue(w == "*" or w in d.WORD_HASHES, g)

    def test_shop_examples_pass_the_real_list(self):
        text = "Add a filter by author to the catalog page.\nThe cart keeps the invoice total; orders sync nightly."
        path = "services/worker/src/passes/replay/cases/x.json"
        self.assertEqual(d.scan(path, list(enumerate(text.splitlines(), 1))), [])

    def test_each_word_is_found(self):
        for i, w in enumerate(WORDS):
            self.assertEqual(words(f"An example about {w} here."), [K(i)], w)

    def test_case_plurals_and_separators(self):
        self.assertEqual(words("Two " + W(PLACE).upper() + "S"), [K(PLACE)])
        self.assertEqual(words("the " + W(PERSON) + "s list"), [K(PERSON)])
        self.assertEqual(words("City Walk-" + W(SHORT).title()), [K(SHORT)])
        self.assertEqual(words(W(LONG).upper().replace(" ", "_") + " items"), [K(LONG)])
        self.assertEqual(words(W(HYPHENED).capitalize() + "s filter"), [K(HYPHENED)])
        self.assertEqual(words("services/" + W(TOOL).replace(" ", "-") + "-fn"), [K(TOOL)])
        self.assertEqual(words("the Example" + camel(W(RULE)) + " count"), [K(RULE)])
        self.assertEqual(words(W(SHORT).replace(" ", "") + "ing"), [K(SHORT)])

    def test_camel_case_counts_as_a_start(self):
        self.assertEqual(words("<" + camel(W(PERSON)) + "sCarousel />"), [K(PERSON)])
        self.assertEqual(words("dedupe" + camel(W(PLACE)) + "sBySlug"), [K(PLACE)])

    def test_words_inside_other_words_pass(self):
        self.assertEqual(words("re" + W(PLACE) + ", the stage" + W(PERSON) + ", " + W(PLACE)[:-1] + "ered"), [])

    def test_parts_too_far_apart_pass(self):
        a, b = W(SHORT).split()
        self.assertEqual(words(f"{a}, {b}"), [])
        self.assertEqual(words(f"{a}  {b}"), [])

    def test_line_numbers(self):
        path = "docs/x.md"
        lines = list(enumerate(("ok\nok\nthe " + W(PLACE) + " opens").splitlines(), 1))
        self.assertEqual(d.scan(path, lines, HASHES, SALT), [(3, K(PLACE))])

    def test_a_hit_prints_no_word_from_the_real_list(self):
        self.assertEqual(d.key("Two-Word phrase"), "twowordphrase")
        self.assertEqual(len(d.digest("x")), 64)


class Scope(unittest.TestCase):
    def test_what_is_read(self):
        for path in (
            "docs/criteria-trace.md",
            "docs/api/openapi.json",
            "docs/incidents/x.md",
            "services/worker/src/passes/incidents/x.rs",
            "services/worker/src/passes/review_cases/policy/x.json",
            "services/worker/src/passes/replay/cases/01.json",
            "services/gateway/src/routes/chat_eval_cases.json",
            "services/worker/src/passes/log_fix_eval.json",
            "services/common/src/e2e/testdata/x.json",
            "services/common/tests/fixtures/x.json",
            "services/common/src/notify/golden/x.json",
            "lambda/tests/test_x.py",
            "coderhelm-jira/test/x.test.js",
            "services/worker/floorplan/fixtures/x/a.tsx",
            "services/worker/floorplan/driver.test.mjs",
        ):
            self.assertEqual(d.scope(path), "all", path)
        self.assertEqual(d.scope("services/common/src/ci_repro.rs"), "rust-tests")
        for path in ("README.md", "infra/lib/access.ts", "lambda/log-analyzer/handler.py", ".github/scripts/domain_examples.py"):
            self.assertIsNone(d.scope(path), path)

    def test_rust_reads_the_test_module_and_examples_only(self):
        v, c = W(PLACE), W(PERSON)
        src = (
            f"//! A {v} in a doc comment is product prose.\n"
            "#[cfg(test)]\nfn helper() {}\n"
            f'#[schema(example = "the {v} opens")]\n'
            "pub fn f() {}\n"
            "#[cfg(test)]\n#[allow(clippy::x)]\nmod tests {\n"
            f'    const T: &str = "a {c}";\n'
            "}\n"
        )
        path = "services/gateway/src/routes/api.rs"
        found = d.scan(path, d.lines_in_scope(path, src, d.scope(path)), HASHES, SALT)
        self.assertEqual(found, [(4, K(PLACE)), (9, K(PERSON))])

    def test_allowlist_is_by_path_and_word_hash(self):
        allow = [("services/gateway/src/routes/auth.rs", d.digest(W(PERSON), SALT)), ("docs/list.txt", "*")]
        original = d.ALLOW
        d.ALLOW = allow
        try:
            self.assertTrue(d.allowed("services/gateway/src/routes/auth.rs", K(PERSON), SALT))
            self.assertFalse(d.allowed("services/gateway/src/routes/auth.rs", K(PLACE), SALT))
            self.assertFalse(d.allowed("services/gateway/src/routes/api.rs", K(PERSON), SALT))
            self.assertTrue(d.allowed("docs/list.txt", K(PLACE), SALT))
        finally:
            d.ALLOW = original

    def test_word_list_is_generic(self):
        for w in WORDS:
            self.assertRegex(w, r"^[a-z]+([ -][a-z]+)*$")


class Run(unittest.TestCase):
    def run_on(self, files):
        texts = dict(files)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            errors, warnings = d.check(list(texts), texts.get, HASHES, SALT)
        return errors, warnings

    def test_planted_hit_fails(self):
        errors, warnings = self.run_on([("services/worker/src/passes/review_cases/x.json", '{"title": "Book the ' + W(LONG) + '"}')])
        self.assertEqual(len(errors), 1)
        self.assertIn("review_cases/x.json:1: '" + K(LONG) + "'", errors[0])
        self.assertEqual(warnings, [])

    def test_warn_only_paths_warn(self):
        errors, warnings = self.run_on([("docs/incidents/x.md", "A " + W(TOOL) + " page.")])
        self.assertEqual(errors, [])
        self.assertEqual(len(warnings), 1)

    def test_main_exit_codes_on_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            os.makedirs(os.path.join(tmp, "docs"))
            bad = os.path.join("docs", "bad.md")
            good = os.path.join("docs", "good.md")
            listed = os.path.join(tmp, "words.txt")
            with open(listed, "w") as f:
                f.write("\n".join(WORDS) + "\n")
            with open(os.path.join(tmp, bad), "w") as f:
                f.write("Only one " + W(PLACE) + " chip shows.\n")
            with open(os.path.join(tmp, good), "w") as f:
                f.write("Only one author chip shows.\n")
            script = str(pathlib.Path(d.__file__).resolve())
            run = lambda p: subprocess.run([sys.executable, script, "--words", listed, p], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(run(bad).returncode, 1)
            self.assertIn("docs/bad.md:1: '" + K(PLACE) + "'", run(bad).stdout)
            self.assertEqual(run(good).returncode, 0)
            hashed = subprocess.run([sys.executable, script, "--hash", "Jam-Jar"], capture_output=True, text=True)
            self.assertEqual(hashed.stdout.strip(), d.digest("jamjar"))
            self.assertTrue(re.fullmatch(r"[0-9a-f]{64}", hashed.stdout.strip()))


if __name__ == "__main__":
    unittest.main()
