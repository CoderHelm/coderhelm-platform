"""Tests for domain_examples.py, on planted strings only."""

import contextlib
import io
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import domain_examples as d  # noqa: E402


def words(text, path="services/worker/src/passes/replay/cases/x.json"):
    return [w for _, w in d.scan(path, d.lines_in_scope(path, text, d.scope(path)))]


# The planted words come from the guard's own list, so no test line spells one.
def W(i):
    return d.DOMAIN_WORDS[i]


# Indexes into DOMAIN_WORDS: a place, a person, two durations, a hyphened
# word, a tool and a rule.
PLACE, PERSON, SHORT, LONG, HYPHENED, TOOL, RULE = 8, 7, 10, 11, 6, 12, 13


def camel(word):
    return "".join(p.capitalize() for p in word.replace("-", " ").split())


class Words(unittest.TestCase):
    def test_indexes_name_the_words_the_tests_plant(self):
        self.assertEqual(len(d.DOMAIN_WORDS), 14)
        self.assertEqual(len(W(PLACE)), 5)
        self.assertIn(" ", W(SHORT))
        self.assertIn("-", W(HYPHENED))

    def test_shop_examples_pass(self):
        text = "Add a filter by author to the catalog page.\nThe cart keeps the invoice total; orders sync nightly."
        self.assertEqual(words(text), [])

    def test_each_word_is_found(self):
        for w in d.DOMAIN_WORDS:
            self.assertEqual(words(f"An example about {w} here."), [w], w)

    def test_case_plurals_and_separators(self):
        self.assertEqual(words("Two " + W(PLACE).upper() + "S"), [W(PLACE)])
        self.assertEqual(words("the " + W(PERSON) + "es list"), [W(PERSON)])
        self.assertEqual(words("City Walk-" + W(SHORT).title()), [W(SHORT)])
        self.assertEqual(words(W(LONG).upper().replace(" ", "_") + " items"), [W(LONG)])
        self.assertEqual(words(W(HYPHENED).capitalize() + "s filter"), [W(HYPHENED)])
        self.assertEqual(words("services/" + W(TOOL).replace(" ", "-") + "-fn"), [W(TOOL)])
        self.assertEqual(words("the Example" + camel(W(RULE)) + " count"), [W(RULE)])

    def test_camel_case_counts_as_a_start(self):
        self.assertEqual(words("<" + camel(W(PERSON)) + "esCarousel />"), [W(PERSON)])
        self.assertEqual(words("dedupe" + camel(W(PLACE)) + "sBySlug"), [W(PLACE)])

    def test_words_inside_other_words_pass(self):
        self.assertEqual(words("re" + W(PLACE) + ", the stage" + W(PERSON) + ", " + W(PLACE)[:-1] + "ered"), [])

    def test_line_numbers(self):
        path = "docs/x.md"
        lines = list(enumerate(("ok\nok\nthe " + W(PLACE) + " opens").splitlines(), 1))
        self.assertEqual(d.scan(path, lines), [(3, W(PLACE))])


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
        self.assertEqual(d.scan(path, d.lines_in_scope(path, src, d.scope(path))), [(4, v), (9, c)])

    def test_allowlist_is_by_path_and_word(self):
        g, w = d.ALLOW[0]
        self.assertTrue(d.allowed(g, W(PLACE)) or w != "*")
        member = [w for g, w in d.ALLOW if g == "services/gateway/src/routes/auth.rs"][0]
        self.assertTrue(d.allowed("services/gateway/src/routes/auth.rs", member))
        self.assertFalse(d.allowed("services/gateway/src/routes/auth.rs", W(PLACE)))
        self.assertFalse(d.allowed("services/gateway/src/routes/api.rs", member))

    def test_word_list_is_generic(self):
        for w in d.DOMAIN_WORDS:
            self.assertRegex(w, r"^[a-z]+([ -][a-z]+)*$")


class Run(unittest.TestCase):
    def run_on(self, files):
        texts = dict(files)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            errors, warnings = d.check(list(texts), texts.get)
        return errors, warnings

    def test_planted_hit_fails(self):
        errors, warnings = self.run_on([("services/worker/src/passes/review_cases/x.json", '{"title": "Book the ' + W(3) + '"}')])
        self.assertEqual(len(errors), 1)
        self.assertIn("review_cases/x.json:1: '" + W(3) + "'", errors[0])
        self.assertEqual(warnings, [])

    def test_warn_only_paths_warn(self):
        errors, warnings = self.run_on([("docs/incidents/x.md", "A " + W(5) + " page.")])
        self.assertEqual(errors, [])
        self.assertEqual(len(warnings), 1)

    def test_main_exit_codes_on_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            os.makedirs(os.path.join(tmp, "docs"))
            bad = os.path.join("docs", "bad.md")
            good = os.path.join("docs", "good.md")
            with open(os.path.join(tmp, bad), "w") as f:
                f.write("Only one " + W(PLACE) + " chip shows.\n")
            with open(os.path.join(tmp, good), "w") as f:
                f.write("Only one author chip shows.\n")
            script = str(pathlib.Path(d.__file__).resolve())
            run = lambda p: subprocess.run([sys.executable, script, p], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(run(bad).returncode, 1)
            self.assertIn("docs/bad.md:1: '" + W(PLACE) + "'", run(bad).stdout)
            self.assertEqual(run(good).returncode, 0)


if __name__ == "__main__":
    unittest.main()
