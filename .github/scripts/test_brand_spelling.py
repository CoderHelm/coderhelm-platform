import os
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(__file__))

import brand_spelling as b  # noqa: E402

OLD = "Coder" + "helm"  # kept out of this file's own literals' reach
SPACED = "Coder" + " Helm"


def words(path, src):
    return [w for _, _, w in b.hits(path, src)]


class RustTest(unittest.TestCase):
    def test_a_string_literal_is_read(self):
        self.assertEqual(words("a.rs", f'let s = "There is no way around it inside {OLD}.";\n'), [OLD])

    def test_after_an_escape_is_read(self):
        self.assertEqual(words("a.rs", f'let s = "one\\n\\n{OLD} can\'t read it";\n'), [OLD])

    def test_raw_strings_and_comments_are_read(self):
        src = f'const P: &str = r#"You work for {OLD}"#;\n// {OLD} keeps it\n/* {SPACED} */\n'
        self.assertEqual(words("a.rs", src), [OLD, OLD, SPACED])

    def test_code_is_not_read(self):
        src = (
            f"enum Transport {{ {OLD}, Own }}\n"
            f"let t = Transport::{OLD};\n"
            f"struct {OLD}Config;\n"
            f"fn f<'a>(x: &'a str) -> char {{ '\"' }}\n"
        )
        self.assertEqual(words("a.rs", src), [])

    def test_identifiers_in_strings_are_not_words(self):
        src = f'let r = "role/{OLD}ReadOnly"; let k = "Custom::{OLD}Report";\n'
        self.assertEqual(words("a.rs", src), [])

    def test_a_type_path_in_a_comment_is_code(self):
        self.assertEqual(words("a.rs", f"/// See [`BilledTo::{OLD}`].\n"), [])

    def test_a_lifetime_does_not_open_a_string(self):
        src = f"fn f<'a>(x: &'a str) {{}}\nlet s = \"{OLD} reads\";\n"
        self.assertEqual(words("a.rs", src), [OLD])


class AllowTest(unittest.TestCase):
    def test_user_agents_tags_and_the_bot_login_stay(self):
        for src in [
            f'.header("User-Agent", "{OLD}-bot")\n',
            f'.header("User-Agent", "{OLD}")\n',
            f'const USER_AGENT: &str = "{OLD} (read-only lookups)";\n',
            f'.user_agent("{OLD}-Tools/1.0")\n',
            f'let k = "{OLD}:Role";\n',
            f'let p = json!({{"merged_by": {{"login": "{OLD}[bot]"}}}});\n',
            f'let s = "Apps, Connected apps, {OLD}, View app details";\n',
        ]:
            self.assertEqual(words("a.rs", src), [], src)

    def test_a_marked_line_stays(self):
        src = f'.item("actor", attr_s("{OLD}")) // brand-spelling: allow: stored audit actor\n'
        self.assertEqual(words("a.rs", src), [])
        self.assertEqual(words("a.rs", f'.item("actor", attr_s("{OLD}"))\n'), [OLD])

    def test_the_mark_covers_its_own_line_or_the_next(self):
        src = f'let a = "{OLD}"; // brand-spelling: allow: why\nlet b = "{OLD}";\n'
        self.assertEqual([line for line, _, _ in b.hits("a.rs", src)], [2])
        src = f'// brand-spelling: allow: why\nlet a = "{OLD}";\nlet b = "{OLD}";\n'
        self.assertEqual([line for line, _, _ in b.hits("a.rs", src)], [3])
        # Only a comment of its own carries it to the next line.
        src = f'let x = "brand-spelling: allow";\nlet a = "{OLD}";\n'
        self.assertEqual([line for line, _, _ in b.hits("a.rs", src)], [2])


class OtherFilesTest(unittest.TestCase):
    def test_python_strings_and_comments_are_read_and_code_is_not(self):
        src = f'# {OLD} lambda\n{OLD}Thing = 1\nmsg = "Start again in {OLD}."\n'
        self.assertEqual([(line, w) for line, _, w in b.hits("h.py", src)], [(1, OLD), (3, OLD)])

    def test_prose_and_templates_are_read_whole(self):
        self.assertEqual(words("docs/x.md", f"Connect {OLD} to Jira.\n"), [OLD])
        self.assertEqual(words("e.html", f"<title>Access Denied - {SPACED}</title>"), [SPACED])
        self.assertEqual(words("s.ts", f'subjectPart: "Reset your {OLD} password",'), [OLD])

    def test_the_right_spelling_and_hosts_pass(self):
        src = 'CoderHelm reads https://docs.coderhelm.com and the coderhelm label.\n'
        self.assertEqual(words("docs/x.md", src), [])

    def test_skipped_paths(self):
        self.assertFalse(b.checked("vendor/x/readme.md"))
        self.assertFalse(b.checked("coderhelm-jira/manifest.yml"))
        self.assertFalse(b.checked("infra/node_modules/a/index.js"))
        self.assertFalse(b.checked("logo.png"))
        self.assertTrue(b.checked("services/gateway/src/routes/require_sso.rs"))
        self.assertTrue(b.checked("docs/self-host/hybrid.md"))


class MainTest(unittest.TestCase):
    def test_a_planted_hit_fails_and_a_clean_file_passes(self):
        with tempfile.TemporaryDirectory() as d:
            bad = os.path.join(d, "require_sso.rs")
            good = os.path.join(d, "ok.rs")
            with open(bad, "w") as f:
                f.write(f'fn w() -> &\'static str {{ "There is no way around it inside {OLD}" }}\n')
            with open(good, "w") as f:
                f.write('fn w() -> &\'static str { "There is no way around it inside CoderHelm" }\n')
            script = os.path.join(os.path.dirname(__file__), "brand_spelling.py")
            out = subprocess.run([sys.executable, script, bad], capture_output=True, text=True)
            self.assertEqual(out.returncode, 1)
            self.assertIn("line=1,col=", out.stdout)
            out = subprocess.run([sys.executable, script, good], capture_output=True, text=True)
            self.assertEqual(out.returncode, 0, out.stdout)


if __name__ == "__main__":
    unittest.main()
