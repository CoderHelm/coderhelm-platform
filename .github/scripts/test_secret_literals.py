import os
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(__file__))

import secret_literals as s  # noqa: E402

# Every forbidden shape is built here from parts, so this file's own lines
# never hold one.
WH = "whsec" + "_"
SK = "sk" + "_"
PK = "pk" + "_"
RK = "rk" + "_"
TAIL = "Ab12Cd34Ef56Gh78"  # digit, upper and lower case, 16 long


class SecretLiteralsTest(unittest.TestCase):
    def test_a_realistic_secret_fails(self):
        self.assertEqual(s.hits(f'const S = "{WH}' + "Q2xhcmFUaGVHb29zZUlzR3JleQ" + '";\n'), [1])

    def test_base64_with_plus_and_slash_fails(self):
        self.assertEqual(s.hits("x\n" + WH + "ab+cd/efGHijKLmnOP=\n"), [2])

    def test_example_values_pass(self):
        src = f'"{WH}example_current_secret"\n"{WH}example_rotated_secret"\n'
        self.assertEqual(s.hits(src), [])

    def test_hints_prefixes_and_patterns_pass(self):
        src = (
            f'hint: "{WH}…Q2c="\n'
            f'pub const SECRET_PREFIX: &str = "{WH}";\n'
            r'r"\b(?:chk|whsec)_[A-Za-z0-9]{16,}"' + "\n"
            f"secret.replace(/^{WH}/, '')\n"
        )
        self.assertEqual(s.hits(src), [])

    def test_fifteen_characters_pass(self):
        self.assertEqual(s.hits(WH + "a" * 15), [])
        self.assertEqual(s.hits(WH + "a" * 16), [1])

    def test_every_key_shape_fails(self):
        for prefix in (SK, RK, PK):
            for mode in ("live_", "test_"):
                with self.subTest(prefix=prefix, mode=mode):
                    self.assertEqual(s.line_hits(f'key = "{prefix}{mode}{TAIL}"'), ["Stripe key"])

    def test_short_key_examples_pass(self):
        self.assertEqual(s.hits(f'"{SK}test_..."\n"{PK}live_"\n"{SK}test_abc"\n'), [])

    def test_client_secret_fails(self):
        for p in ("pi", "seti"):
            line = f"{p}_{TAIL}" + "_secret_" + "Zy98Xw76Vu"
            self.assertIn("client secret", s.line_hits(line))

    def test_account_id_fails(self):
        self.assertEqual(s.line_hits("acct" + "_" + TAIL), ["Stripe account id"])
        self.assertEqual(s.line_hits("acct" + "_" + "short"), [])

    def test_every_object_id_prefix_fails(self):
        for prefix in s.ID_PREFIXES.split("|"):
            with self.subTest(prefix=prefix):
                self.assertIn("Stripe object id", s.line_hits(f"id: {prefix}_{TAIL}"))

    def test_ordinary_identifiers_pass(self):
        src = (
            "fn sub_command_handler_for_everything() {}\n"
            "let price_lookup_key_team_month = 1;\n"
            "in_progress_reviews_waiting_count\n"
            "evt_" + "abcdefghijklmnopq" + "\n"  # no digit, no upper case
            "cus_" + "ABCDEFGH12345678" + "\n"  # no lower case
            "card_" + "abcdefgh12345678" + "\n"  # no upper case
            "cus_" + "Ab1" + "\n"  # too short
        )
        self.assertEqual(s.hits(src), [])

    def test_test_placeholders_pass(self):
        src = (
            "cus_TEST_ACME sub_TEST_ACME price_TEST_TEAM_MONTH in_TEST_0001\n"
            "evt_TEST_0001 pm_TEST_VISA clock_TEST_" + TAIL + "\n"
            f"{WH}TEST_ONLY_NOT_A_SECRET\n"
            f"{SK}test_TEST_{TAIL}\n"
        )
        self.assertEqual(s.hits(src), [])

    def test_placeholder_does_not_cover_the_next_token(self):
        line = f"cus_TEST_ACME and cus_{TAIL}"
        self.assertEqual(s.line_hits(line), ["Stripe object id"])

    def test_the_denylist_matches_word_runs(self):
        deny = {s.name_hash("Zzqx Imaginary Corp"), s.name_hash("Quuxly")}
        self.assertTrue(s.denied("owned by ZZQX imaginary-corp, sadly", deny))
        self.assertTrue(s.denied("quuxly", deny))
        self.assertFalse(s.denied("Zzqx Imaginary", deny))
        self.assertFalse(s.denied("Quuxlyness", deny))
        self.assertFalse(s.denied("anything", set()))

    def test_name_hash_ignores_case_and_punctuation(self):
        self.assertEqual(s.name_hash("Zzqx  Imaginary, Corp."), s.name_hash("zzqx imaginary corp"))

    def test_the_denylist_holds_hashes_only(self):
        h = s.name_hash("Quuxly")
        self.assertEqual(s.load_denylist(f"# a comment\n\n{h}\n"), {h})
        self.assertEqual(s.load_denylist(f"{h.upper()}, {h}"), {h})
        self.assertEqual(s.load_denylist(""), set())
        with self.assertRaises(ValueError) as e:
            s.load_denylist("Quuxly")
        self.assertNotIn("Quuxly", str(e.exception))

    def test_no_list_of_names_in_the_repository(self):
        repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.assertFalse(any(f.endswith(".sha256") for f in os.listdir(repo)))

    def test_diff_mode_reads_only_added_lines(self):
        with tempfile.TemporaryDirectory() as d:
            def git(*a):
                subprocess.run(["git", "-C", d, *a], check=True, capture_output=True)

            git("init", "-q", "-b", "main")
            git("config", "user.email", "ci@example.com")
            git("config", "user.name", "CI")
            git("config", "commit.gpgsign", "false")
            with open(os.path.join(d, "a.txt"), "w") as fh:
                fh.write(f"old cus_{TAIL}\nkeep\n")
            git("add", ".")
            git("commit", "-q", "-m", "base")
            with open(os.path.join(d, "a.txt"), "a") as fh:
                fh.write(f"new sub_{TAIL}\n")
            git("commit", "-q", "-am", "next")
            cwd = os.getcwd()
            os.chdir(d)
            try:
                added = s.added_lines("HEAD~1")
            finally:
                os.chdir(cwd)
            self.assertEqual(added, {"a.txt": [(3, f"new sub_{TAIL}")]})


if __name__ == "__main__":
    unittest.main()
