import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))

import secret_literals as s  # noqa: E402

PREFIX = "whsec" + "_"  # kept out of this file's own lines' reach


class SecretLiteralsTest(unittest.TestCase):
    def test_a_realistic_secret_fails(self):
        self.assertEqual(s.hits(f'const S = "{PREFIX}' + "Q2xhcmFUaGVHb29zZUlzR3JleQ" + '";\n'), [1])

    def test_base64_with_plus_and_slash_fails(self):
        self.assertEqual(s.hits("x\n" + PREFIX + "ab+cd/efGHijKLmnOP=\n"), [2])

    def test_example_values_pass(self):
        src = f'"{PREFIX}example_current_secret"\n"{PREFIX}example_rotated_secret"\n'
        self.assertEqual(s.hits(src), [])

    def test_hints_prefixes_and_patterns_pass(self):
        src = (
            f'hint: "{PREFIX}…Q2c="\n'
            f'pub const SECRET_PREFIX: &str = "{PREFIX}";\n'
            r'r"\b(?:chk|whsec)_[A-Za-z0-9]{16,}"' + "\n"
            f"secret.replace(/^{PREFIX}/, '')\n"
        )
        self.assertEqual(s.hits(src), [])

    def test_fifteen_characters_pass(self):
        self.assertEqual(s.hits(PREFIX + "a" * 15), [])
        self.assertEqual(s.hits(PREFIX + "a" * 16), [1])


if __name__ == "__main__":
    unittest.main()
