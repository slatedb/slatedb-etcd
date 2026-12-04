"""Tests for local links in published Markdown documents."""

from pathlib import Path
import tempfile
import unittest

import importlib.util

check_public_path = Path(__file__).with_name("check-public.py")
spec = importlib.util.spec_from_file_location("check_public", check_public_path)
if spec is None or spec.loader is None:
    raise RuntimeError(f"Cannot load {check_public_path}")
check_public = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check_public)
check_local_links = check_public.check_local_links


class PublicLinkTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.docs = self.root / "docs"
        self.docs.mkdir()
        self.page = self.docs / "index.md"
        (self.docs / "guide.md").write_text("# Guide\n\n## Setup\n", encoding="utf-8")

    def tearDown(self):
        self.temp.cleanup()

    def check(self, text):
        return check_local_links(self.page, text, self.root)

    def test_valid_inline_and_reference_links(self):
        errors, count = self.check(
            "[inline](guide.md#setup)\n\n[guide]: <guide.md#setup> \"Guide\"\n"
        )
        self.assertEqual(errors, [])
        self.assertEqual(count, 2)

    def test_missing_inline_file_is_reported(self):
        errors, count = self.check("[missing](not-here.md)\n")
        self.assertEqual(count, 1)
        self.assertEqual(len(errors), 1)
        self.assertIn("missing local link target not-here.md", errors[0])

    def test_missing_section_is_reported(self):
        errors, count = self.check("[missing section](guide.md#absent)\n")
        self.assertEqual(count, 1)
        self.assertEqual(len(errors), 1)
        self.assertIn("missing section guide.md#absent", errors[0])

    def test_missing_reference_target_is_reported(self):
        errors, count = self.check("[inventory]: ../tests/compat/missing.json\n")
        self.assertEqual(count, 1)
        self.assertEqual(len(errors), 1)
        self.assertIn("missing local link target ../tests/compat/missing.json", errors[0])


if __name__ == "__main__":
    unittest.main()
