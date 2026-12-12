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

    def test_wrapped_reference(self):
        errors, count = self.check('[valid]:\n  guide.md#setup\n[missing]:\n  absent.md\n')
        self.assertEqual(count, 2)
        self.assertEqual(errors, ["docs/index.md:4: missing local link target absent.md"])

    def test_code_examples_and_footnotes(self):
        for fence in ("````", "~~~"):
            with self.subTest(fence=fence):
                text = (f"{fence}markdown\n[example]: missing.md\n```\n[code]: more.md\n"
                        f"{fence}\n\t[indented]: missing.md\n[^note]: A footnote.\n"
                        "[real]: missing.md\n")
                errors, count = self.check(text)
                self.assertEqual(count, 1)
                self.assertEqual(errors, ["docs/index.md:8: missing local link target missing.md"])

    def test_symlink_to_document_root(self):
        alias = self.root / "alias"
        alias.symlink_to(self.docs, target_is_directory=True)
        self.assertEqual(check_local_links(alias / "index.md", "[guide]: guide.md", alias),
                         ([], 1))

    def test_list_fence_and_escaped_title(self):
        errors, count = self.check('- ~~~markdown\n  [example]: absent.md\n  ~~~\n\n'
                                   r'[real]: missing.md "Read \"Setup\" first"')
        self.assertEqual(count, 1)
        self.assertEqual(errors, ["docs/index.md:5: missing local link target missing.md"])


if __name__ == "__main__":
    unittest.main()
