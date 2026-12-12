"""Check the test selection of check-compat.py."""

from contextlib import nullcontext
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "check_compat", Path(__file__).with_name("check-compat.py"))
compat = importlib.util.module_from_spec(spec)
sys.modules["check_compat"] = compat
spec.loader.exec_module(compat)


def module(root, files):
    (root / "go.mod").write_text("module fixture\n\ngo 1.24\n")
    for name, text in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)


UNTAGGED = 'package {0}\n\nimport "testing"\n\nfunc {1}(t *testing.T) {{}}\n'
TAGGED = "//go:build upstream\n\n" + UNTAGGED


class TaggedOnly(unittest.TestCase):
    def test_skip_names_only_untagged_tests(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            module(root, {"a_test.go": UNTAGGED.format("fixture", "TestLocal"),
                          "b_test.go": TAGGED.format("fixture", "TestImported"),
                          "cmd/tool/c_test.go": UNTAGGED.format("tool", "TestTool")})
            self.assertEqual(compat.untagged_skip(root, "upstream"), "^(TestLocal|TestTool)$")

    def test_same_name_in_another_package_fails(self):
        # A tagged test in one package must not be skipped by an untagged name of another.
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            module(root, {"a_test.go": UNTAGGED.format("fixture", "TestDifferentialKV"),
                          "cmd/tool/b_test.go": TAGGED.format("tool", "TestDifferentialKV")})
            with self.assertRaises(SystemExit) as error:
                compat.untagged_skip(root, "upstream")
            self.assertIn("fixture/cmd/tool.TestDifferentialKV", str(error.exception))

    def test_same_untagged_name_in_two_packages_is_skipped(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            module(root, {"a_test.go": UNTAGGED.format("fixture", "TestShared"),
                          "cmd/tool/b_test.go": UNTAGGED.format("tool", "TestShared")})
            self.assertEqual(compat.untagged_skip(root, "upstream"), "^(TestShared)$")


class FocusedRun(unittest.TestCase):
    def run_cases(self, pattern):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            suite = root / "tests/compat"
            suite.mkdir(parents=True)
            module(suite, {
                "a_test.go": UNTAGGED.format("fixture", "TestParent").replace(
                    "{}", '{ t.Run("child", func(t *testing.T) {}) }'),
                "other/b_test.go": UNTAGGED.format("other", "TestOther").replace(
                    "{}", '{ t.Fatal("fixture failure") }'),
            })
            output = root / "report.json"
            args = ["check-compat.py", "--run", pattern, "--binary", str(suite / "go.mod"),
                    "--output", str(output)]
            with patch.object(compat, "__file__", str(root / "scripts/check-compat.py")), \
                    patch.object(compat, "shared_store", return_value=nullcontext()), \
                    patch.object(sys, "argv", args), \
                    patch("sys.stdout", new_callable=io.StringIO) as out, \
                    self.assertRaises(SystemExit) as exit_code:
                compat.main()
            self.console = out.getvalue()
            return exit_code.exception.code, json.loads(output.read_text())

    def test_missing_child_does_not_pass_with_its_parent(self):
        code, report = self.run_cases("^TestParent$/^missing$")
        self.assertEqual(code, 1)
        self.assertFalse(report["passed"])
        self.assertFalse(report["complete"])
        self.assertIn("--run", report["error"])
        self.assertIn(report["error"], self.console)
        self.assertNotIn("pass TestParent", self.console)
        self.assertNotIn("=== RUN", self.console)
        self.assertEqual(report["tests"], [])
        self.assertEqual(report["leaf_counts"], {})

    def test_other_package_without_a_match_is_ok(self):
        code, report = self.run_cases("^TestParent$/^child$")
        self.assertEqual(code, 0)
        self.assertTrue(report["complete"])
        self.assertIn("pass TestParent", self.console)
        self.assertEqual(report["leaf_counts"], {"pass": 1})

    def test_failure_keeps_its_diagnostics(self):
        code, report = self.run_cases("^TestOther$")
        self.assertEqual(code, 1)
        self.assertEqual(report["leaf_counts"], {"fail": 1})
        self.assertIn("fixture failure", self.console)
        self.assertIn("fixture failure", str(report["tests"][0]["details"]))

    def test_no_matching_parent_fails(self):
        code, report = self.run_cases("^TestMissing$")
        self.assertEqual(code, 1)
        self.assertFalse(report["passed"])


if __name__ == "__main__":
    unittest.main()
