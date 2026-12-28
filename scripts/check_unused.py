"""Offline checks for the advisory job. Run with the workflow's Ruff on PATH."""
import contextlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import unittest
from unittest.mock import patch

from source_text import from_text

WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/tests.yml"


class UnusedTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        workflow = WORKFLOW.read_text(encoding="utf-8")
        # Load the Python definitions alone. No checkout or workflow commands run.
        block = re.search(r"^        shell: python -I \{0\}\n        run: \|\n((?:          .*\n|\n)+)",
                          workflow, re.M)
        if not block:
            raise AssertionError("missing isolated Python reporting step")
        padding = "\n" * workflow.count("\n", 0, block.start(1))
        cls.reporter = from_text(padding + textwrap.dedent(block[1]), WORKFLOW, "unused")

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.enterContext(contextlib.chdir(folder.name))
        self.git("init", "--bare", "--template=")

    def git(self, *args, data=b""):
        return subprocess.run(["git", *args], input=data, capture_output=True,
                              check=True).stdout.decode().strip()

    def snapshot(self, files, parent=None):
        """Build a synthetic history without a checkout, refs or user identity."""
        self.git("read-tree", "--empty")
        for path, body in files.items():
            blob = self.git("hash-object", "-w", "--stdin", data=body.encode())
            self.git("update-index", "--add", "--cacheinfo", "100644", blob, path)
        tree = self.git("write-tree")
        parents = f"parent {parent}\n" if parent else ""
        who = "Fixture <> 1 +0000"
        obj = f"tree {tree}\n{parents}author {who}\ncommitter {who}\n\nfixture\n"
        return self.git("hash-object", "-w", "-t", "commit", "--stdin", data=obj.encode())

    def findings(self, base, head):
        lines, errors = self.reporter.report(base, head)
        self.assertEqual(errors, [])
        return lines

    def test_only_new_findings_across_hunks(self):
        path = "src/file with spaces.py"
        old = "import os\nimport sys\n\ndef f():\n    old = 1\n    return 0\n"
        base = self.snapshot({path: old})
        new = old.replace("import sys", "import math").replace("return 0", "new = 2\n    return 0")
        head = self.snapshot({path: new}, base)
        lines = self.findings(base, head)
        self.assertEqual(len(lines), 2)
        self.assertIn(f"{path!a}:2:8: F401", lines[0])
        self.assertIn(f"{path!a}:6:5: F841", lines[1])

    def test_merge_base_and_full_file_usage(self):
        path = "used.py"
        original = "import os\nimport sys\nprint(math.pi)\n"
        common = self.snapshot({path: original})
        base = self.snapshot({path: original.replace("import os\n", "")}, common)
        new = original.replace("import sys", "import math\nimport time  # noqa: F401")
        head = self.snapshot({path: new, "added.py": "import re\n"}, common)
        lines = self.findings(base, head)
        self.assertEqual(len(lines), 1)
        self.assertIn("'added.py':1:8: F401", lines[0])

    def test_empty_non_python_deletions_and_pure_rename(self):
        old = {"keep.py": "import time\n", "gone.py": "import math\n",
               "move.py": "import os\n", "short.py": "import sys\nprint(sys.version)\n"}
        base = self.snapshot(old)
        new = {"keep.py": old["keep.py"], "moved.py": old["move.py"], "short.py": "import sys\n"}
        with patch.object(self.reporter, "diagnostics", side_effect=AssertionError("nothing to lint")):
            for files in (old, {**old, "notes.txt": "import re\n"}, new):
                with self.subTest(paths=list(files)):
                    self.assertEqual(self.findings(base, self.snapshot(files, base)), [])

    def test_edited_rename_and_same_basename(self):
        path = "new folder/code.py"
        original = "import os\n\ndef square(number):\n    return number * number\n"
        base = self.snapshot({"old.py": original})
        head = self.snapshot({path: original + "\nimport re\nimport math\n",
                              "other/code.py": "import sys\n"}, base)
        lines = self.findings(base, head)
        self.assertEqual(len(lines), 3)
        self.assertIn(f"{path!a}:6:8: F401", lines[0])
        self.assertIn(f"{path!a}:7:8: F401", lines[1])
        self.assertIn("'other/code.py':1:8: F401", lines[2])

    def summary(self, files):
        base = self.snapshot({})
        head = self.snapshot(files, base)
        summary = Path("summary")
        env = dict(BASE_SHA=base, HEAD_SHA=head, GITHUB_STEP_SUMMARY=str(summary))
        with patch.dict(os.environ, env), contextlib.redirect_stdout(io.StringIO()) as out:
            self.reporter.main()
        self.assertEqual(out.getvalue(), "")
        return summary.read_text(encoding="utf-8")

    def test_clean_report(self):
        summary = self.summary({"ok.py": "import os\nprint(os.name)\n"})
        self.assertIn("(0)", summary)

    def test_syntax_error_keeps_findings_before_and_after(self):
        summary = self.summary({
            "before.py": "def f():\n    value = 1\n",
            "broken.py": "if True\n    pass\n",
            "valid.py": "import os\n",
        })
        findings, heading, errors = summary.partition("### Syntax errors in changed Python files")
        self.assertTrue(heading)
        self.assertIn("Unused Python names on changed lines (2)", findings)
        self.assertIn("'before.py':2:5: F841", findings)
        self.assertIn("'valid.py':1:8: F401", findings)
        self.assertRegex(errors, r"'broken\.py':\d+:\d+: invalid-syntax")

    def test_summary_keeps_unusual_names_as_data(self):
        Path("ruff.toml").write_text('lint.ignore = ["F401"]\n', encoding="utf-8")
        path = "-odd [name]\n::notice::file.py"
        self.assertIn(f"\n    {path!a}:1:8: F401", self.summary({path: "import os\n"}))

    def test_missing_commit_and_disjoint_histories(self):
        base = self.snapshot({})
        for head in ("0" * 40, self.snapshot({"other.py": ""})):
            with self.subTest(head=head), self.assertRaisesRegex(SystemExit, "git merge-base failed"):
                self.reporter.report(base, head)

    def test_missing_ruff_even_on_empty_diff(self):
        base = self.snapshot({})
        with patch.dict(os.environ, PATH=""), self.assertRaisesRegex(FileNotFoundError, "ruff"):
            self.reporter.report(base, base)

    def test_failed_diff_and_tool_error(self):
        failed = subprocess.CompletedProcess([], 2, b"[]", b"fixture failure")
        common = subprocess.CompletedProcess([], 0, b"a" * 40, b"")
        with patch.object(subprocess, "run", side_effect=[common, failed]):
            with self.assertRaisesRegex(SystemExit, "git diff failed.*fixture failure"):
                list(self.reporter.changed_files("a" * 40, "b" * 40))
        with patch.object(subprocess, "run", return_value=failed):
            with self.assertRaisesRegex(SystemExit, "ruff check failed.*fixture failure"):
                list(self.reporter.diagnostics("file.py", b""))

    def test_invalid_ruff_report(self):
        item = {"code": "F401", "filename": str(Path("file.py").absolute()), "message": "unused",
                "location": {"row": 1, "column": 8}}
        bad = [dict(item, location={"row": 0, "column": 8}), dict(item, filename="other.py"),
               dict(item, code="unexpected"), {}]
        cases = [(0, b"invalid"), (0, b"{}"), (1, b"[]"), (0, json.dumps([item]).encode())]
        for status, output in cases + [(1, json.dumps([entry]).encode()) for entry in bad]:
            result = subprocess.CompletedProcess([], status, output, b"")
            with self.subTest(output=output), patch.object(subprocess, "run", return_value=result):
                with self.assertRaisesRegex(SystemExit, "Ruff"):
                    list(self.reporter.diagnostics("file.py", b"import os\n"))


if __name__ == "__main__":
    unittest.main()
