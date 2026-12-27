"""Offline tests for gate 6, using disposable Git repositories."""
import contextlib
import io
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

import verify_floor_guard as guard


class ScopeTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="scope test ")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.git("init", "-q", "-b", "main")
        self.write("old.py")
        self.write("topic/README.md")
        self.write(".gitignore", "*.log\nresults/\n")
        self.commit()
        self.git("switch", "-q", "-c", "topic")

    def git(self, *args):
        return subprocess.check_output(
            ["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid", *args],
            cwd=self.root, text=True).strip()

    def write(self, name, text="original"):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def commit(self):
        self.git("add", ".")
        self.git("commit", "-q", "--no-gpg-sign", "-m", "fixture")

    def violations(self):
        with contextlib.redirect_stdout(io.StringIO()):
            return guard.check_scope(self.root)

    def test_docs_and_existing_code_permissions(self):
        for path in ("README.md", "Release notes.md", "CLAUDE.md", "nse_arena/CLAUDE.md",
                     "spinoff/README.md", "beat-streaks/RESULTS_PROVENANCE.md",
                     "beat-streaks/PHASE_4_VALIDATION.md", "rd-efficiency/results/_pre_dedup_baseline/README.md",
                     "scripts/test.py", "data_utils.py", "topic/backtest.py", "topic/generate_charts.py",
                     "garp/results/leg.json"):
            self.assertTrue(guard.in_scope(path), path)
        for path in ("new.py", "topic/notes.md", "notes.md.py", "a/b/README.md", "topic/results/leg.json",
                     "garp/results/other.log", "nse_arena/helper.py"):
            self.assertFalse(guard.in_scope(path), path)

    def test_remote_only_and_remote_ahead_of_local_choice(self):
        self.git("update-ref", "refs/remotes/origin/main", "main")
        self.write("nse_arena/CLAUDE.md")
        self.commit()
        self.assertEqual(self.violations(), [])
        self.write("new.py")
        self.commit()
        self.git("branch", "-f", "main", "HEAD")
        self.assertEqual(self.violations(), [("out of scope", "new.py")])
        self.git("branch", "-D", "main")
        self.assertEqual(self.violations(), [("out of scope", "new.py")])

    def test_local_main_rename_and_working_changes(self):
        self.assertEqual(guard.scope_paths(self.root), set())
        self.git("mv", "old.py", "renamed.md")
        self.assertEqual(self.violations(), [("out of scope", "old.py")])
        self.commit()
        self.write("topic/README.md", "edited")
        self.write("topic/extra code.py")
        self.git("add", "topic/extra code.py")
        self.write('other/é"\t\n.md ')
        expected = {"old.py", "renamed.md", "topic/README.md", "topic/extra code.py", 'other/é"\t\n.md '}
        self.assertEqual(guard.scope_paths(self.root), expected)
        self.commit()
        self.assertEqual(guard.scope_paths(self.root), expected)

    def test_untracked_environment_only(self):
        files = [".venv/README.md", ".venv/pkg/backtest.py"]
        for name in files:
            self.write(name)
        self.assertEqual(self.violations(), [])
        self.git("add", "-f", *files)
        expected = [("out of scope", name) for name in files]
        self.assertEqual(self.violations(), expected)
        self.commit()
        self.assertEqual(self.violations(), expected)
        self.write("topic/results/leg.json")
        self.git("add", "-f", "topic/results/leg.json")
        self.assertIn(("out of scope", "topic/results/leg.json"), self.violations())

    def test_log_redaction_only_between_pinned_versions(self):
        name = "topic/results/run.log"
        path = self.root / name
        self.write(name)
        self.git("add", "-f", name)
        self.commit()
        self.git("branch", "-f", "main", "HEAD")
        original = self.git("rev-parse", f"HEAD:{name}")
        self.write(name, "redacted")
        redacted = self.git("hash-object", name)
        with patch.object(guard, "LOG_REDACTIONS", {name: (original, redacted)}):
            self.assertEqual(self.violations(), [])
            path.chmod(0o755)
            self.assertTrue(self.violations())
            path.chmod(0o644)
            self.write(name, "other")
            self.git("add", "-f", name)
            self.write(name, "redacted")
            self.assertTrue(self.violations(), "wrong index hidden by working file")
            self.git("commit", "-q", "--no-gpg-sign", "-m", "wrong")
            self.git("add", "-f", name)
            self.assertTrue(self.violations(), "wrong commit hidden by index")
            self.commit()
            self.assertEqual(self.violations(), [])
            self.write(name, "other")
            self.assertTrue(self.violations())
            path.unlink()
            self.assertEqual(self.violations(), [("out of scope", name)])
            self.write("unapproved.py")
            self.assertEqual(self.violations(), [("out of scope", name), ("out of scope", "unapproved.py")])
            (self.root / "unapproved.py").unlink()
            self.write(name, "redacted")
            self.git("branch", "-f", "main", "HEAD")
            self.write(name, "original")
            self.assertTrue(self.violations(), "restoring the personal path")
            self.write(name, "other")
            self.assertTrue(self.violations(), "new edits after the redaction landed")

    def test_missing_and_unusable_base(self):
        self.git("update-ref", "refs/remotes/origin/main", "HEAD:old.py")
        self.assertTrue(self.violations())
        self.git("switch", "-q", "--orphan", "other")
        self.write("README.md")
        self.commit()
        self.git("update-ref", "refs/remotes/origin/main", "main")
        self.assertTrue(self.violations())
        self.git("update-ref", "-d", "refs/remotes/origin/main")
        self.git("branch", "-D", "main")
        self.assertTrue(self.violations())

    def test_failed_or_malformed_git_output(self):
        run = subprocess.run
        for command, code, output in (("status", 1, b""), ("diff", 1, b""), ("show-ref", 128, b""),
                                      ("status", 0, b"?? README.md"), ("status", 0, b"?\0"),
                                      ("status", 0, b"   README.md\0"), ("status", 0, b"?? /README.md\0"),
                                      ("diff", 0, b"scripts/../new.py\0"), ("diff", 0, b"README.md\0\0"),
                                      ("diff", 0, b"README.md")):
            def faulty(args, **kwargs):
                if args[1] == command:
                    result = subprocess.CompletedProcess(args, code, output, b"failed")
                    if kwargs.get("check"):
                        result.check_returncode()
                    return result
                return run(args, **kwargs)

            with self.subTest(command=command, output=output), patch.object(subprocess, "run", faulty):
                self.assertTrue(self.violations())


if __name__ == "__main__":
    unittest.main()
