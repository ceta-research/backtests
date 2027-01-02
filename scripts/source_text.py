"""Source text at a commit, and a module run from source text (the tests' shared loaders)."""
import subprocess
import types


def git_text(root, ref, path):
    return subprocess.run(["git", "-C", root, "show", f"{ref}:{path}"], capture_output=True, text=True,
                          check=True).stdout


def from_text(text, path, name):
    """A module from source text, its __file__ the real one's."""
    mod = types.ModuleType(name)
    mod.__file__ = path
    exec(compile(text, path, "exec"), mod.__dict__)
    return mod
