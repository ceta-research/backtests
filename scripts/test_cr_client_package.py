#!/usr/bin/env python3
"""Offline check of the installable client, ceta-research-client (no network).

Builds the wheel from pyproject.toml in a temp folder that also holds another module and a package. The wheel must
hold the repo's own cr_client.py, byte for byte, its metadata and nothing else; its version must be x.y.z with an
entry in CLIENT.md's changelog; and requests must be its one requirement and the client's one import outside the
standard library. Then test_cr_client_catalog.py runs on the wheel from a folder with no checkout around it.
"""
import contextlib
import email
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
import zipfile
from pathlib import Path

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

from setuptools import build_meta

from test_fresh_install import third_party

ROOT = Path(__file__).resolve().parent.parent
CLIENT = (ROOT / "cr_client.py").read_bytes()


def check(ok, msg):
    if not ok:
        sys.exit(f"FAIL: {msg}")


def build(folder):
    for name in ("cr_client.py", "pyproject.toml", "CLIENT.md", "LICENSE"):
        shutil.copy(ROOT / name, folder)
    (folder / "data_utils.py").touch()
    (folder / "nse_arena").mkdir()
    (folder / "nse_arena" / "__init__.py").touch()
    with contextlib.chdir(folder):
        return folder / build_meta.build_wheel(str(folder))


def check_wheel(path):
    with zipfile.ZipFile(path) as wheel:
        files = {name: wheel.read(name) for name in wheel.namelist()}
    info = next(name for name in files if name.endswith(".dist-info/METADATA")).removesuffix("/METADATA")
    metadata = email.message_from_bytes(files[f"{info}/METADATA"])
    version = metadata["Version"]
    check(metadata["Name"] == "ceta-research-client", f"the package is named {metadata['Name']}")
    check(re.fullmatch(r"\d+\.\d+\.\d+", version), f"version {version} isn't x.y.z")
    changelog = (ROOT / "CLIENT.md").read_text(encoding="utf-8").partition("\n## Changelog\n")[2]
    check(re.search(rf"^### {re.escape(version)}(?: .*)?\n+[^#\s]", changelog, re.M),
          f"CLIENT.md's changelog has no entry for {version}")
    check(metadata["Requires-Python"] == ">=3.10", f"Requires-Python is {metadata['Requires-Python']}")
    requires = metadata.get_all("Requires-Dist")
    check(requires == ["requests>=2.28.0"], f"the package requires {requires}")
    check(files[f"{info}/licenses/LICENSE"] == (ROOT / "LICENSE").read_bytes(), "the license differs from the repo's")
    payload = [name for name in files if not name.startswith(info + "/")]
    check(payload == ["cr_client.py"], f"the wheel holds {payload}, not cr_client.py alone")
    check(files["cr_client.py"] == CLIENT, "the wheel's cr_client.py differs from the repo's")


def main():
    system = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["build-system"]
    check(system == {"requires": ["setuptools>=77.0.3"], "build-backend": "setuptools.build_meta"},
          f"pip would build with {system}, not the setuptools this test builds with")
    imports = sorted(third_party({"cr_client.py": CLIENT.decode()}))
    check(imports == ["requests"], f"cr_client.py imports {imports}, and the package requires requests alone")
    with tempfile.TemporaryDirectory() as tmp:
        source, fixture = Path(tmp).resolve() / "source", Path(tmp).resolve() / "fixture"
        source.mkdir()
        fixture.mkdir()
        wheel = build(source)
        check_wheel(wheel)
        for name in ("test_cr_client_catalog.py", "duckdb_threads.py"):
            shutil.copy(ROOT / "scripts" / name, fixture)
        subprocess.run([sys.executable, fixture / "test_cr_client_catalog.py", wheel], cwd=fixture, check=True)
    print("test_cr_client_package: OK")


if __name__ == "__main__":
    main()
