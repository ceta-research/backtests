#!/usr/bin/env python3
"""Build the client offline and run the catalog fixtures against the wheel alone."""
import contextlib
import email
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

import duckdb_threads  # noqa: F401

from setuptools import build_meta

ROOT = Path(__file__).resolve().parent.parent


def build(folder):
    for name in ("cr_client.py", "pyproject.toml", "CLIENT.md", "LICENSE"):
        shutil.copy(ROOT / name, folder)
    # Catch accidental discovery of other modules and packages in the checkout.
    (folder / "data_utils.py").touch()
    (folder / "nse_arena").mkdir()
    (folder / "nse_arena" / "__init__.py").touch()
    with contextlib.chdir(folder):
        return folder / build_meta.build_wheel(str(folder))


def check_wheel(path):
    with zipfile.ZipFile(path) as wheel:
        info, = (name.removesuffix("/METADATA") for name in wheel.namelist() if name.endswith(".dist-info/METADATA"))
        metadata = email.message_from_bytes(wheel.read(f"{info}/METADATA"))
        version = metadata["Version"]
        if metadata["Name"] != "ceta-research-client" or not re.fullmatch(r"\d+\.\d+\.\d+", version):
            raise SystemExit(f"Unexpected client package or version: {metadata['Name']} {version}")
        if f"### {version} " not in (ROOT / "CLIENT.md").read_text(encoding="utf-8"):
            raise SystemExit(f"Missing changelog entry for {version}")
        if metadata["Requires-Python"] != ">=3.10" or metadata.get_all("Requires-Dist") != ["requests>=2.28.0"]:
            raise SystemExit("Unexpected Python or runtime requirements")
        if wheel.read(f"{info}/licenses/LICENSE") != (ROOT / "LICENSE").read_bytes():
            raise SystemExit("The wheel's license differs from the repository's")
        payload = [name for name in wheel.namelist() if not name.startswith(info + "/")]
        if payload != ["cr_client.py"] or wheel.read("cr_client.py") != (ROOT / "cr_client.py").read_bytes():
            raise SystemExit(f"Expected only the backtests' client in the wheel, got {payload}")


def main():
    with tempfile.TemporaryDirectory() as tmp:
        wheel = build(Path(tmp).resolve())
        check_wheel(wheel)
        subprocess.run([sys.executable, ROOT / "scripts/test_cr_client_catalog.py", wheel], cwd=tmp, check=True)
    print("test_cr_client_package: OK")


if __name__ == "__main__":
    main()
