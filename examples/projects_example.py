#!/usr/bin/env python3
"""Example: Create a project and run a backtest via the Projects API.

This demonstrates the full Projects API workflow:
  1. Create a project
  2. Upload multiple files
  3. Run the project on cloud compute
  4. Poll for results
  5. Delete the project, which holds a copy of your API key

Usage:
    export CR_API_KEY="your_key"
    python3 examples/projects_example.py
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cloud_runner import _make_wrapper
from cr_client import CetaResearch

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def read_file(path):
    with open(os.path.join(REPO_ROOT, path), "r") as f:
        return f.read()


def main():
    cr = CetaResearch()

    files = [
        "cr_client.py",
        "data_utils.py",
        "metrics.py",
        "costs.py",
        "cli_utils.py",
        "qarp/backtest.py",
    ]
    run_script = _make_wrapper("qarp/backtest.py", ["--preset", "us"], cr.api_key)

    # 1. Create project
    print("Creating project...")
    project = cr.create_project(
        name="qarp-backtest-example",
        language="python",
        entrypoint="run.py",
        dependencies=["requests", "duckdb"],
        description="QARP backtest example via Projects API",
    )
    project_id = project["id"]
    key_left = False
    try:
        print(f"  Project created: {project['name']} ({project_id})")

        # 2. Upload files
        print("Uploading files...")
        for f in files:
            cr.upsert_file(project_id, f, read_file(f))
            print(f"  Uploaded: {f}")
        cr.upsert_file(project_id, "run.py", run_script)
        print("  Uploaded: run.py (entry point)")

        # 3. Run on cloud
        print("\nRunning backtest on cloud...")
        result = cr.run_project(
            project_id,
            entry_path="run.py",
            cpu_count=1,
            ram_mb=4096,
            timeout_seconds=600,
            verbose=True,
        )

        # 4. Print results
        print("\n" + "=" * 60)
        print("RESULTS")
        print("=" * 60)
        if result.get("stdout"):
            print(result["stdout"])
        if result.get("stderr"):
            print("\nSTDERR:", result["stderr"])

        status = result.get("status", "unknown")
        print(f"\nStatus: {status}")
        if result.get("executionTimeMs"):
            print(f"Execution time: {result['executionTimeMs'] / 1000:.1f}s")

        run_id = result.get("id") or result.get("taskId")
        if run_id and status == "completed":
            outputs = cr.get_run_files(project_id, run_id)["files"]
            if outputs:
                print(f"\nOutput files: {len(outputs)}")
                for f in outputs:
                    print(f"  {f['name']}")
    finally:
        # 5. Delete the project: run.py holds the API key, and each run's snapshot keeps a copy of it.
        try:
            cr.delete_project(project_id)
        except Exception as e:
            key_left = True
            print(f"\nCouldn't delete project {project_id}, whose run.py may hold your API key: {e}",
                  file=sys.stderr)
        else:
            print(f"\nDeleted project {project_id}")
    if key_left:
        sys.exit(1)


if __name__ == "__main__":
    main()
