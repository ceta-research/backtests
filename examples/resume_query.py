#!/usr/bin/env python3
"""Run submit and resume in separate Python processes. See the README for usage."""

import argparse
import sys
from itertools import count
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cr_client import CetaResearch


def history(client, path, key, start_date):
    """Read recent query or credit history, newest first."""
    for page in count(1):
        params = {"page": page, "pageSize": 100, "startDate": start_date}
        response = client.session.get(client.base_url + path, params=params)
        if response.status_code != 200:
            raise SystemExit(f"Couldn't check {path} (HTTP {response.status_code}). Keep the task ID.")
        data = response.json()
        for item in data[key]:
            if item["createdAt"][:10] < start_date:
                return
            yield item
        if page >= data["pagination"]["totalPages"]:
            return


def resume(client, task_id):
    task = client.get_query_status(task_id)
    print(f"Task {task_id} is {task['status']}")
    rows = client.get_query_result(task_id, strict=True)
    print(rows)

    # The unique value lets us catch a second execution even under a different task ID.
    day = task["submittedAt"][:10]
    run_id = rows[0]["run_id"]
    queries = history(client, "/tasks/data-query", "items", day)
    executions = [q["taskId"] for q in queries if run_id in q["query"]]
    transactions = history(client, "/users/me/credits", "transactions", day)
    charges = sum(1 for t in transactions
                  if t["type"] == "query_execution" and t.get("referenceId") == task_id and t["amount"] != 0)
    print(f"Executions: {len(executions)}, compute charges: {charges}")
    if executions != [task_id] or charges != 1:
        raise SystemExit("Expected one execution and one compute charge for the saved task. Check both histories.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("submit", "resume"))
    parser.add_argument("file", type=Path, help="File containing only the query task ID")
    args = parser.parse_args()
    client = CetaResearch()
    if args.action == "submit":
        # Claim the file before submitting so a repeated command can't start another task.
        try:
            output = args.file.open("x", encoding="utf-8")
        except FileExistsError:
            parser.error(f"{args.file} already exists. Use resume to read the saved task ID.")
        with output:
            task_id = client.submit_query(f"SELECT '{uuid4()}' AS run_id")
            print(task_id, file=output)
        print(task_id)
    else:
        task_id = args.file.read_text(encoding="utf-8").strip()
        if not task_id:
            parser.error("No task ID was saved. Check query history before submitting again.")
        resume(client, task_id)


if __name__ == "__main__":
    main()
