"""Read SQL from the R helper on stdin and download its Parquet result."""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cr_client import CetaResearch, CetaResearchError


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", help="Temporary Parquet path supplied by R")
    args = parser.parse_args()
    client = CetaResearch()
    task_id = client.submit_parquet(sys.stdin.read())
    client.download_parquet(task_id, args.output)


if __name__ == "__main__":
    try:
        main()
    except CetaResearchError as error:
        raise SystemExit(str(error)) from None
