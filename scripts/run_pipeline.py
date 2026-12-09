from __future__ import annotations

import argparse
from pathlib import Path

from banking_lakehouse.orchestration.pipeline import run_pipeline


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the banking lakehouse pipeline")
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    args = parser.parse_args()
    print(run_pipeline(args.data_root))


if __name__ == "__main__":
    main()
