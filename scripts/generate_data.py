from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

from banking_lakehouse.generation.generate import generate_dataset


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate seeded synthetic banking CSV data")
    parser.add_argument("--profile", choices=["small", "scale"], default="small")
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--as-of", default="2026-12-09")
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    parser.add_argument("--quality-demo", action="store_true")
    args = parser.parse_args()
    manifest = generate_dataset(
        args.data_root,
        profile=args.profile,
        seed=args.seed,
        as_of=date.fromisoformat(args.as_of),
        quality_demo=args.quality_demo,
    )
    print(manifest)


if __name__ == "__main__":
    main()
