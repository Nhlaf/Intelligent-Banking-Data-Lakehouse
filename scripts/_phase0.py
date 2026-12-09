"""Temporary Phase 0 command help until later phases replace these entry points."""

import argparse


def phase0_main(command: str) -> None:
    parser = argparse.ArgumentParser(
        prog=f"python -m scripts.{command}",
        description=f"Placeholder entry point for {command}; implementation is delivered in a later phase.",
    )
    parser.parse_args()
    print(f"{command}: Phase 0 scaffold is ready")
