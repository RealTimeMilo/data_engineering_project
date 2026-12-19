"""Command-line entrypoint: python -m mltrain train --spec jobs/foo.yaml."""

from __future__ import annotations

import argparse
import logging


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="mltrain")
    subparsers = parser.add_subparsers(dest="command", required=True)

    train = subparsers.add_parser("train", help="Train a model from a YAML spec")
    train.add_argument("--spec", required=True, help="Path to the job YAML")
    train.add_argument("--run-id", default=None, help="Override ML_RUN_ID")

    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s | %(message)s",
    )

    if args.command == "train":
        from .runner import run_job

        run_job(args.spec, run_id=args.run_id)
        return 0

    parser.error(f"Unknown command: {args.command}")
    return 2
