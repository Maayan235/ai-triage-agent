"""CLI: run every scenario once and print events and labels.

    python -m eventgen                  # random seed, start = now
    python -m eventgen --seed 42        # reproducible: same events AND same event_ids
    python -m eventgen --seed 42 --start 2026-12-01T09:00:00Z   # fully identical output

Events go to stdout in one section, labels in a separate one: the agent will
only ever get the first. The seed goes to stderr, so the run can be reproduced.
"""

import argparse
import json
import random
import sys
from datetime import datetime, timezone

from .scenarios import run_all


def _parse_start(value: str) -> datetime:
    start = datetime.fromisoformat(value)  # accepts "...Z" since Python 3.11
    if start.tzinfo is None:
        raise argparse.ArgumentTypeError("--start needs a timezone, e.g. 2026-12-01T09:00:00Z")
    return start.astimezone(timezone.utc)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="eventgen", description=__doc__.splitlines()[0])
    parser.add_argument("--seed", type=int, default=None,
                        help="random seed (default: random, printed to stderr)")
    parser.add_argument("--start", type=_parse_start, default=None,
                        help="ISO-8601 start time with timezone (default: now, UTC)")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    seed = args.seed if args.seed is not None else random.randrange(2**31)
    start = args.start or datetime.now(timezone.utc).replace(microsecond=0)
    print(f"seed={seed} start={start.isoformat()}", file=sys.stderr)

    labeled = run_all(random.Random(seed), start)

    print("=== Events (what the agent sees) ===")
    for le in labeled:
        print(le.event.model_dump_json())
    print()
    print("=== Labels (ground truth, never sent to the agent) ===")
    for le in labeled:
        print(le.label.model_dump_json())
    return 0


if __name__ == "__main__":
    sys.exit(main())
