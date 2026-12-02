"""CLI: generate security events and print them or send them to Kafka.

    python -m eventgen --seed 42                              # print events + labels
    python -m eventgen --seed 42 --sink kafka                 # send to Kafka (raw-events)
    python -m eventgen --sink kafka --rounds 0 --interval 10  # keep sending until Ctrl-C

stdout mode: events and labels are printed in separate sections.
kafka mode:  events go to Kafka, labels to a local file (never to Kafka).
Without --start, each batch is timed to END at "now" (both modes), so no event is
in the future. With --start, the batch begins at that time instead.
The seed always goes to stderr, so any run can be reproduced.
"""

import argparse
import random
import sys
import time
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from pathlib import Path

from .producer import (
    DELIVERY_TIMEOUT_MS,
    DeliveryStats,
    ProducerLike,
    kafka_config_from_env,
    send_batch,
    topic_from_env,
)
from .scenarios import run_all, run_all_ending_at

DEFAULT_OUT_DIR = Path(__file__).resolve().parents[1] / "out"  # generator/out/


def _parse_start(value: str) -> datetime:
    start = datetime.fromisoformat(value)  # accepts "...Z" since Python 3.11
    if start.tzinfo is None:
        raise argparse.ArgumentTypeError("--start needs a timezone, e.g. 2026-12-01T09:00:00Z")
    return start.astimezone(timezone.utc)


def _non_negative_int(value: str) -> int:
    n = int(value)
    if n < 0:
        raise argparse.ArgumentTypeError("must be 0 or more")
    return n


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="eventgen", description=__doc__.splitlines()[0])
    parser.add_argument("--seed", type=int, default=None,
                        help="random seed (default: random, printed to stderr)")
    parser.add_argument("--start", type=_parse_start, default=None,
                        help="ISO-8601 time with timezone for the first event (default: "
                             "timed so the last event is now)")
    parser.add_argument("--sink", choices=["stdout", "kafka"], default="stdout",
                        help="where events go (default: stdout)")
    parser.add_argument("--rounds", type=_non_negative_int, default=1,
                        help="kafka mode: how many batches to send; 0 = until Ctrl-C (default: 1)")
    parser.add_argument("--interval", type=float, default=5.0,
                        help="kafka mode: seconds between batches (default: 5)")
    parser.add_argument("--labels-out", type=Path, default=None,
                        help="kafka mode: labels file (default: generator/out/labels-seed<SEED>.jsonl)")
    return parser


def round_seeds(seed: int) -> Iterator[int]:
    """Seed for each round. Round 1 uses `seed` itself, so its event_ids match
    stdout mode; later rounds get seeds derived from it (still reproducible)."""
    yield seed
    derive = random.Random(seed)
    while True:
        yield derive.getrandbits(63)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _run_stdout(args: argparse.Namespace, seed: int) -> int:
    if args.start:
        labeled = run_all(random.Random(seed), args.start)
    else:
        labeled = run_all_ending_at(seed, _now().replace(microsecond=0))
    times = [le.event.timestamp for le in labeled]
    print(f"seed={seed} start={min(times).isoformat()} end={max(times).isoformat()}",
          file=sys.stderr)

    print("=== Events (what the agent sees) ===")
    for le in labeled:
        print(le.event.model_dump_json())
    print()
    print("=== Labels (ground truth, never sent to the agent) ===")
    for le in labeled:
        print(le.label.model_dump_json())
    return 0


def _run_kafka(args: argparse.Namespace, seed: int,
               producer_factory: Callable[[dict], ProducerLike]) -> int:
    config = kafka_config_from_env()
    topic = topic_from_env()
    labels_path: Path = args.labels_out or DEFAULT_OUT_DIR / f"labels-seed{seed}.jsonl"
    labels_path.parent.mkdir(parents=True, exist_ok=True)
    print(f"seed={seed} -> {config['bootstrap.servers']} topic={topic}", file=sys.stderr)

    producer = producer_factory(config)
    stats = DeliveryStats()
    queued = 0
    try:
        with labels_path.open("w") as labels_file:
            for i, round_seed in enumerate(round_seeds(seed)):
                if args.rounds and i >= args.rounds:
                    break
                if i > 0:
                    time.sleep(args.interval)
                batch = (run_all(random.Random(round_seed), args.start) if args.start
                         else run_all_ending_at(round_seed, _now()))
                queued += send_batch(producer, topic, batch, stats, labels_file)
                print(f"round {i + 1}: queued {len(batch)} events (seed={round_seed})",
                      file=sys.stderr)
    except KeyboardInterrupt:
        print("interrupted, flushing what was queued...", file=sys.stderr)
    finally:
        # Wait for every queued message to be delivered (or to time out).
        not_delivered = producer.flush(DELIVERY_TIMEOUT_MS / 1000 + 5)

    stats.failed += not_delivered
    print(f"delivered={stats.delivered} failed={stats.failed} queued={queued} "
          f"labels={labels_path}", file=sys.stderr)
    for err in stats.errors:
        print(f"  error: {err}", file=sys.stderr)
    return 0 if stats.failed == 0 else 1


def _real_producer(config: dict) -> ProducerLike:
    from confluent_kafka import Producer  # imported here so stdout mode never needs it
    return Producer(config)


def main(argv: list[str] | None = None,
         producer_factory: Callable[[dict], ProducerLike] = _real_producer) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.sink == "stdout" and args.rounds != 1:
        parser.error("--rounds only works with --sink kafka")
    if args.start and args.rounds != 1:
        parser.error("--start only works with a single round")

    seed = args.seed if args.seed is not None else random.randrange(2**31)
    if args.sink == "stdout":
        return _run_stdout(args, seed)
    return _run_kafka(args, seed, producer_factory)


if __name__ == "__main__":
    sys.exit(main())
