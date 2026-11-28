"""
Generate order-event files WITHOUT Kafka, Docker or AWS.

Runs the same simulator the producer uses, but writes the events straight to
the same folder layout the Kafka consumer produces:

    local_s3/order_events/dt=YYYY-MM-DD/hour=HH/events_<timestamp>_<id>.json

Upload that folder to the Databricks Volume (or S3) and notebooks 04-06 work
exactly as they would with the real Kafka -> S3 path. Duplicates, late events
and bad records are included, in arrival order.

    python -m streaming.generate_files --orders 400 --hours 6 --seed 7
"""
import argparse
import json
from datetime import timedelta

from streaming.events import OrderEventSimulator, run_id_prefix, utcnow
from streaming.sinks import LocalSink, partition_key


def generate(orders, hours, seed, start=None):
    """Return events in arrival order: list of (arrival_time, event_dict)."""
    sim = OrderEventSimulator(seed=seed, id_prefix=run_id_prefix())
    start = start or (utcnow() - timedelta(hours=hours + 1))
    spacing = timedelta(hours=hours) / max(orders, 1)
    for i in range(orders):
        sim.new_order(start + spacing * i)

    arrivals = []
    horizon = start + timedelta(hours=hours + 3)   # long enough for every lifecycle + late events
    # pop in emit order, tracking each event's arrival time via a stepped clock
    step, t = timedelta(minutes=1), start
    while t <= horizon:
        for event in sim.pop_due(t):
            arrivals.append((t, event))
        t += step
    return arrivals


def write_files(arrivals, sink, prefix="order_events", batch_size=300):
    """Group arrivals into files the way the consumer would, partitioned by arrival date/hour."""
    files, batch = 0, []
    for i, (arrived, event) in enumerate(arrivals):
        batch.append((arrived, event))
        if len(batch) >= batch_size:
            files += _flush(batch, sink, prefix, files)
            batch = []
    if batch:
        files += _flush(batch, sink, prefix, files)
    return files


def _flush(batch, sink, prefix, n):
    arrived = batch[-1][0]
    key = partition_key(prefix, arrived, batch_id=f"{n:04d}")
    sink.write(key, "\n".join(json.dumps(e) for _, e in batch) + "\n")
    return 1


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--orders", type=int, default=400)
    p.add_argument("--hours", type=float, default=6, help="simulated hours the orders are spread over")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--local-dir", default="./local_s3")
    p.add_argument("--batch-size", type=int, default=300, help="events per file")
    args = p.parse_args()

    arrivals = generate(args.orders, args.hours, args.seed)
    files = write_files(arrivals, LocalSink(args.local_dir), batch_size=args.batch_size)
    print(f"Wrote {len(arrivals)} events in {files} files under {args.local_dir}/order_events/")


if __name__ == "__main__":
    main()
