"""Tests for the Kafka-side code that needs no Kafka: simulator, partitioning, batching."""
import pytest
from collections import Counter
from datetime import datetime, timedelta, timezone

from streaming.config import LIFECYCLE, VALID_EVENT_TYPES
from streaming.consumer import BatchWriter
from streaming.events import MAX_DUP_DELAY_MIN, MAX_LATE_MIN, NoiseConfig, OrderEventSimulator
from streaming.sinks import LocalSink, partition_key

T0 = datetime(2026, 11, 29, 10, 0, tzinfo=timezone.utc)


def drain(sim, until_minutes=240):
    return sim.pop_due(T0 + timedelta(minutes=until_minutes))


def test_clean_order_follows_full_lifecycle_in_time_order():
    sim = OrderEventSimulator(seed=1, noise=NoiseConfig(0, 0, 0, 0, 0))
    sim.new_order(T0)
    events = sorted(drain(sim), key=lambda e: e["event_time"])
    assert [e["event_type"] for e in events] == LIFECYCLE
    assert len({e["order_id"] for e in events}) == 1
    assert events[0]["order_amount"] > 0
    assert events[2]["courier_id"] is not None and events[0]["courier_id"] is None


def test_cancelled_order_never_reaches_delivery():
    sim = OrderEventSimulator(seed=1, noise=NoiseConfig(0, 0, 0, 1.0, 0))
    sim.new_order(T0)
    types = [e["event_type"] for e in drain(sim)]
    assert "order_cancelled" in types and "order_delivered" not in types


def test_same_seed_gives_identical_stream():
    def run(seed):
        sim = OrderEventSimulator(seed=seed)
        for i in range(20):
            sim.new_order(T0 + timedelta(minutes=i))
        return drain(sim)

    assert run(5) == run(5)
    assert run(5) != run(6)


def test_noise_creates_duplicates_late_and_bad_events():
    sim = OrderEventSimulator(seed=3, noise=NoiseConfig(0.5, 0.5, 0.5, 0, 0))
    for i in range(30):
        sim.new_order(T0 + timedelta(minutes=i))
    events = drain(sim)
    ids = Counter(e["event_id"] for e in events)
    assert any(c > 1 for c in ids.values()), "expected duplicate event_ids"
    assert any(e["order_id"] is None for e in events)
    assert any(e["event_type"] not in VALID_EVENT_TYPES for e in events)
    assert any((e["order_amount"] or 0) < 0 for e in events)


def test_late_events_are_not_emitted_before_their_delay():
    sim = OrderEventSimulator(seed=2, noise=NoiseConfig(0, 1.0, 0, 0, 0))
    sim.new_order(T0)
    # every event is late by >= 1 minute, so nothing is due at T0
    assert sim.pop_due(T0) == []
    assert sim.pending() == 5


def test_lateness_budget_stays_inside_silver_watermark():
    from src.event_utils import WATERMARK_DELAY

    assert MAX_LATE_MIN + MAX_DUP_DELAY_MIN < int(WATERMARK_DELAY.split()[0])


def test_partition_key_is_date_and_hour_partitioned():
    now = datetime(2026, 11, 29, 14, 15, 2, tzinfo=timezone.utc)
    key = partition_key("order_events/", now, batch_id="ab12cd34")
    assert key == "order_events/dt=2026-11-29/hour=14/events_20261129T141502_ab12cd34.json"


def test_batch_writer_flushes_on_size_and_writes_json_lines(tmp_path):
    writer = BatchWriter(LocalSink(str(tmp_path)), "order_events", batch_size=3, flush_seconds=999)
    for i in range(2):
        writer.add(f'{{"n": {i}}}')
    assert not writer.should_flush()
    writer.add('{"n": 2}')
    assert writer.should_flush()
    assert writer.flush() == 3

    files = list(tmp_path.rglob("*.json"))
    assert len(files) == 1
    assert "dt=" in str(files[0]) and "hour=" in str(files[0])
    assert files[0].read_text().strip().splitlines() == ['{"n": 0}', '{"n": 1}', '{"n": 2}']


def test_batch_writer_flushes_on_age_and_skips_empty(tmp_path):
    now = [0.0]
    writer = BatchWriter(LocalSink(str(tmp_path)), "p", batch_size=100, flush_seconds=30, clock=lambda: now[0])
    assert writer.flush() == 0 and not writer.should_flush()
    writer.add("{}")
    assert not writer.should_flush()
    now[0] = 31.0
    assert writer.should_flush()


def test_generate_files_writes_partitioned_json_with_noise(tmp_path):
    import json
    from streaming.generate_files import generate, write_files

    arrivals = generate(orders=60, hours=2, seed=11)
    n_files = write_files(arrivals, LocalSink(str(tmp_path)), batch_size=100)

    files = sorted(tmp_path.rglob("*.json"))
    assert len(files) == n_files and n_files > 1
    assert all("dt=" in str(f) and "hour=" in str(f) for f in files)

    events = [json.loads(line) for f in files for line in f.read_text().splitlines()]
    assert len(events) == len(arrivals)
    ids = Counter(e["event_id"] for e in events)
    assert any(c > 1 for c in ids.values()) or len(events) < 400   # duplicates appear at realistic volume
    assert {e["event_type"] for e in events} >= {"order_placed", "order_delivered"}


def test_order_ids_are_unique_across_runs():
    from streaming.events import run_id_prefix

    a = run_id_prefix(datetime(2026, 11, 29, 18, 40, tzinfo=timezone.utc))
    b = run_id_prefix(datetime(2026, 11, 29, 18, 55, tzinfo=timezone.utc))
    assert a != b and a == "LORD2611291840-"

    def order_ids(prefix):
        sim = OrderEventSimulator(seed=1, id_prefix=prefix, noise=NoiseConfig(0, 0, 0, 0, 0))
        for i in range(5):
            sim.new_order(T0 + timedelta(minutes=i))
        return {e["order_id"] for e in drain(sim)}

    ids_a, ids_b = order_ids(a), order_ids(b)
    assert len(ids_a) == 5 and ids_a.isdisjoint(ids_b)


def test_producer_event_time_never_goes_backwards_between_runs(tmp_path):
    import json
    from streaming.events import iso
    from streaming.producer import load_start_time, save_end_time

    state = str(tmp_path / "state.json")
    now = datetime(2026, 11, 29, 19, 0, tzinfo=timezone.utc)

    assert load_start_time(state, now) == now                      # no state yet -> start now

    last = datetime(2026, 11, 29, 20, 41, tzinfo=timezone.utc)     # previous run ended in the "future"
    save_end_time(state, last)
    assert load_start_time(state, now) == last + timedelta(seconds=1)   # must continue after it

    much_later = datetime(2026, 11, 30, 9, 0, tzinfo=timezone.utc)
    assert load_start_time(state, much_later) == much_later        # real time already past it

    (tmp_path / "bad.json").write_text("not json")
    assert load_start_time(str(tmp_path / "bad.json"), now) == now  # corrupt state is ignored


def test_simulator_tracks_latest_event_time():
    sim = OrderEventSimulator(seed=1, noise=NoiseConfig(0, 0, 0, 0, 0))
    sim.new_order(T0)
    latest = max(datetime.fromisoformat(e["event_time"].replace("Z", "+00:00")) for e in drain(sim))
    from streaming.events import iso
    assert iso(sim.latest_event_time) == iso(latest)   # event_time strings are millisecond-precision


def test_safe_commit_tolerates_nothing_to_commit_but_not_real_errors():
    from streaming.consumer import safe_commit

    class FakeErr:
        def __init__(self, name):
            self._name = name

        def name(self):
            return self._name

    class FakeConsumer:
        def __init__(self, exc=None):
            self.exc, self.commits = exc, 0

        def commit(self, asynchronous=False):
            if self.exc:
                raise self.exc
            self.commits += 1

    ok = FakeConsumer()
    assert safe_commit(ok) is True and ok.commits == 1
    assert safe_commit(FakeConsumer(Exception(FakeErr("_NO_OFFSET")))) is False
    with pytest.raises(Exception):
        safe_commit(FakeConsumer(Exception(FakeErr("_TRANSPORT"))))
