"""Unit tests for live-service logic that does not need a broker (fakes for STOMP and Kafka)."""
import json

import pytest

pytest.importorskip("stomp")
pytest.importorskip("confluent_kafka")

from migration_lab.services.bridge import Bridge
from migration_lab.services.common import envelope
from migration_lab.services.modern_service import SchemaValidationError, error_class, parse


class FakeConn:
    def __init__(self):
        self.acked = []

    def ack(self, msg_id, sub):
        self.acked.append(msg_id)


class FakeProducer:
    def __init__(self):
        self.produced = []

    def produce(self, topic, key, value, callback):
        self.produced.append((topic, key))
        callback(None, None)          # delivery succeeds immediately

    def poll(self, _timeout):
        return 0


class Frame:
    def __init__(self, body, msg_id):
        self.body = json.dumps(body)
        self.headers = {"message-id": msg_id, "subscription": "1"}


def test_echo_guard_drops_and_acks_modern_origin_events():
    conn, prod = FakeConn(), FakeProducer()
    bridge = Bridge(conn, prod, telemetry=None)
    bridge.on_message(Frame(envelope("modern", "rec-1", 3), "m1"))
    bridge.on_message(Frame(envelope("legacy", "rec-2", 4), "m2"))
    assert prod.produced == [("legacy.events.v1", "rec-2")]   # the echo never reaches Kafka
    assert conn.acked == ["m1", "m2"]                          # but is acked, so not redelivered
    assert (bridge.dropped, bridge.sent, bridge.failed) == (1, 1, False)


def test_bridge_flags_failure_instead_of_crashing_the_receiver_thread():
    bridge = Bridge(FakeConn(), FakeProducer(), telemetry=None)
    bad = Frame({}, "m3")
    bad.body = "not json"
    bridge.on_message(bad)
    assert bridge.failed


def test_modern_parse_rejects_unsupported_schema():
    ok = json.dumps(envelope("legacy", "rec-1", 2)).encode()
    assert parse("legacy.events.v1", ok) == ("rec-1", 2, "legacy")
    drifted = json.dumps({**envelope("legacy", "rec-1", 2), "schema_version": 2}).encode()
    with pytest.raises(SchemaValidationError) as e:
        parse("legacy.events.v1", drifted)
    assert error_class(e.value) == "schema_validation"
    assert error_class(KeyError("x")) == "KeyError"


def test_modern_parse_reads_debezium_envelope():
    raw = json.dumps({"schema": {}, "payload": {"after": {"entity_id": "rec-9", "version": 7}}})
    assert parse("cdc.public.records", raw.encode()) == ("rec-9", 7, "legacy")


def test_modern_parse_drops_reverse_lane_echoes_from_cdc():
    raw = {"payload": {"after": {"entity_id": "rec-9", "version": 8, "origin": "modern"}}}
    assert parse("cdc.public.records", json.dumps(raw).encode()) is None



class _FakeDb:
    """Stands in for a psycopg connection: fails on the listed rows."""

    def __init__(self, fail_rows=(), lost=False):
        self.fail_rows, self.lost = set(fail_rows), lost
        self.closed = self.broken = False
        self.committed: list = []
        self._tx: list | None = None

    def transaction(self):
        import contextlib

        @contextlib.contextmanager
        def tx():
            self._tx = []
            yield
            self.committed += self._tx       # only reached if nothing raised: commit

        return tx()

    def execute(self, _sql, row):
        import psycopg
        if self.lost:
            self.broken = True
            raise psycopg.OperationalError("server closed the connection unexpectedly")
        if row in self.fail_rows:
            raise psycopg.DataError("bad row")
        self._tx.append(row)


def test_batch_commits_all_rows_in_one_transaction():
    from migration_lab.services.modern_service import apply_batch
    db = _FakeDb()
    _, errors, ms = apply_batch(db, "sql", [("a", 1), ("b", 1)], reconnect=lambda: None)
    assert db.committed == [("a", 1), ("b", 1)] and errors == {} and len(ms) == 2


def test_batch_reconnects_and_retries_when_its_own_db_is_lost():
    from migration_lab.services.modern_service import apply_batch
    fresh = _FakeDb()
    db, errors, _ = apply_batch(_FakeDb(lost=True), "sql", [("a", 1)], reconnect=lambda: fresh)
    assert db is fresh and fresh.committed == [("a", 1)] and errors == {}


def test_batch_isolates_a_bad_row_and_still_applies_the_rest():
    from migration_lab.services.modern_service import apply_batch
    db = _FakeDb(fail_rows=[("b", 1)])
    _, errors, _ = apply_batch(db, "sql", [("a", 1), ("b", 1), ("c", 1)],
                               reconnect=lambda: pytest_fail())
    assert db.committed == [("a", 1), ("c", 1)] and list(errors) == [1]


def pytest_fail():
    import pytest
    pytest.fail("must not reconnect on a healthy connection")


def test_a_slow_consumer_fetches_only_what_it_can_apply_in_about_five_seconds():
    from migration_lab.services.modern_service import BATCH, fetch_size
    assert fetch_size(0) == BATCH
    assert fetch_size(800) == 6          # S02: ~4.8 s per loop, not 400 s
    assert fetch_size(1) == BATCH and fetch_size(60_000) == 1
