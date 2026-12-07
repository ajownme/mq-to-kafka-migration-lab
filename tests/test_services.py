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
    assert parse("legacy.events.v1", ok) == ("rec-1", 2)
    drifted = json.dumps({**envelope("legacy", "rec-1", 2), "schema_version": 2}).encode()
    with pytest.raises(SchemaValidationError) as e:
        parse("legacy.events.v1", drifted)
    assert error_class(e.value) == "schema_validation"
    assert error_class(KeyError("x")) == "KeyError"


def test_modern_parse_reads_debezium_envelope():
    raw = json.dumps({"schema": {}, "payload": {"after": {"entity_id": "rec-9", "version": 7}}})
    assert parse("cdc.public.records", raw.encode()) == ("rec-9", 7)


class _FakeDb:
    def __init__(self, fail: bool, broken: bool = True):
        self.fail, self.broken, self.closed, self.calls = fail, broken, False, 0

    def execute(self, *_):
        self.calls += 1
        if self.fail:
            import psycopg
            raise psycopg.OperationalError("server closed the connection unexpectedly")


def test_upsert_reconnects_when_its_own_db_connection_is_lost():
    from migration_lab.services.modern_service import upsert
    dead, fresh = _FakeDb(fail=True), _FakeDb(fail=False)
    assert upsert(dead, "sql", (), reconnect=lambda: fresh) is fresh
    assert fresh.calls == 1


def test_upsert_lets_errors_on_a_healthy_connection_reach_the_dlq():
    import psycopg
    import pytest

    from migration_lab.services.modern_service import upsert
    db = _FakeDb(fail=True, broken=False)
    with pytest.raises(psycopg.OperationalError):
        upsert(db, "sql", (), reconnect=lambda: pytest.fail("must not reconnect"))
