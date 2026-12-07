"""Reverse lane (B3) logic with fakes: bridge Kafka -> MQ, legacy-sync outcomes, modern-app picks."""
import json
import random
from contextlib import contextmanager

import pytest

pytest.importorskip("stomp")
pytest.importorskip("confluent_kafka")
psycopg = pytest.importorskip("psycopg")

from migration_lab.services.bridge import ReverseLane
from migration_lab.services.common import envelope
from migration_lab.services.legacy_sync import Sync, classify
from migration_lab.services.modern_app import pick_entity, pick_status


class Msg:
    def __init__(self, ev):
        self._v = json.dumps(ev).encode()

    def value(self):
        return self._v

    def error(self):
        return None


class FakeKafka:
    def __init__(self, msgs):
        self.msgs, self.commits = list(msgs), 0

    def consume(self, n, timeout):
        out, self.msgs = self.msgs[:n], self.msgs[n:]
        return out

    def commit(self, asynchronous=True):
        self.commits += 1


class FakeStomp:
    def __init__(self, bridge=None):
        self.sent, self.acked, self.bridge = [], [], bridge

    def send(self, destination, body, headers):
        self.sent.append((destination, json.loads(body)["entity_id"], dict(headers)))
        if self.bridge is not None and "receipt" in headers:
            self.bridge.receipts.add(headers["receipt"])      # broker confirms at once

    def ack(self, msg_id, sub):
        self.acked.append(msg_id)


class Receipts:
    def __init__(self):
        self.receipts = set()


def test_reverse_lane_sends_persistent_drops_echoes_and_commits_after_receipt():
    bridge = Receipts()
    conn = FakeStomp(bridge)
    kafka = FakeKafka([Msg(envelope("modern", "rec-1", 2)), Msg(envelope("legacy", "rec-2", 3))])
    lane = ReverseLane(conn, kafka, bridge)
    assert lane.step() == 1
    assert [(d, e) for d, e, _ in conn.sent] == [("/queue/modern.events", "rec-1")]
    assert conn.sent[0][2]["persistent"] == "true" and "receipt" in conn.sent[0][2]
    assert (lane.dropped, kafka.commits) == (1, 1)


def test_reverse_lane_exits_without_committing_when_the_broker_does_not_confirm():
    kafka = FakeKafka([Msg(envelope("modern", "rec-1", 2))])
    lane = ReverseLane(FakeStomp(bridge=None), kafka, Receipts(), receipt_timeout_s=0.05)
    with pytest.raises(SystemExit):
        lane.step()
    assert kafka.commits == 0                     # Kafka will redeliver: at-least-once


class FakeLegacyDb:
    """Holds {entity: (version, origin)} and the inbox; raises CheckViolation for status
    'archived'. transaction() rolls both back on an exception, like Postgres."""

    def __init__(self, rows, fail_outcome_once=False):
        self.rows, self.inbox = dict(rows), {}
        self.closed = self.broken = False
        self.fail_outcome_once = fail_outcome_once
        self._result = None

    @contextmanager
    def transaction(self):
        saved = dict(self.rows), dict(self.inbox)
        try:
            yield
        except Exception:
            self.rows, self.inbox = saved
            raise

    def execute(self, sql, params=()):
        if sql.startswith("INSERT INTO reverse_inbox"):
            new = params[0] not in self.inbox
            if new:
                self.inbox[params[0]] = "processing"
            self._result = (params[0],) if new else None
        elif sql.startswith("UPDATE reverse_inbox"):
            if self.fail_outcome_once:                 # the connection dies before the commit
                self.fail_outcome_once, self.broken = False, True
                raise psycopg.OperationalError("server closed the connection")
            self.inbox[params[1]] = params[0]
        elif sql.startswith("UPDATE records"):
            version, payload, entity, guard = params
            if json.loads(payload).get("status") == "archived":
                raise psycopg.errors.CheckViolation("legacy_status_rule")
            cur = self.rows.get(entity)
            on_base = "version = %s RETURNING" in sql
            ok = cur is not None and (cur[0] == guard if on_base else cur[0] < guard)
            if ok:
                self.rows[entity] = (version, "modern")
            self._result = (1,) if ok else None
        else:
            self._result = self.rows.get(params[0])
        return self

    def fetchone(self):
        return self._result


def v2(entity, version, base, **kw):
    """A modern event as modern-app writes it since B13 (schema v2: base_version)."""
    return envelope("modern", entity, version) | {"base_version": base} | kw


@pytest.mark.parametrize("current,incoming,outcome", [
    ((3, "legacy"), 4, "applied"),
    ((4, "modern"), 4, "stale"),          # redelivery of what is already applied
    ((5, "legacy"), 4, "stale"),          # v1 cannot tell this from a redelivery (B13)
    ((4, "legacy"), 4, "conflict"),       # both systems wrote version 4: S09
])
def test_legacy_sync_outcomes_v1_events_without_base_version(current, incoming, outcome):
    db = FakeLegacyDb({"rec-1": current})
    with db.transaction():
        assert classify(db, envelope("modern", "rec-1", incoming)) == outcome


@pytest.mark.parametrize("current,base,outcome", [
    ((3, "legacy"), 3, "applied"),
    ((4, "legacy"), 3, "conflict"),       # S09: both sides bumped 3 -> 4
    ((5, "legacy"), 3, "conflict"),       # B13: modern wrote on a stale copy; was dropped as stale
    ((4, "modern"), 3, "conflict"),       # another modern write got there first
])
def test_legacy_sync_outcomes_with_base_version(current, base, outcome):
    db = FakeLegacyDb({"rec-1": current})
    with db.transaction():
        assert classify(db, v2("rec-1", base + 1, base)) == outcome
    assert classify(FakeLegacyDb({}), v2("rec-9", 2, 1)) == "missing"


def test_redelivery_is_a_duplicate_by_event_id():
    db = FakeLegacyDb({"rec-1": (3, "legacy")})
    ev = v2("rec-1", 4, 3)
    with db.transaction():
        assert classify(db, ev) == "applied"
    with db.transaction():
        assert classify(db, ev) == "duplicate"
    assert db.rows["rec-1"] == (4, "modern")


class Frame:
    def __init__(self, ev, msg_id="m1"):
        self.body = json.dumps(ev)
        self.headers = {"message-id": msg_id, "subscription": "1"}


def test_legacy_sync_dead_letters_a_business_rule_rejection_and_acks_it():
    conn = FakeStomp()
    sync = Sync(conn, FakeLegacyDb({"rec-1": (1, "legacy")}), reconnect=lambda: None)
    sync.on_message(Frame(envelope("modern", "rec-1", 2) | {"payload": {"status": "archived"}}))
    assert not sync.failed and conn.acked == ["m1"]
    assert conn.sent[0][0] == "/queue/DLQ.modern.events"
    assert conn.sent[0][2]["error_class"] == "business_rule" and sync.counts["rejected"] == 1


def test_modern_app_picks_respect_the_fault_switches():
    rng = random.Random(1)
    assert {pick_entity(rng, 20) for _ in range(500)} <= {f"rec-{i}" for i in range(1, 21)}
    assert {pick_status(rng, 0.0) for _ in range(200)} == {"active", "closed"}
    assert pick_status(rng, 1.0) == "archived"


def test_legacy_sync_parks_a_write_conflict_instead_of_dropping_it():
    conn = FakeStomp()
    sync = Sync(conn, FakeLegacyDb({"rec-1": (4, "legacy")}), reconnect=lambda: None)
    sync.on_message(Frame(envelope("modern", "rec-1", 4)))
    assert conn.acked == ["m1"] and sync.counts["conflict"] == 1
    assert conn.sent[0][0] == "/queue/DLQ.modern.events"
    assert conn.sent[0][2]["error_class"] == "write_conflict"


def test_conflict_is_parked_once_and_its_redelivery_is_a_duplicate():
    conn = FakeStomp()
    db = FakeLegacyDb({"rec-1": (5, "legacy")})
    sync = Sync(conn, db, reconnect=lambda: db)
    ev = v2("rec-1", 4, 3)
    sync.on_message(Frame(ev, "m1"))
    sync.on_message(Frame(ev, "m2"))                       # broker redelivers
    assert [h["error_class"] for _, _, h in conn.sent] == ["write_conflict"]
    assert sync.counts["conflict"] == 1 and sync.counts["duplicate"] == 1
    assert db.inbox[ev["event_id"]] == "conflict" and db.rows["rec-1"] == (5, "legacy")


def test_crash_between_dead_letter_and_commit_duplicates_the_dead_letter_never_loses_it():
    conn = FakeStomp()
    db = FakeLegacyDb({"rec-1": (5, "legacy")}, fail_outcome_once=True)
    sync = Sync(conn, db, reconnect=lambda: db)
    sync.on_message(Frame(v2("rec-1", 4, 3)))
    assert not sync.failed and conn.acked == ["m1"]
    assert [h["error_class"] for _, _, h in conn.sent] == ["write_conflict", "write_conflict"]
