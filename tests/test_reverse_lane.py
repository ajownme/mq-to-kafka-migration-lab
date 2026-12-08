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

    def __init__(self, rows, fail_outcome_once=False, locked=None):
        self.rows, self.inbox = dict(rows), {}
        self.locked = dict(locked or {})          # entity -> lock timeouts still to raise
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
            new = params[0] not in self.inbox or (
                "DO UPDATE" in sql and self.inbox[params[0]] in ("lock_timeout", "conflict"))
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
            if self.locked.get(entity, 0) > 0:
                self.locked[entity] -= 1
                raise psycopg.errors.LockNotAvailable("canceling statement due to lock timeout")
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
    def __init__(self, ev, msg_id="m1", replayed=False):
        self.body = json.dumps(ev)
        self.headers = {"message-id": msg_id, "subscription": "1"} | (
            {"replayed": "true"} if replayed else {})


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


# ---- P5: stale lock ------------------------------------------------------------------------

def _sync(db, conn=None):
    return Sync(conn or FakeStomp(), db, reconnect=lambda: db, lock_retries=1, lock_backoff_s=0)


def test_a_lock_that_clears_within_the_retry_applies_normally():
    db = FakeLegacyDb({"rec-1": (3, "legacy")}, locked={"rec-1": 1})
    sync = _sync(db)
    sync.on_message(Frame(v2("rec-1", 4, 3)))
    assert sync.conn.sent == [] and sync.counts["applied"] == 1
    assert db.rows["rec-1"] == (4, "modern")


def test_a_stale_lock_parks_the_event_and_the_lane_moves_on():
    db = FakeLegacyDb({"rec-1": (3, "legacy"), "rec-2": (7, "legacy")}, locked={"rec-1": 99})
    sync = _sync(db)
    blocked, other = v2("rec-1", 4, 3), v2("rec-2", 8, 7)
    sync.on_message(Frame(blocked, "m1"))
    sync.on_message(Frame(other, "m2"))
    assert not sync.failed and sync.conn.acked == ["m1", "m2"]
    assert [h["error_class"] for _, _, h in sync.conn.sent] == ["lock_timeout"]
    assert db.inbox[blocked["event_id"]] == "lock_timeout" and db.rows["rec-1"] == (3, "legacy")
    assert db.rows["rec-2"] == (8, "modern")                 # the next record is not held up
    assert sync.counts["lock_timeout"] == 1 and sync.counts["applied"] == 1


def test_redelivery_of_a_parked_event_is_a_duplicate_but_its_replay_applies():
    db = FakeLegacyDb({"rec-1": (3, "legacy")}, locked={"rec-1": 2})
    sync = _sync(db)
    ev = v2("rec-1", 4, 3)
    sync.on_message(Frame(ev, "m1"))                           # parked: lock_timeout
    sync.on_message(Frame(ev, "m2"))                           # broker redelivery
    assert sync.counts["duplicate"] == 1 and db.rows["rec-1"] == (3, "legacy")
    sync.on_message(Frame(ev, "m3", replayed=True))            # lock gone, operator replays
    assert db.rows["rec-1"] == (4, "modern") and db.inbox[ev["event_id"]] == "applied"
    sync.on_message(Frame(ev, "m4", replayed=True))            # replaying twice is harmless
    assert sync.counts["duplicate"] == 2


def test_replaying_a_parked_chain_in_order_applies_it_and_a_real_conflict_stays_parked():
    """rec-1 is locked while modern writes 3->4 then 4->5: the first is parked lock_timeout, the
    second fails base_version (legacy still at 3) and is parked as a conflict. Replayed in DLQ
    order, both apply. rec-2 had a real concurrent legacy write: its replay is parked again."""
    db = FakeLegacyDb({"rec-1": (3, "legacy"), "rec-2": (5, "legacy")}, locked={"rec-1": 2})
    sync = _sync(db)
    e1, e2, real = v2("rec-1", 4, 3), v2("rec-1", 5, 4), v2("rec-2", 5, 4)
    for i, ev in enumerate([e1, e2, real]):
        sync.on_message(Frame(ev, f"m{i}"))
    assert [h["error_class"] for _, _, h in sync.conn.sent] == ["lock_timeout", "write_conflict",
                                                                "write_conflict"]
    replay = FakeStomp()
    sync.conn = replay
    for i, ev in enumerate([e1, e2, real]):
        sync.on_message(Frame(ev, f"r{i}", replayed=True))
    assert db.rows["rec-1"] == (5, "modern")
    assert db.rows["rec-2"] == (5, "legacy")                    # never overwritten
    assert [h["error_class"] for _, _, h in replay.sent] == ["write_conflict"]
    assert db.inbox[real["event_id"]] == "conflict"


def test_replay_moves_parked_events_back_in_order_marked_as_replays():
    from migration_lab.replay import QUEUE, Replayer, selector
    conn = FakeStomp()
    r = Replayer(conn)
    for i, cls in enumerate(["lock_timeout", "write_conflict"]):
        f = Frame(v2(f"rec-{i}", 2, 1), f"d{i}")
        f.headers["error_class"] = cls
        r.on_message(f)
    assert [(d, e) for d, e, _ in conn.sent] == [(QUEUE, "rec-0"), (QUEUE, "rec-1")]
    assert all(h["replayed"] == "true" and h["persistent"] == "true" for _, _, h in conn.sent)
    assert conn.acked == ["d0", "d1"] and r.by_class == {"lock_timeout": 1, "write_conflict": 1}
    assert selector(["lock_timeout", "write_conflict"]) == \
        "error_class IN ('lock_timeout', 'write_conflict')"
    assert selector(["lock_timeout"], before_ms=2000, since_ms=1000) ==         "error_class IN ('lock_timeout') AND JMSTimestamp >= 1000 AND JMSTimestamp < 2000"
    with pytest.raises(ValueError):
        selector(["x') OR 1=1 --"])
