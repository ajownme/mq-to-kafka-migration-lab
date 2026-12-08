"""Reverse-lane sink (B3, B13): applies modern events from ActiveMQ `modern.events` to the legacy DB.

- Inbox (idempotent consumer): every processed event_id is recorded in the legacy DB, in the same
  transaction as its effect, so a redelivery is recognised by its id and is a no-op.
- Optimistic concurrency (B13): a modern event carries `base_version`, the version of the record
  it was written against. It applies only if the legacy row is still at that version. Anything
  else is a write conflict: the legacy side changed the record after the version modern saw.
  That covers both S09 (both sides bumped v -> v+1) and a modern write on a stale copy (legacy
  already at v+2 because the forward lane lagged). Before B13 the second case looked like a
  redelivery and was dropped silently; it is the lost update the crash test hinted at.
  This service cannot know which write should win (a policy decision), so it leaves the row alone
  and parks the event in the reverse dead-letter queue with error_class write_conflict. The
  dead letter is sent before the transaction commits: a crash in between redelivers the event and
  parks it again (a duplicate dead letter), never loses it.
- Events without base_version (schema v1, in flight during a deploy) keep the old rule: applied
  if newer, a same-version legacy write is a conflict, anything else is treated as stale.
- Business-rule rejection (S07): the legacy DB refuses the event (a constraint the modern system
  does not have). The event goes to the reverse dead-letter queue with its error class.
- Losing its own DB connection is not the event's fault: reconnect and retry, never dead-letter.
- Stale lock (P5): the connection has a short lock_timeout (LOCK_TIMEOUT_MS, default 200 ms; a
  normal row lock lasts milliseconds). An event whose row stays locked is retried LOCK_RETRIES
  times, then parked in the reverse DLQ with error_class lock_timeout and recorded in the inbox,
  so one stuck session (S04) delays only the events for the rows it holds, not the whole lane.
  Before P5 there was no timeout and the lane waited for the lock as long as it was held.
- Replay: scripts/replay_reverse_dlq.py sends parked events back with the STOMP header
  `replayed: true`. Only for those does the inbox allow a second pass of an event whose outcome
  was lock_timeout or conflict; a broker redelivery is still a duplicate. Replaying in the
  original order applies a record's parked chain in sequence; a real conflict fails base_version
  again and is parked again. Nothing is overwritten.

Telemetry (10 s): reverse_throughput_eps, reverse_error_rate_per_s (rejections and lock timeouts),
reverse_dlq_depth (rejections + parked conflicts), version_conflict_rate_per_s; fact
reverse_dlq_error_class (class of the latest parked event).
"""
import json
import threading
import time
import traceback

import psycopg
import stomp

from ..telemetry.emitter import Telemetry
from .common import env, mq_queue_size

QUEUE = "/queue/modern.events"
DLQ = "DLQ.modern.events"
APPLY = ("UPDATE records SET version = %s, origin = 'modern', payload = payload || %s::jsonb, "
         "updated_at = now() WHERE entity_id = %s AND version < %s RETURNING id")
APPLY_ON_BASE = ("UPDATE records SET version = %s, origin = 'modern', payload = payload || %s::jsonb, "
                 "updated_at = now() WHERE entity_id = %s AND version = %s RETURNING id")
CURRENT = "SELECT version, origin FROM records WHERE entity_id = %s"
INBOX_DDL = ("CREATE TABLE IF NOT EXISTS reverse_inbox (event_id TEXT PRIMARY KEY, "
             "outcome TEXT NOT NULL, processed_at TIMESTAMPTZ NOT NULL DEFAULT now())")
INBOX = ("INSERT INTO reverse_inbox (event_id, outcome) VALUES (%s, 'processing') "
         "ON CONFLICT (event_id) DO NOTHING RETURNING event_id")
# a replayed event (header replayed: true) gets a second pass if it was parked
INBOX_REPLAY = ("INSERT INTO reverse_inbox (event_id, outcome) VALUES (%s, 'processing') "
                "ON CONFLICT (event_id) DO UPDATE SET outcome = 'processing', processed_at = now() "
                "WHERE reverse_inbox.outcome IN ('lock_timeout', 'conflict') RETURNING event_id")
REPLAYABLE = ("lock_timeout", "conflict")
INBOX_OUTCOME = "UPDATE reverse_inbox SET outcome = %s WHERE event_id = %s"
INBOX_PRUNE = "DELETE FROM reverse_inbox WHERE processed_at < now() - interval '7 days'"


def connect_db(dsn: str, lock_timeout_ms: int = 200):
    """The inbox table belongs to this service; it creates it (idempotently) on connect.
    lock_timeout_ms 0 means wait for a lock forever (the behaviour before P5)."""
    while True:
        try:
            db = psycopg.connect(dsn, autocommit=True, application_name="legacy.sync",
                                 connect_timeout=3, options=f"-c lock_timeout={int(lock_timeout_ms)}")
            db.execute(INBOX_DDL)
            return db
        except psycopg.OperationalError as exc:
            print(f"legacy DB unavailable, retrying: {str(exc).strip()[:120]}", flush=True)
            time.sleep(1)


def classify(db, ev: dict, replayed: bool = False) -> str:
    """Outcome for one modern event: duplicate | applied | conflict | missing | stale (stale only
    for v1 events without base_version). Run inside a transaction; raises psycopg errors
    (LockNotAvailable when the row stays locked past lock_timeout)."""
    if ev.get("event_id") and db.execute(INBOX_REPLAY if replayed else INBOX,
                                         (ev["event_id"],)).fetchone() is None:
        return "duplicate"
    payload = json.dumps(ev.get("payload") or {})
    base = ev.get("base_version")
    if base is not None:
        row = db.execute(APPLY_ON_BASE, (ev["version"], payload, ev["entity_id"], base)).fetchone()
    else:
        row = db.execute(APPLY, (ev["version"], payload, ev["entity_id"], ev["version"])).fetchone()
    if row:
        return "applied"
    cur = db.execute(CURRENT, (ev["entity_id"],)).fetchone()
    if cur is None:
        return "missing"
    if base is not None:
        return "conflict"
    version, origin = cur
    return "conflict" if version == ev["version"] and origin != "modern" else "stale"


class Sync(stomp.ConnectionListener):
    def __init__(self, conn, db, reconnect, lock_retries: int = 1, lock_backoff_s: float = 0.2):
        self.conn, self.db, self.reconnect = conn, db, reconnect
        self.lock_retries, self.lock_backoff_s = lock_retries, lock_backoff_s
        self.lock = threading.Lock()
        self.counts = {"applied": 0, "stale": 0, "conflict": 0, "missing": 0, "rejected": 0,
                       "echo": 0, "duplicate": 0, "lock_timeout": 0}
        self.error_class: str | None = None
        self.failed = False

    def on_message(self, frame):
        try:
            self.handle(frame)
        except Exception:  # noqa: BLE001  escaping here kills stomp's receiver thread silently
            traceback.print_exc()
            self.failed = True

    def handle(self, frame):
        ev = json.loads(frame.body)
        ack = (frame.headers["message-id"], frame.headers["subscription"])
        replayed = frame.headers.get("replayed") == "true"
        locked = 0
        if ev.get("origin") != "modern":                        # echo guard
            outcome = "echo"
        else:
            while True:
                try:
                    with self.db.transaction():
                        outcome = classify(self.db, ev, replayed)
                        if outcome == "conflict":                  # park it, never drop it
                            self.park(frame, "write_conflict")
                        if ev.get("event_id") and outcome != "duplicate":   # keep the first outcome
                            self.db.execute(INBOX_OUTCOME, (outcome, ev["event_id"]))
                    break
                except psycopg.errors.LockNotAvailable:      # the row stayed locked (P5)
                    locked += 1
                    if locked <= self.lock_retries:
                        time.sleep(self.lock_backoff_s * locked)
                        continue
                    outcome = "lock_timeout"
                    self.park_locked(frame, ev, replayed)
                    break
                except psycopg.Error as exc:
                    if isinstance(exc, psycopg.OperationalError) and (self.db.closed or self.db.broken):
                        print("legacy DB connection lost, reconnecting", flush=True)
                        self.db = self.reconnect()
                        continue
                    outcome = "rejected"                         # the legacy DB refused the event
                    self.park(frame, "business_rule" if isinstance(exc, psycopg.errors.CheckViolation)
                              else type(exc).__name__)
                    break
        with self.lock:
            self.counts[outcome] += 1
        self.conn.ack(*ack)

    def park_locked(self, frame, ev: dict, replayed: bool) -> None:
        """Record lock_timeout in the inbox and park the event, in one transaction that touches
        no locked row. A crash before the commit redelivers the event: it is retried, not lost."""
        with self.db.transaction():
            if ev.get("event_id"):
                self.db.execute(INBOX_REPLAY if replayed else INBOX, (ev["event_id"],))
                self.db.execute(INBOX_OUTCOME, ("lock_timeout", ev["event_id"]))
            self.park(frame, "lock_timeout")

    def park(self, frame, error_class: str) -> None:
        self.error_class = error_class
        self.conn.send(destination=f"/queue/{DLQ}", body=frame.body,
                       headers={"persistent": "true", "error_class": error_class})

    def take_counts(self) -> dict:
        with self.lock:
            counts, self.counts = self.counts, dict.fromkeys(self.counts, 0)
        return counts


def main() -> None:
    tel = Telemetry(env("TELEMETRY_PATH", "/telemetry/legacy_sync.jsonl"), "legacy_sync")

    lock_timeout_ms = int(env("LOCK_TIMEOUT_MS", "200"))

    def reconnect():
        return connect_db(env("LEGACY_DSN"), lock_timeout_ms)

    conn = stomp.Connection([(env("MQ_HOST"), int(env("MQ_STOMP_PORT")))])
    sync = Sync(conn, reconnect(), reconnect, lock_retries=int(env("LOCK_RETRIES", "1")))
    print(f"legacy-sync: lock_timeout {lock_timeout_ms} ms, {sync.lock_retries} retry", flush=True)
    conn.set_listener("sync", sync)
    conn.connect(env("MQ_USER"), env("MQ_PASS"), wait=True)
    conn.subscribe(QUEUE, id="1", ack="client-individual", headers={"activemq.prefetchSize": "50"})
    last = last_prune = time.time()
    while True:
        if sync.failed or not conn.is_connected():   # exit, do not idle as a zombie
            raise SystemExit("legacy-sync: handling failed or STOMP disconnected, exiting")
        time.sleep(max(0.0, last + 10 - time.time()))
        elapsed, last = time.time() - last, time.time()
        if time.time() - last_prune > 3600:      # redeliveries come within minutes, not days
            sync.db.execute(INBOX_PRUNE)
            last_prune = time.time()
        c = sync.take_counts()
        tel.emit(facts={"reverse_dlq_error_class": sync.error_class},
                 reverse_throughput_eps=(c["applied"] + c["stale"] + c["conflict"] + c["duplicate"]) / elapsed,
                 reverse_error_rate_per_s=(c["rejected"] + c["lock_timeout"]) / elapsed,
                 reverse_dlq_depth=mq_queue_size(DLQ),
                 version_conflict_rate_per_s=c["conflict"] / elapsed)


if __name__ == "__main__":
    main()
