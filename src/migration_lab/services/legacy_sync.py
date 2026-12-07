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

Telemetry (10 s): reverse_throughput_eps, reverse_error_rate_per_s (rejections),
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
INBOX_OUTCOME = "UPDATE reverse_inbox SET outcome = %s WHERE event_id = %s"
INBOX_PRUNE = "DELETE FROM reverse_inbox WHERE processed_at < now() - interval '7 days'"


def connect_db(dsn: str):
    """The inbox table belongs to this service; it creates it (idempotently) on connect."""
    while True:
        try:
            db = psycopg.connect(dsn, autocommit=True, application_name="legacy.sync",
                                 connect_timeout=3)
            db.execute(INBOX_DDL)
            return db
        except psycopg.OperationalError as exc:
            print(f"legacy DB unavailable, retrying: {str(exc).strip()[:120]}", flush=True)
            time.sleep(1)


def classify(db, ev: dict) -> str:
    """Outcome for one modern event: duplicate | applied | conflict | missing | stale (stale only
    for v1 events without base_version). Run inside a transaction; raises psycopg errors."""
    if ev.get("event_id") and db.execute(INBOX, (ev["event_id"],)).fetchone() is None:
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
    def __init__(self, conn, db, reconnect):
        self.conn, self.db, self.reconnect = conn, db, reconnect
        self.lock = threading.Lock()
        self.counts = {"applied": 0, "stale": 0, "conflict": 0, "missing": 0, "rejected": 0,
                       "echo": 0, "duplicate": 0}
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
        if ev.get("origin") != "modern":                        # echo guard
            outcome = "echo"
        else:
            while True:
                try:
                    with self.db.transaction():
                        outcome = classify(self.db, ev)
                        if outcome == "conflict":                  # park it, never drop it
                            self.park(frame, "write_conflict")
                        if ev.get("event_id") and outcome != "duplicate":   # keep the first outcome
                            self.db.execute(INBOX_OUTCOME, (outcome, ev["event_id"]))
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

    def reconnect():
        return connect_db(env("LEGACY_DSN"))

    conn = stomp.Connection([(env("MQ_HOST"), int(env("MQ_STOMP_PORT")))])
    sync = Sync(conn, reconnect(), reconnect)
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
                 reverse_error_rate_per_s=c["rejected"] / elapsed,
                 reverse_dlq_depth=mq_queue_size(DLQ),
                 version_conflict_rate_per_s=c["conflict"] / elapsed)


if __name__ == "__main__":
    main()
