"""Stand-in modern app (B3): updates records in the modern DB, and its changes flow back to the
legacy system through the reverse lane.

Transactional outbox: the record update and its event are written in ONE transaction, and a relay
publishes outbox rows to Kafka, deleting them only after Kafka confirmed them. A crash can cause a
re-publish (at-least-once; the legacy side has a version guard) but never a record change without
its event, or an event without its change: no dual write.

Control (telemetry/control.json, set by the injector):
  modern_events_per_s   update rate (default MODERN_EVENTS_PER_S, 2)
  bad_status_fraction   S07: share of updates with a status the legacy business rule rejects
  conflict_keys         S09: N > 0 concentrates updates on rec-1..rec-N; the legacy app does the
                        same, so both sides update the same records at nearly the same time
"""
import json
import random
import time

import psycopg
from confluent_kafka import Producer

from .common import ensure_topics, env, envelope, read_control

TOPIC = "modern.events.v1"
UPDATE = ("UPDATE records SET version = version + 1, origin = 'modern', "
          "payload = jsonb_set(payload, '{status}', to_jsonb(%s::text)), updated_at = now() "
          "WHERE entity_id = %s RETURNING version")
OUTBOX = "INSERT INTO outbox (event) VALUES (%s)"
RELAY_BATCH = 500


def pick_entity(rng: random.Random, conflict_keys: int) -> str:
    return f"rec-{rng.randint(1, conflict_keys or 20000)}"


def pick_status(rng: random.Random, bad_fraction: float) -> str:
    if rng.random() < bad_fraction:
        return "archived"                 # valid in modern, rejected by the legacy rule (S07)
    return rng.choice(["active", "closed"])


def write(db, rng: random.Random, ctl: dict) -> bool:
    """One business update plus its outbox event, atomically. False if the record is not in the
    modern DB yet (it arrives through CDC)."""
    entity = pick_entity(rng, ctl.get("conflict_keys") or 0)
    status = pick_status(rng, ctl.get("bad_status_fraction") or 0.0)
    with db.transaction():
        row = db.execute(UPDATE, (status, entity)).fetchone()
        if row is None:
            return False
        # base_version: the version this write was made against (B13: legacy-sync applies it only
        # if legacy is still there; otherwise it is a write conflict, not a silent drop)
        ev = envelope("modern", entity, row[0]) | {"base_version": row[0] - 1,
                                                   "payload": {"status": status}}
        db.execute(OUTBOX, (json.dumps(ev),))
    return True


def relay(db, producer) -> int:
    """Publish pending outbox rows in id order; delete them only once Kafka confirmed every one.
    If anything fails, the transaction rolls back and the rows are retried on the next call."""
    with db.transaction():
        rows = db.execute("SELECT id, event FROM outbox ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED",
                          (RELAY_BATCH,)).fetchall()
        if not rows:
            return 0
        failed: list = []
        for _id, ev in rows:
            producer.produce(TOPIC, key=ev["entity_id"], value=json.dumps(ev),
                             on_delivery=lambda err, _m: err and failed.append(err))
        if producer.flush(30) or failed:
            raise RuntimeError(f"outbox relay: {len(failed) or 'some'} events not confirmed")
        db.execute("DELETE FROM outbox WHERE id = ANY(%s)", ([r[0] for r in rows],))
    return len(rows)


def main() -> None:
    ensure_topics(env("KAFKA_BOOTSTRAP"), TOPIC)
    db = psycopg.connect(env("MODERN_DSN"), autocommit=True, application_name="modern.app")
    producer = Producer({"bootstrap.servers": env("KAFKA_BOOTSTRAP"), "enable.idempotence": True})
    rng = random.Random()
    base_rate = float(env("MODERN_EVENTS_PER_S", "2"))
    next_t = last_relay = time.monotonic()
    while True:
        ctl = read_control()
        write(db, rng, ctl)
        if time.monotonic() - last_relay >= 0.5:
            relay(db, producer)
            last_relay = time.monotonic()
        rate = ctl.get("modern_events_per_s") or base_rate
        next_t = max(next_t + 1.0 / rate, time.monotonic() - 1.0)
        time.sleep(max(0.0, next_t - time.monotonic()))


if __name__ == "__main__":
    main()
