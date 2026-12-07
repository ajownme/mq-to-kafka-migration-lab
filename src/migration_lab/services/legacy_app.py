"""Stand-in legacy app: updates rows in the legacy DB and publishes an event to ActiveMQ.
Runs on the live stack (B1). Rate is controlled live via control.json (the injector's ramp).
Uses a 5 s lock_timeout, as a typical app would: a locked row (S04) costs one slow request,
it does not hang this single-threaded stand-in forever."""
import json
import random
import time

import psycopg
import stomp

from .common import env, envelope, read_control


def main() -> None:
    db = psycopg.connect(env("LEGACY_DSN"), autocommit=True, application_name="legacy.app",
                         options="-c lock_timeout=5000")
    mq = stomp.Connection([(env("MQ_HOST"), int(env("MQ_STOMP_PORT")))])
    mq.connect(env("MQ_USER"), env("MQ_PASS"), wait=True)
    base_rate = float(env("LEGACY_EVENTS_PER_S", "5"))
    next_t = time.monotonic()
    while True:
        rate = read_control().get("events_per_s") or base_rate
        # S09: conflict_keys concentrates updates on a few records, as the modern app does too
        entity = f"rec-{random.randint(1, read_control().get('conflict_keys') or 20000)}"
        try:
            row = db.execute("UPDATE records SET version = version + 1, origin = 'legacy', updated_at = now() "
                             "WHERE entity_id = %s RETURNING version", (entity,)).fetchone()
        except psycopg.errors.LockNotAvailable:
            print(f"lock timeout on {entity}, skipped")
            continue
        ev = envelope("legacy", entity, row[0])
        if random.random() < read_control().get("bad_fraction", 0.0):   # S06 schema drift
            ev["schema_version"] = 2
        # persistent: STOMP sends are non-persistent by default, so a broker restart would drop
        # whatever is still queued (measured in docs/RESULTS.md section 6).
        mq.send(destination="/queue/legacy.events", body=json.dumps(ev), headers={"persistent": "true"})
        # Pace on a schedule so the work time counts toward the interval; after a stall
        # (e.g. a lock wait) resume the rate instead of bursting to catch up.
        next_t = max(next_t + 1.0 / rate, time.monotonic() - 1.0)
        time.sleep(max(0.0, next_t - time.monotonic()))


if __name__ == "__main__":
    main()
