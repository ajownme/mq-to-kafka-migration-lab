"""Stand-in legacy app: updates rows in the legacy DB and publishes an event to ActiveMQ.
Runs on the live stack (B1). Rate is controlled live via control.json (that switch is unverified)."""
import json
import random
import time

import psycopg
import stomp

from .common import env, envelope, read_control


def main() -> None:
    db = psycopg.connect(env("LEGACY_DSN"), autocommit=True)
    mq = stomp.Connection([(env("MQ_HOST"), int(env("MQ_STOMP_PORT")))])
    mq.connect(env("MQ_USER"), env("MQ_PASS"), wait=True)
    base_rate = float(env("LEGACY_EVENTS_PER_S", "5"))
    while True:
        rate = read_control().get("events_per_s") or base_rate
        entity = f"rec-{random.randint(1, 20000)}"
        row = db.execute("UPDATE records SET version = version + 1, updated_at = now() "
                         "WHERE entity_id = %s RETURNING version", (entity,)).fetchone()
        mq.send(destination="/queue/legacy.events",
                body=json.dumps(envelope("legacy", entity, row[0])))
        time.sleep(1.0 / rate)


if __name__ == "__main__":
    main()
