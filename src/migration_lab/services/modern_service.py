"""Modern consumer: reads bridge events + Debezium CDC, upserts the modern DB, DLQs failures.
Run on the live stack (B1), including the DLQ path and the control.json fault switches."""
import json
import time

import psycopg
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from ..telemetry.emitter import Telemetry
from .common import env, p95, read_control

TOPICS = ["legacy.events.v1", "cdc.public.records"]
DLQ = "modern.dlq"
SUPPORTED_SCHEMA = 1

UPSERT_IDEMPOTENT = ("INSERT INTO records (entity_id, version, apply_count) VALUES (%s, %s, 1) "
                     "ON CONFLICT (entity_id) DO UPDATE SET version = EXCLUDED.version, "
                     "apply_count = records.apply_count + 1, updated_at = now() "
                     "WHERE records.version < EXCLUDED.version")
UPSERT_NAIVE = ("INSERT INTO records (entity_id, version, apply_count) VALUES (%s, %s, 1) "
                "ON CONFLICT (entity_id) DO UPDATE SET version = EXCLUDED.version, "
                "apply_count = records.apply_count + 1, updated_at = now()")   # double-applies on replay


class SchemaValidationError(ValueError):
    """A bridge event whose schema_version this consumer does not support (S06)."""


def error_class(exc: Exception) -> str:
    return "schema_validation" if isinstance(exc, SchemaValidationError) else type(exc).__name__


def parse(topic: str, raw: bytes) -> tuple[str, int]:
    body = json.loads(raw)
    if topic.startswith("cdc."):                               # Debezium envelope
        after = (body.get("payload") or body)["after"]
        return after["entity_id"], int(after["version"])
    if body.get("schema_version") != SUPPORTED_SCHEMA:
        raise SchemaValidationError(f"schema_version {body.get('schema_version')}")
    return body["entity_id"], int(body["version"])


def connect_db(dsn: str):
    """Connect, waiting out a restarting database ("the database system is starting up")."""
    while True:
        try:
            return psycopg.connect(dsn, autocommit=True, connect_timeout=3)
        except psycopg.OperationalError as exc:
            print(f"modern DB unavailable, retrying: {str(exc).strip()[:120]}", flush=True)
            time.sleep(1)


def upsert(db, sql: str, params: tuple, reconnect):
    """Losing our own database is not the event's fault, so it must not dead-letter the event:
    reconnect and retry instead. If the lost attempt had committed, the version guard turns the
    retry into a no-op. Returns the connection in use. Errors on a healthy connection propagate."""
    while True:
        try:
            db.execute(sql, params)
            return db
        except psycopg.OperationalError:
            if not (db.closed or db.broken):
                raise
            print("modern DB connection lost, reconnecting", flush=True)
            db = reconnect()


def consumer_lag(c: Consumer) -> float:
    # cached=False: cached watermarks only advance while fetching, so a paused (stalled)
    # consumer would otherwise report a flat lag while the topic keeps growing.
    total = 0
    for tp in c.assignment():
        _lo, hi = c.get_watermark_offsets(tp, cached=False)
        pos = c.position([tp])[0].offset
        total += max(0, hi - pos) if pos >= 0 else 0
    return float(total)


def dlq_depth(c: Consumer) -> float:
    """The DLQ topic is only auto-created on the first failure; until then its depth is 0."""
    try:
        lo, hi = c.get_watermark_offsets(TopicPartition(DLQ, 0), cached=False)
    except KafkaException:
        return 0.0
    return float(hi - lo)


def main() -> None:
    tel = Telemetry(env("TELEMETRY_PATH", "/telemetry/modern.jsonl"), "modern")
    idempotent = env("IDEMPOTENT", "true").lower() == "true"
    def reconnect():
        return connect_db(env("MODERN_DSN"))

    db = reconnect()
    # The CDC topic only appears once the Debezium connector is registered; re-check for it every
    # 10 s instead of librdkafka's 5 min default so a late registration is picked up promptly.
    c = Consumer({"bootstrap.servers": env("KAFKA_BOOTSTRAP"), "group.id": "modern-service",
                  "auto.offset.reset": "earliest", "enable.auto.commit": True,
                  # Commit only offsets stored after the DB write (or DLQ hand-off), not every
                  # offset poll() returned: a crash between the two would otherwise skip an event.
                  "enable.auto.offset.store": False,
                  "topic.metadata.refresh.interval.ms": 10000})
    c.subscribe(TOPICS)
    dlq = Producer({"bootstrap.servers": env("KAFKA_BOOTSTRAP")})
    times: list[float] = []
    errors = processed = 0
    last_emit = time.time()
    paused = False
    dlq_first_ts, dlq_error_class = None, None   # in-process only: reset if the service restarts
    while True:
        # S08 stall: pause fetching but keep polling, so the consumer stays in its group (no
        # rebalance, no error) while lag grows: a stuck pipeline nobody is alerted about.
        stall = read_control().get("stall", False)
        if stall != paused and c.assignment():
            (c.pause if stall else c.resume)(c.assignment())
            paused = stall
        msg = c.poll(1.0)
        if msg is not None and not msg.error():
            ctl = read_control()
            t0 = time.time()
            processed += 1
            try:
                if ctl["fail"]:
                    raise ConnectionRefusedError(ctl["fail_class"])
                time.sleep(ctl["extra_latency_ms"] / 1000)
                entity, version = parse(msg.topic(), msg.value())
                db = upsert(db, UPSERT_IDEMPOTENT if idempotent else UPSERT_NAIVE, (entity, version),
                            reconnect)
            except Exception as exc:  # noqa: BLE001  any event failure goes to the DLQ by design
                errors += 1
                dlq_error_class = ctl["fail_class"] if ctl["fail"] else error_class(exc)
                dlq_first_ts = dlq_first_ts or time.time()
                dlq.produce(DLQ, value=msg.value(), headers={"error_class": dlq_error_class})
                dlq.poll(0)
            times.append((time.time() - t0) * 1000)
            c.store_offsets(msg)
        if time.time() - last_emit >= 10:
            elapsed = time.time() - last_emit
            facts = {"consumer_idempotent": idempotent, "dlq_error_class": dlq_error_class,
                     "dlq_event_age_s": round(time.time() - dlq_first_ts) if dlq_first_ts else None}
            tel.emit(facts=facts,
                     consumer_group_lag=consumer_lag(c), consumer_process_ms_p95=p95(times),
                     consumer_error_rate_per_s=errors / elapsed,
                     consumer_throughput_per_s=processed / elapsed, dlq_depth=dlq_depth(c))
            times.clear()
            errors = processed = 0
            last_emit = time.time()


if __name__ == "__main__":
    main()
