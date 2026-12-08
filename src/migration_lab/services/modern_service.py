"""Modern consumer: reads bridge events + Debezium CDC, upserts the modern DB, DLQs failures.
Run on the live stack (B1), including the DLQ path and the control.json fault switches."""
import functools
import json
import time

import psycopg
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from ..contract import first_error, reader_validator
from ..telemetry.emitter import Telemetry
from .common import env, p95, read_control

TOPICS = ["legacy.events.v1", "cdc.public.records"]
DLQ = "modern.dlq"
BATCH = 500           # events per DB transaction: one fsync per batch, not per event

UPSERT_IDEMPOTENT = ("INSERT INTO records (entity_id, version, origin, apply_count) VALUES (%s, %s, %s, 1) "
                     "ON CONFLICT (entity_id) DO UPDATE SET version = EXCLUDED.version, origin = EXCLUDED.origin, "
                     "apply_count = records.apply_count + 1, updated_at = now() "
                     "WHERE records.version < EXCLUDED.version")
UPSERT_NAIVE = ("INSERT INTO records (entity_id, version, origin, apply_count) VALUES (%s, %s, %s, 1) "
                "ON CONFLICT (entity_id) DO UPDATE SET version = EXCLUDED.version, origin = EXCLUDED.origin, "
                "apply_count = records.apply_count + 1, updated_at = now()")   # double-applies on replay


class SchemaValidationError(ValueError):
    """A bridge event outside this consumer's registered reader schema (P2), e.g. an unsupported
    schema_version (S06) or a missing field."""


def error_class(exc: Exception) -> str:
    return "schema_validation" if isinstance(exc, SchemaValidationError) else type(exc).__name__


def parse(topic: str, raw: bytes) -> tuple[str, int, str] | None:
    """(entity_id, version, origin), or None for an echo: a legacy row whose current version was
    written by the reverse lane (origin modern) comes back through CDC and must not be re-applied."""
    body = json.loads(raw)
    if topic.startswith("cdc."):                               # Debezium envelope
        after = (body.get("payload") or body)["after"]
        origin = after.get("origin") or "legacy"
        return None if origin == "modern" else (after["entity_id"], int(after["version"]), origin)
    reader = reader_validator("legacy.record_updated", "modern-service")   # schemas/registry.yaml
    if not reader.is_valid(body):
        raise SchemaValidationError(first_error(reader, body))
    if body.get("origin") == "modern":
        return None
    return body["entity_id"], int(body["version"]), body.get("origin", "legacy")


def source_ts(topic: str, raw: bytes) -> float | None:
    """When the change happened at the source, in epoch seconds: Debezium's commit timestamp for
    CDC rows, the legacy app's send time (right after its commit) for bridge events. None if the
    event does not say. Used for end-to-end lag (P3): source commit -> applied here."""
    try:
        body = json.loads(raw)
    except ValueError:
        return None
    if topic.startswith("cdc."):
        ms = ((body.get("payload") or body).get("source") or {}).get("ts_ms")
        return ms / 1000 if isinstance(ms, (int, float)) else None
    ts = body.get("ts")
    return float(ts) if isinstance(ts, (int, float)) else None


def connect_db(dsn: str):
    """Connect, waiting out a restarting database ("the database system is starting up").
    The server runs synchronous_commit=off (fsync took ~565 ms on the dev disk), but this
    consumer turns it back on for its own session: it stores Kafka offsets after a commit, so a
    commit must survive a crash. Batching (apply_batch) keeps it to one fsync per batch."""
    while True:
        try:
            db = psycopg.connect(dsn, autocommit=True, connect_timeout=3)
            db.execute("SET synchronous_commit = on")
            return db
        except psycopg.OperationalError as exc:
            print(f"modern DB unavailable, retrying: {str(exc).strip()[:120]}", flush=True)
            time.sleep(1)


def _connection_lost(db, exc: Exception) -> bool:
    return isinstance(exc, psycopg.OperationalError) and (db.closed or db.broken)


def apply_batch(db, sql: str, rows: list[tuple], reconnect, before_each=lambda: None):
    """Apply rows in one durable transaction. Returns (connection, {row index: error}, ms per row).

    - Our own connection lost: reconnect and retry the whole batch. Losing our database is not
      the events' fault, so they must not be dead-lettered; if the lost attempt had committed,
      the version guard turns the retry into a no-op.
    - A statement error on a healthy connection: the transaction rolled back, so apply the rows
      one by one to find the bad ones and report them (the caller dead-letters those only).
    """
    while True:
        try:
            ms = []
            with db.transaction():
                for row in rows:
                    t = time.time()
                    before_each()
                    db.execute(sql, row)
                    ms.append((time.time() - t) * 1000)
            return db, {}, ms
        except psycopg.Error as exc:
            if not _connection_lost(db, exc):
                break
            print("modern DB connection lost, reconnecting", flush=True)
            db = reconnect()
    errors: dict[int, Exception] = {}
    ms = []
    for i, row in enumerate(rows):
        while True:
            try:
                t = time.time()
                with db.transaction():
                    db.execute(sql, row)
                ms.append((time.time() - t) * 1000)
                break
            except psycopg.Error as exc:
                if _connection_lost(db, exc):
                    db = reconnect()
                    continue
                errors[i] = exc
                break
    return db, errors, ms


def fetch_size(extra_latency_ms: float, budget_ms: float = 5000) -> int:
    """Events to fetch per loop: a full batch, or with a per-event delay (the S02 slow consumer)
    only what can be applied in about budget_ms. A 500-event batch at 800 ms/event took ~400 s:
    no telemetry for that long (the slow consumer went dark) and past Kafka's 300 s
    max.poll.interval.ms. Found while recording data-v1.2."""
    if extra_latency_ms <= 0:
        return BATCH
    return max(1, min(BATCH, int(budget_ms // extra_latency_ms)))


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
                  # Commit only offsets stored after the batch is durable in the DB (or flushed to
                  # the DLQ), not every offset consume() returned: a crash in between would skip it.
                  "enable.auto.offset.store": False,
                  "topic.metadata.refresh.interval.ms": 10000})
    c.subscribe(TOPICS)
    dlq = Producer({"bootstrap.servers": env("KAFKA_BOOTSTRAP")})
    times: list[float] = []
    e2e: list[float] = []                 # source commit -> durable here, seconds (P3)
    errors = processed = echoes = 0
    last_emit = time.time()
    paused = False
    dlq_first_ts, dlq_error_class = None, None   # in-process only: reset if the service restarts
    while True:
        # S08 stall: pause fetching but keep polling, so the consumer stays in its group (no
        # rebalance, no error) while lag grows: a stuck pipeline nobody is alerted about.
        loop_ctl = read_control()
        stall = loop_ctl.get("stall", False)
        if stall != paused and c.assignment():
            (c.pause if stall else c.resume)(c.assignment())
            paused = stall
        msgs = [m for m in c.consume(num_messages=fetch_size(loop_ctl.get("extra_latency_ms", 0)),
                                     timeout=1.0) if not m.error()]
        if msgs:
            ctl = read_control()
            processed += len(msgs)
            failed: list[tuple] = []          # (message, error class)
            todo: list[tuple] = []            # (message, (entity, version))
            for m in msgs:
                if ctl["fail"]:               # injected downstream outage (S05)
                    failed.append((m, ctl["fail_class"]))
                    times.append(0.0)
                    continue
                try:
                    row = parse(m.topic(), m.value())
                    if row is None:
                        echoes += 1
                    else:
                        todo.append((m, row))
                except Exception as exc:  # noqa: BLE001  a bad event goes to the DLQ by design
                    failed.append((m, error_class(exc)))
            if todo:
                db, errs, ms = apply_batch(
                    db, UPSERT_IDEMPOTENT if idempotent else UPSERT_NAIVE, [r for _, r in todo],
                    reconnect, before_each=functools.partial(time.sleep, ctl["extra_latency_ms"] / 1000))
                times.extend(ms)
                failed += [(todo[i][0], error_class(e)) for i, e in errs.items()]
                now = time.time()                 # after the batch commit
                e2e += [now - ts for i, (m, _) in enumerate(todo)
                        if i not in errs and (ts := source_ts(m.topic(), m.value())) is not None]
            if failed:
                errors += len(failed)
                dlq_error_class = failed[-1][1]
                dlq_first_ts = dlq_first_ts or time.time()
                for m, cls in failed:
                    dlq.produce(DLQ, value=m.value(), headers={"error_class": cls})
                if dlq.flush(30):             # the DLQ copy must be durable before the offset moves
                    raise SystemExit("modern: dead-letter hand-off failed, exiting to reprocess")
            for m in msgs:                    # committed (or dead-lettered): now safe to move on
                c.store_offsets(m)
        if time.time() - last_emit >= 10:
            elapsed = time.time() - last_emit
            facts = {"consumer_idempotent": idempotent, "dlq_error_class": dlq_error_class,
                     "dlq_event_age_s": round(time.time() - dlq_first_ts) if dlq_first_ts else None}
            tel.emit(facts=facts,
                     consumer_group_lag=consumer_lag(c), consumer_process_ms_p95=p95(times),
                     consumer_error_rate_per_s=errors / elapsed,
                     consumer_throughput_per_s=processed / elapsed, dlq_depth=dlq_depth(c),
                     e2e_lag_s_p95=p95(e2e) if e2e else None)
            times.clear()
            e2e.clear()
            errors = processed = 0
            last_emit = time.time()


if __name__ == "__main__":
    main()
