"""B13 crash test of the reverse lane (modern -> legacy) on the live stack.

    python scripts/reverse_crash_test.py                       # 15 kills over 300 s at 20 updates/s
    python scripts/reverse_crash_test.py --crashes 0           # control run

The modern app writes at --rate through its transactional outbox while modern-app, the bridge
(both lanes) and legacy-sync are SIGKILLed in turn. Afterwards every modern event that reached
Kafka (`modern.events.v1`, from the offset at the start) is looked up in legacy-sync's inbox:
- lost: in Kafka but never processed on the legacy side;
- every conflict must be in the reverse DLQ (it is parked before its transaction commits);
- the outbox must be empty (no committed modern write left unpublished).
Writes a JSON report to evidence/delivery/. Needs `docker compose --profile apps up -d --wait`
and no fault switched on (telemetry/control.json empty).
"""
import argparse
import json
import os
import random
import sys
import threading
import time
import uuid
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition
from delivery_test import KAFKA, MODERN_DSN, chaos

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
os.environ.setdefault("MQ_HOST", "localhost")
os.environ.setdefault("MQ_USER", "admin")
os.environ.setdefault("MQ_PASS", "admin")
from migration_lab.delivery import reconcile_reverse
from migration_lab.injector.faults import CONTROL, LEGACY_DSN, set_control
from migration_lab.services.common import mq_queue_size

TOPIC, QUEUE, DLQ = "modern.events.v1", "modern.events", "DLQ.modern.events"


def high_watermark() -> int:
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"rev-audit-{uuid.uuid4()}"})
    try:
        return c.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=10)[1]
    finally:
        c.close()


def kafka_ids(start: int) -> list[str]:
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"rev-audit-{uuid.uuid4()}",
                  "enable.auto.commit": False})
    hi = c.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=10)[1]
    c.assign([TopicPartition(TOPIC, 0, start)])
    out, pos = [], start
    while pos < hi:
        msg = c.poll(5.0)
        if msg is None:
            break
        if msg.error():
            continue
        pos = msg.offset() + 1
        out.append(json.loads(msg.value())["event_id"])
    c.close()
    return out


def inbox(ids: list[str]) -> dict[str, str]:
    with psycopg.connect(LEGACY_DSN) as db:
        return dict(db.execute("SELECT event_id, outcome FROM reverse_inbox WHERE event_id = ANY(%s)",
                               (list(set(ids)),)).fetchall())


def outbox_left() -> int:
    with psycopg.connect(MODERN_DSN) as db:
        return db.execute("SELECT count(*) FROM outbox").fetchone()[0]


def dlq_depth() -> int:
    v = mq_queue_size(DLQ)
    if v is None:
        raise SystemExit("ActiveMQ Jolokia not reachable")
    return int(v)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--crashes", type=int, default=15)
    ap.add_argument("--duration", type=float, default=300)
    ap.add_argument("--rate", type=float, default=20, help="modern updates per second")
    ap.add_argument("--targets", default="modern-app,bridge,legacy-sync")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--drain-timeout", type=float, default=300)
    ap.add_argument("--out", default="evidence/delivery")
    a = ap.parse_args()
    if CONTROL.exists() and json.loads(CONTROL.read_text() or "{}"):
        raise SystemExit(f"a fault is switched on ({CONTROL.read_text()}); run the injector's clear")

    start, dlq0 = high_watermark(), dlq_depth()
    rng, log = random.Random(a.seed), []
    set_control(modern_events_per_s=a.rate)
    t0 = time.time()
    try:
        th = threading.Thread(target=chaos, args=(a.targets.split(","), a.crashes, a.duration, rng,
                                                  log, t0))
        th.start()
        th.join()
        time.sleep(max(0.0, t0 + a.duration - time.time()))
    finally:
        CONTROL.write_text("{}")
    print(f"load done after {time.time() - t0:.0f}s, {len(log)} crashes; draining...", flush=True)

    t_drain = time.time()
    while True:                       # until the lane is empty and every event has an outcome
        ids = kafka_ids(start)
        known = inbox(ids)
        if (outbox_left() == 0 and mq_queue_size(QUEUE) == 0 and len(set(ids) - set(known)) == 0) \
                or time.time() - t_drain > a.drain_timeout:
            break
        time.sleep(5)
    rec = reconcile_reverse(ids, known, dlq_depth() - dlq0, outbox_left())
    report = {"test": "reverse-lane crash test (B13)", "started": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(t0)),
              "args": vars(a), "crashes": log, "drain_s": round(time.time() - t_drain, 1),
              "reconciliation": rec.to_dict()}
    out = ROOT / a.out / (time.strftime("%Y%m%dT%H%M%S", time.localtime(t0))
                          + f"-reverse-{a.targets.replace(',', '+')}-{a.crashes}crash.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(rec.to_dict(), indent=2))
    print(f"drain {report['drain_s']}s, clean={rec.clean} -> {out}")


if __name__ == "__main__":
    main()
