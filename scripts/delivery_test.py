"""P1 delivery-guarantees test on the live stack: publish under load, crash the bridge and the
modern service repeatedly, then reconcile ActiveMQ -> Kafka -> modern DB per event.

    python scripts/delivery_test.py                     # 20 crashes, ~5 min of load
    python scripts/delivery_test.py --crashes 0         # control run, no crashes

Needs `docker compose --profile apps up -d --wait`. Crashes are `docker kill` (SIGKILL, no
graceful shutdown), followed by `docker start` after a random pause: a manual kill does not
trigger the compose restart policy. The test producer uses its own key prefix, so the legacy
app's background traffic does not affect the counts. Writes a JSON report to evidence/delivery/.
"""
import argparse
import contextlib
import json
import random
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import psycopg
import stomp
from confluent_kafka import Consumer, KafkaException, TopicPartition

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from migration_lab.delivery import reconcile
from migration_lab.services.common import envelope

PROJECT = "mq-to-kafka-migration-lab"
MODERN_DSN = "postgresql://modern:modern@localhost:5434/modern"
KAFKA = "localhost:9092"


def docker(*args: str) -> str:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=True).stdout.strip()


def container(service: str) -> str:
    return f"{PROJECT}-{service}-1"


class Receipts(stomp.ConnectionListener):
    def __init__(self):
        self.got: set[str] = set()

    def on_receipt(self, frame):
        self.got.add(frame.headers["receipt-id"])


class Publisher:
    """At-least-once test producer. Every RECEIPT_EVERY sends it asks the broker for a receipt;
    an event counts as published once a receipt after it arrives (STOMP frames on one connection
    are processed in order). If the broker goes away, it reconnects and resends every unconfirmed
    event with the same event_id, so resends show up as duplicates, never as new events."""
    RECEIPT_EVERY = 50

    def __init__(self, persistent: bool):
        self.headers = {"persistent": "true"} if persistent else {}
        self.pending: list[tuple[dict, str | None]] = []   # (event, receipt id after it)
        self.confirmed: list[tuple[str, int, str]] = []
        self.resent = self.reconnects = self.count = self.n = 0
        self._connect()

    def _connect(self) -> None:
        while True:
            try:
                self.mq = stomp.Connection([("localhost", 61613)], reconnect_attempts_max=1)
                self.rx = Receipts()
                self.mq.set_listener("r", self.rx)
                self.mq.connect("admin", "admin", wait=True)
                return
            except Exception:  # noqa: BLE001  broker down: keep trying
                time.sleep(1)

    def _send(self, ev: dict, want_receipt: bool) -> str | None:
        self.n += 1
        rid = f"r{self.n}" if want_receipt else None
        self.mq.send(destination="/queue/legacy.events", body=json.dumps(ev),
                     headers=self.headers | ({"receipt": rid} if rid else {}))
        return rid

    def _confirm(self) -> None:
        last = max((i for i, (_, rid) in enumerate(self.pending) if rid in self.rx.got), default=-1)
        for ev, _ in self.pending[:last + 1]:
            self.confirmed.append((ev["entity_id"], ev["version"], ev["event_id"]))
        del self.pending[:last + 1]

    def _recover(self) -> None:
        """Reconnect and resend every unconfirmed event (same event_id: a duplicate, not new)."""
        self.reconnects += 1
        with contextlib.suppress(Exception):
            self.mq.disconnect()
        events = [ev for ev, _ in self.pending]
        while True:
            self._connect()
            try:
                self.pending = [(ev, self._send(ev, i % self.RECEIPT_EVERY == 0 or i == len(events) - 1))
                                for i, ev in enumerate(events)]
                self.resent += len(events)
                return
            except Exception:  # noqa: BLE001  broker went away again mid-resend
                time.sleep(1)

    def send(self, ev: dict) -> None:
        self.count += 1
        self.pending.append((ev, None))
        try:
            if not self.mq.is_connected():
                raise ConnectionError("not connected")
            self.pending[-1] = (ev, self._send(ev, self.count % self.RECEIPT_EVERY == 0))
            self._confirm()
        except Exception:  # noqa: BLE001
            self._recover()

    def flush(self, timeout: float = 180) -> None:
        deadline = time.time() + timeout
        while self.pending and time.time() < deadline:
            try:
                if not self.mq.is_connected():
                    raise ConnectionError("not connected")
                self.n += 1   # a marker frame with a receipt confirms everything sent before it
                rid = f"end{self.n}"
                self.mq.send(destination="/queue/delivery.test.done", body="end", headers={"receipt": rid})
                self.pending[-1] = (self.pending[-1][0], rid)
                for _ in range(50):
                    time.sleep(0.1)
                    self._confirm()
                    if not self.pending:
                        break
            except Exception:  # noqa: BLE001
                self._recover()
        self.mq.disconnect()


def publish(prefix: str, keys: int, rate: float, duration: float, rng: random.Random,
            persistent: bool, out: dict, done: threading.Event) -> None:
    pub = Publisher(persistent)
    version = [0] * keys
    end, next_t = time.monotonic() + duration, time.monotonic()
    while time.monotonic() < end:
        k = rng.randrange(keys)
        version[k] += 1
        pub.send(envelope("legacy", f"{prefix}{k:04d}", version[k]))
        next_t = max(next_t + 1.0 / rate, time.monotonic() - 1.0)   # no catch-up burst after an outage
        time.sleep(max(0.0, next_t - time.monotonic()))
    pub.flush()
    out.update(published=pub.confirmed, unconfirmed=len(pub.pending), resent=pub.resent,
               reconnects=pub.reconnects)
    done.set()


def ready(service: str) -> bool:
    """Brokers take a while to serve again after a SIGKILL; processes are ready once started."""
    try:
        if service == "kafka":
            from confluent_kafka.admin import AdminClient
            AdminClient({"bootstrap.servers": KAFKA}).list_topics("legacy.events.v1", timeout=2)
            return bool(Consumer({"bootstrap.servers": KAFKA, "group.id": "ready-probe"})
                        .list_topics("legacy.events.v1", timeout=2).topics["legacy.events.v1"].partitions)
        if service == "modern-db":
            psycopg.connect(MODERN_DSN, connect_timeout=2).close()
        if service == "activemq":
            c = stomp.Connection([("localhost", 61613)], reconnect_attempts_max=1)
            c.connect("admin", "admin", wait=True)
            c.disconnect()
        return True
    except Exception:  # noqa: BLE001
        return False


def chaos(targets: list[str], crashes: int, duration: float, rng: random.Random, log: list,
          t0: float, backlog: float = 0) -> None:
    """Crash i starts at t0 + (i + 1) * gap on a fixed schedule, so downtime and docker latency
    do not push later crashes past the end of the load."""
    gap = duration / (crashes + 1)
    for i in range(crashes):
        time.sleep(max(0.0, t0 + (i + 1) * gap - time.time()))
        service = targets[i % len(targets)]
        down = rng.uniform(2, 8)
        queued = backlog if service == "activemq" else 0
        if queued:   # stop the bridge first so events are queued when the broker dies
            docker("stop", "-t", "0", container("bridge"))
            time.sleep(queued)
        t = time.time()
        try:
            docker("kill", container(service))
        except subprocess.CalledProcessError as exc:   # e.g. already restarting on its own
            print(f"  kill {service} failed: {exc.stderr.strip()}", flush=True)
        time.sleep(down)
        docker("start", container(service))
        while not ready(service):   # never crash a broker again before it has recovered
            time.sleep(1)
        ready_s = time.time() - t - down
        if queued:
            docker("start", container("bridge"))
        log.append({"t_s": round(t - t0, 1), "service": service, "down_s": round(down, 1), "backlog_s": queued, "ready_after_start_s": round(ready_s, 1),
                    "back_s": round(time.time() - t0, 1)})
        print(f"  crash {i + 1}/{crashes} at {t - t0:.0f}s: {service} down {down:.1f}s, "
              f"serving {ready_s:.0f}s after start", flush=True)


def db_state(prefix: str) -> dict[str, tuple[int, int]]:
    with psycopg.connect(MODERN_DSN) as db:
        rows = db.execute("SELECT entity_id, version, apply_count FROM records "
                          "WHERE entity_id LIKE %s", (prefix + "%",)).fetchall()
    return {e: (v, a) for e, v, a in rows}


def wait_drained(prefix: str, published: list, timeout: float) -> float:
    want: dict[str, int] = {}
    for key, version, _ in published:
        want[key] = max(version, want.get(key, 0))
    start, last_progress, last_done = time.time(), time.time(), -1
    while time.time() - last_progress < timeout:
        state = db_state(prefix)
        done = sum(state.get(k, (0, 0))[0] >= v for k, v in want.items())
        if done == len(want):
            return time.time() - start
        if done != last_done:
            last_done, last_progress = done, time.time()
        time.sleep(5)
    print(f"  not drained: no progress for {timeout:.0f}s", flush=True)
    return time.time() - start


def scan_topic(topic: str, prefix: str) -> list[tuple[str, int, str]]:
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"delivery-audit-{uuid.uuid4()}",
                  "enable.auto.commit": False})
    out = []
    try:
        _lo, hi = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
    except KafkaException:
        return out
    c.assign([TopicPartition(topic, 0, 0)])
    pos = 0
    while pos < hi:
        msg = c.poll(5.0)
        if msg is None:
            break
        if msg.error():
            continue
        pos = msg.offset() + 1
        if (msg.key() or b"").decode().startswith(prefix) or topic == "modern.dlq" and prefix.encode() in msg.value():
            ev = json.loads(msg.value())
            out.append((ev["entity_id"], int(ev["version"]), ev["event_id"]))
    c.close()
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--crashes", type=int, default=20)
    ap.add_argument("--duration", type=float, default=300, help="seconds of load")
    ap.add_argument("--rate", type=float, default=200, help="test events per second")
    ap.add_argument("--keys", type=int, default=300)
    ap.add_argument("--targets", default="bridge,modern-service",
                    help="services to kill in turn: bridge, modern-service, activemq, kafka, modern-db")
    ap.add_argument("--backlog", type=float, default=0,
                    help="seconds to stop the bridge before each ActiveMQ kill, so events are queued")
    ap.add_argument("--persistent", action="store_true", help="send with STOMP persistent:true")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--drain-timeout", type=float, default=180)
    ap.add_argument("--out", type=Path, default=ROOT / "evidence" / "delivery")
    args = ap.parse_args()

    idempotent = "IDEMPOTENT=true" in docker("inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}",
                                               container("modern-service"))
    run = time.strftime("%Y%m%dT%H%M%S")
    prefix = f"dg-{run}-"
    rng = random.Random(args.seed)
    pub_out: dict = {}
    crash_log: list = []
    done = threading.Event()
    print(f"run {run}: {args.rate:.0f} ev/s x {args.duration:.0f}s over {args.keys} keys, "
          f"{args.crashes} crashes, idempotent consumer={idempotent}", flush=True)
    t0 = time.time()
    pub = threading.Thread(target=publish, args=(prefix, args.keys, args.rate, args.duration,
                                                 random.Random(args.seed + 1), args.persistent, pub_out, done))
    pub.start()
    chaos(args.targets.split(","), args.crashes, args.duration, rng, crash_log, t0, args.backlog)
    pub.join()
    published = pub_out["published"]
    publish_s = time.time() - t0
    in_load = sum(c["back_s"] <= args.duration for c in crash_log)
    print(f"published {len(published)} in {publish_s:.0f}s, {in_load}/{len(crash_log)} crashes "
          "fully inside the load; draining...", flush=True)
    drain_s = wait_drained(prefix, published, args.drain_timeout)

    topic = scan_topic("legacy.events.v1", prefix)
    dlq = scan_topic("modern.dlq", prefix)
    result = reconcile(published, topic, db_state(prefix), idempotent=idempotent)
    report = {"run": run, "idempotent_consumer": idempotent, "params": vars(args) | {"out": None},
              "publish_s": round(publish_s), "crashes_inside_load": in_load,
              "producer": {k: v for k, v in pub_out.items() if k != "published"},
              "crashes": crash_log, "drain_s": round(drain_s), "dead_lettered": len(dlq),
              "reconciliation": result.as_dict(), "clean": result.clean}
    args.out.mkdir(parents=True, exist_ok=True)
    path = args.out / f"{run}-{'idem' if idempotent else 'naive'}-{args.targets.replace(',', '+')}-{args.crashes}crash.json"
    path.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report["reconciliation"], indent=2))
    print(f"dead-lettered {len(dlq)}, drain {drain_s:.0f}s, clean={result.clean} -> {path}")


if __name__ == "__main__":
    main()
