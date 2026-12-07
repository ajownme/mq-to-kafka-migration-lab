"""mq-kafka-bridge, both lanes. Fixed capacity on purpose (compose sets cpu/mem).

Forward lane: ActiveMQ `legacy.events` -> Kafka `legacy.events.v1`. The MQ message is acked only
after Kafka confirmed the write (at-least-once).
Reverse lane (B3): Kafka `modern.events.v1` -> ActiveMQ `modern.events`, sent persistent. The Kafka
offset is committed only after the broker's receipt for the batch (at-least-once).
Echo guard on both lanes: each lane only carries events that originated on its own side."""
import json
import time
import traceback

import stomp
from confluent_kafka import Consumer, Producer

from ..telemetry.emitter import Telemetry
from .common import cpu_throttle_ratio, ensure_topics, env, mq_queue_size, p95

TOPIC = "legacy.events.v1"
REVERSE_TOPIC = "modern.events.v1"
REVERSE_QUEUE = "/queue/modern.events"
def queue_depth() -> float | None:
    return mq_queue_size("legacy.events")


class Bridge(stomp.ConnectionListener):
    def __init__(self, conn, producer, telemetry):
        self.conn, self.producer, self.tel = conn, producer, telemetry
        self.latencies: list[float] = []
        self.sent = self.dropped = 0
        self.failed = False
        self.receipts: set[str] = set()

    def on_receipt(self, frame):
        self.receipts.add(frame.headers["receipt-id"])

    def on_message(self, frame):
        try:
            self.forward(frame)
        except Exception:  # noqa: BLE001  escaping here kills stomp's receiver thread silently
            traceback.print_exc()
            self.failed = True

    def forward(self, frame):
        ev = json.loads(frame.body)
        if ev.get("origin") == "modern":          # echo guard
            self.dropped += 1
            self.conn.ack(frame.headers["message-id"], frame.headers["subscription"])
            return
        t0 = time.time()

        def done(err, _msg, ack=(frame.headers["message-id"], frame.headers["subscription"])):
            if err is None:
                self.latencies.append((time.time() - t0) * 1000)
                self.sent += 1
                self.conn.ack(*ack)
            else:
                print(f"delivery failed: {err}")
                self.failed = True

        self.producer.produce(TOPIC, key=ev["entity_id"], value=frame.body, callback=done)
        self.producer.poll(0)


class ReverseLane:
    """Kafka -> ActiveMQ. Sends a batch, asks for a receipt on its last frame (STOMP frames on one
    connection are processed in order), and commits the Kafka offsets only after that receipt."""

    def __init__(self, conn, consumer, bridge, receipt_timeout_s: float = 10.0):
        self.conn, self.consumer, self.bridge = conn, consumer, bridge
        self.timeout = receipt_timeout_s
        self.sent = self.dropped = self.n = 0

    def step(self, timeout: float = 0.05) -> int:
        msgs = [m for m in self.consumer.consume(100, timeout) if not m.error()]
        if not msgs:
            return 0
        out = []
        for m in msgs:
            if json.loads(m.value()).get("origin") != "modern":    # echo guard
                self.dropped += 1
            else:
                out.append(m)
        if out:
            self.n += 1
            rid = f"rev-{self.n}"
            for i, m in enumerate(out):
                headers = {"persistent": "true"} | ({"receipt": rid} if i == len(out) - 1 else {})
                self.conn.send(destination=REVERSE_QUEUE, body=m.value().decode(), headers=headers)
            deadline = time.time() + self.timeout
            while rid not in self.bridge.receipts:
                if time.time() > deadline:
                    raise SystemExit("bridge: no broker receipt for the reverse batch, exiting")
                time.sleep(0.01)
            self.bridge.receipts.discard(rid)
            self.sent += len(out)
        self.consumer.commit(asynchronous=False)
        return len(out)


def main() -> None:
    tel = Telemetry(env("TELEMETRY_PATH", "/telemetry/bridge.jsonl"), "bridge")
    ensure_topics(env("KAFKA_BOOTSTRAP"), TOPIC, REVERSE_TOPIC)
    # Idempotent producer: librdkafka's internal retries after a broker error cannot duplicate
    # or reorder messages within a partition.
    producer = Producer({"bootstrap.servers": env("KAFKA_BOOTSTRAP"), "enable.idempotence": True})
    conn = stomp.Connection([(env("MQ_HOST"), int(env("MQ_STOMP_PORT")))])
    bridge = Bridge(conn, producer, tel)
    conn.set_listener("bridge", bridge)
    conn.connect(env("MQ_USER"), env("MQ_PASS"), wait=True)
    conn.subscribe("/queue/legacy.events", id="1", ack="client-individual",
                   headers={"activemq.prefetchSize": "200"})
    reverse = ReverseLane(conn, Consumer({"bootstrap.servers": env("KAFKA_BOOTSTRAP"),
                                          "group.id": "bridge-reverse", "auto.offset.reset": "earliest",
                                          "enable.auto.commit": False}), bridge)
    reverse.consumer.subscribe([REVERSE_TOPIC])
    while True:
        # Exit rather than idle as a zombie: the restart policy reconnects, and ActiveMQ
        # redelivers the unacked messages (at-least-once; the modern consumer is idempotent).
        if bridge.failed or not conn.is_connected():
            raise SystemExit("bridge: forwarding failed or STOMP disconnected, exiting")
        started, sent0 = time.time(), bridge.sent
        while time.time() < started + 10:   # serve delivery callbacks promptly, otherwise the
            producer.poll(0.05)             # send latency includes the idle gap until the next message
            reverse.step(0.05)
        tel.emit(queue_depth=queue_depth(), bridge_cpu_throttle_ratio=cpu_throttle_ratio(),
                 bridge_send_latency_ms_p95=p95(bridge.latencies),
                 bridge_throughput_eps=(bridge.sent - sent0) / (time.time() - started))
        bridge.latencies.clear()


if __name__ == "__main__":
    main()
