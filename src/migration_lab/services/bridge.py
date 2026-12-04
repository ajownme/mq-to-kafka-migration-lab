"""mq-kafka-bridge: ActiveMQ (STOMP) -> Kafka. Fixed capacity on purpose (compose sets cpu/mem).
v0 = legacy->modern lane only. The modern->legacy lane is backlog item B3.
Echo guard: events whose origin is "modern" are dropped (UNVERIFIED: no modern-origin events yet)."""
import base64
import json
import time
import traceback
import urllib.request

import stomp
from confluent_kafka import Producer

from ..telemetry.emitter import Telemetry
from .common import cpu_throttle_ratio, ensure_topics, env, p95

TOPIC = "legacy.events.v1"
JOLOKIA = ("http://{host}:8161/api/jolokia/read/org.apache.activemq:type=Broker,brokerName=localhost,"
           "destinationType=Queue,destinationName=legacy.events/QueueSize")


def queue_depth() -> float | None:
    req = urllib.request.Request(JOLOKIA.format(host=env("MQ_HOST")))
    req.add_header("Authorization", "Basic " + base64.b64encode(
        f"{env('MQ_USER')}:{env('MQ_PASS')}".encode()).decode())
    req.add_header("Origin", "http://localhost")
    try:
        with urllib.request.urlopen(req, timeout=2) as r:
            return float(json.load(r)["value"])
    except Exception:  # noqa: BLE001  metrics probe must never crash the bridge
        return None


class Bridge(stomp.ConnectionListener):
    def __init__(self, conn, producer, telemetry):
        self.conn, self.producer, self.tel = conn, producer, telemetry
        self.latencies: list[float] = []
        self.sent = self.dropped = 0
        self.failed = False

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


def main() -> None:
    tel = Telemetry(env("TELEMETRY_PATH", "/telemetry/bridge.jsonl"), "bridge")
    ensure_topics(env("KAFKA_BOOTSTRAP"), TOPIC)
    # Idempotent producer: librdkafka's internal retries after a broker error cannot duplicate
    # or reorder messages within a partition.
    producer = Producer({"bootstrap.servers": env("KAFKA_BOOTSTRAP"), "enable.idempotence": True})
    conn = stomp.Connection([(env("MQ_HOST"), int(env("MQ_STOMP_PORT")))])
    bridge = Bridge(conn, producer, tel)
    conn.set_listener("bridge", bridge)
    conn.connect(env("MQ_USER"), env("MQ_PASS"), wait=True)
    conn.subscribe("/queue/legacy.events", id="1", ack="client-individual",
                   headers={"activemq.prefetchSize": "200"})
    while True:
        # Exit rather than idle as a zombie: the restart policy reconnects, and ActiveMQ
        # redelivers the unacked messages (at-least-once; the modern consumer is idempotent).
        if bridge.failed or not conn.is_connected():
            raise SystemExit("bridge: forwarding failed or STOMP disconnected, exiting")
        started, sent0 = time.time(), bridge.sent
        while time.time() < started + 10:   # serve delivery callbacks promptly, otherwise the
            producer.poll(0.1)              # send latency includes the idle gap until the next message
        tel.emit(queue_depth=queue_depth(), bridge_cpu_throttle_ratio=cpu_throttle_ratio(),
                 bridge_send_latency_ms_p95=p95(bridge.latencies),
                 bridge_throughput_eps=(bridge.sent - sent0) / (time.time() - started))
        bridge.latencies.clear()


if __name__ == "__main__":
    main()
