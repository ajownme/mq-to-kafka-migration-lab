"""Does a queued message survive an ActiveMQ restart? Sends 1,000 messages (+1 with a receipt) to
a probe queue nobody consumes, SIGKILLs and restarts the broker, and reads the queue depth before
and after over Jolokia. Run once without and once with --persistent (live stack up).

    python scripts/mq_persistence_probe.py
    python scripts/mq_persistence_probe.py --persistent
"""
import argparse
import base64
import json
import subprocess
import time
import urllib.request

import stomp

BROKER = "mq-to-kafka-migration-lab-activemq-1"


def depth(queue: str) -> float | None:
    url = ("http://localhost:8161/api/jolokia/read/org.apache.activemq:type=Broker,brokerName=localhost,"
           f"destinationType=Queue,destinationName={queue}/QueueSize")
    req = urllib.request.Request(url)
    req.add_header("Authorization", "Basic " + base64.b64encode(b"admin:admin").decode())
    req.add_header("Origin", "http://localhost")
    for _ in range(90):                      # the broker takes a few seconds to come back
        try:
            with urllib.request.urlopen(req, timeout=2) as r:
                return json.load(r).get("value")
        except Exception:  # noqa: BLE001
            time.sleep(1)
    return None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--persistent", action="store_true")
    args = ap.parse_args()
    queue = f"probe.{'persistent' if args.persistent else 'plain'}.{int(time.time())}"
    headers = {"persistent": "true"} if args.persistent else {}
    c = stomp.Connection([("localhost", 61613)])
    rx = stomp.listener.WaitingListener("done")
    c.set_listener("rx", rx)
    c.connect("admin", "admin", wait=True)
    for i in range(1000):
        c.send(destination=f"/queue/{queue}", body=str(i), headers=headers)
    c.send(destination=f"/queue/{queue}", body="last", headers=headers | {"receipt": "done"})
    rx.wait_on_receipt()
    c.disconnect()
    before = depth(queue)
    subprocess.run(["docker", "kill", BROKER], check=True, capture_output=True)
    subprocess.run(["docker", "start", BROKER], check=True, capture_output=True)
    print(f"persistent={args.persistent}: queued {before} before the restart, {depth(queue)} after")


if __name__ == "__main__":
    main()
