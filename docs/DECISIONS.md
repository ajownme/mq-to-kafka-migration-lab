# Decisions

1. **Synthetic, not a copy of anything real.** Safe to publish, and it lets the failure modes be
   designed and labeled.
2. **Fixed capacity, no autoscaling.** Hard CPU and memory limits make load cause realistic breakage
   instead of the platform quietly absorbing it.
3. **Calibrate faults on the real stack; don't assume them.** S03 did not reproduce at 1.0 CPU, so
   the bridge limit was measured down to 0.15 CPU. The synthetic models were later corrected to
   match the live recordings.
4. **`event_id` + `origin` on every event from day one.** This enables echo-loop prevention,
   idempotent upserts, per-event reconciliation (`scripts/delivery_test.py`) and (planned)
   write-conflict detection.
10. **At-least-once transport, idempotence at the sink.** The bridge acks only after Kafka confirms
    the write, and the consumer auto-commits, so both resend after a crash. Instead of transactions
    end to end, the modern DB drops any version it has already passed. Measured: 0 double applies
    with the guard, 110 without, over the same 20 crashes.
11. **Persistent messages on the legacy queue.** This costs disk writes on every send, and on this
    HDD receipts lagged far behind. Without it, a broker restart dropped every queued event: 47%
    of the test load when a Kafka outage had built a backlog.
5. **Dead letters carry their failure class.** Whether a replay is safe depends on why an event
   failed (transient vs schema) and on whether the consumer is idempotent, not on how many there are.
6. **Read-only monitoring.** The monitor reads statistics views and JMX; it holds no write path to
   any system.
7. **Heavier legacy->modern lane than the reverse.** Matches how strangler migrations actually evolve.
8. **Incidents published behind a data contract.** Consumers (the AI triage repo) depend on a
   versioned, checksummed dataset, not on this code. A ground-truth change is a new release with
   notes.
9. **Machine-checkable ground truth.** Every incident is labeled with taxonomy values (cause,
   evidence signals, safe and unsafe actions), so anything that consumes it can be scored
   automatically.
