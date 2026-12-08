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
12. **Transactional outbox on the modern side.** The modern app writes the record and its event in
    one transaction, and a relay publishes the event. Writing to the DB and Kafka separately could
    leave a change without its event, or an event for a change that rolled back.
13. **Write conflicts are escalated, not auto-resolved.** When both systems write the same version
    of a record, "last writer wins" would silently throw one business change away. Which system
    owns which field is a policy decision, so the pipeline detects and reports conflicts (S09)
    instead of guessing.
14. **Reconciliation as a monitor signal.** Comparing both databases is the only check that sees
    a silent divergence (S09: no errors, no dead letters). It runs in the read-only monitor and
    counts only records that have settled for 30 s, so normal lag is not reported as divergence.
15. **Schema registry as files, FULL_TRANSITIVE, consumer-driven readers.** A file registry, reviewed in pull requests and checked in CI, gives the guarantees that matter here: published versions are immutable, every version is readable in both directions, and each consumer's declared needs are checked. It does this without another container on an 8 GB laptop. FULL rather than BACKWARD, because in a migration the producer often deploys first (S06). Known incompatibilities are waived in the registry with a reason, never silently allowed (S07).
16. **Inbox plus optimistic concurrency on the reverse lane (B13).** A version guard alone (`apply if newer`) cannot tell a redelivery from a write made on a stale copy: both arrive older than the row. So the second was dropped as if it were the first, a silent lost update. legacy-sync now dedupes by `event_id` in an inbox table, written in the same transaction as the effect. Each modern event carries the `base_version` it was written against and applies only if legacy is still there; anything else is parked as a write conflict. Preventing stale writes in the modern app would need to know about inbound changes that have not arrived yet, which it cannot; detecting them precisely and parking them is what the pipeline can guarantee. Ownership policy stays the real fix.
17. **A stale lock parks the event; it does not stall the lane (P5).** legacy-sync used to wait on a locked legacy row forever, so one idle session holding a lock stopped every modern -> legacy event (S04). Now each transaction has a 200 ms `lock_timeout`; after one retry the event is parked in the reverse DLQ as `lock_timeout`, recorded in the inbox, and the lane moves on. A per-record retry queue would keep that record's later events in order without parking them, but it is state legacy-sync would have to make durable and crash-safe. Parking accepts a cost instead: later events for the same record fail their `base_version` check and are parked as conflicts. An operator replays them in order (`migration-lab replay-reverse-dlq`), and only an event whose first outcome was `lock_timeout` or `conflict` gets a second pass, so the chain applies and a real conflict is parked again. The replay is bounded to events parked before it started (and with `--since`, after the incident began), because a re-parked real conflict would otherwise be picked up again forever. A selector in ActiveMQ Classic only sees the messages a queue has paged in (200 by default): with older parked events at the head, the replay moved nothing. Dead-letter queues now page in up to 100k messages (`infra/activemq/activemq.xml`). 200 ms is long enough for normal row contention to clear and short enough that a held lock costs little throughput.
