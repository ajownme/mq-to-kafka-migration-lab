# Event contract (P2)

**What it answers:** can a producer change an event in a way that breaks a consumer, and would
anyone find out before production?

Before P2, the only contract was a hard-coded `schema_version == 1` in the modern consumer. S06,
a producer shipping `schema_version` 2, was found by the consumer at runtime, as dead letters. Now
the events have registered schemas, and CI checks every change against them.

Files:
- [`src/migration_lab/schemas/registry.yaml`](../src/migration_lab/schemas/registry.yaml): subjects, versions, readers and waivers.
- [`src/migration_lab/contract.py`](../src/migration_lab/contract.py): the checker and the runtime validators.
- `tests/test_contract.py`: the tests.

## The registry

The registry is a file reviewed in pull requests, not a service. It works like a schema registry
(Confluent or Apicurio style) with no extra container.

| Subject | Producer | Channels | Compatibility | Readers |
|---|---|---|---|---|
| `legacy.record_updated` | legacy-app | ActiveMQ `/queue/legacy.events` -> Kafka `legacy.events.v1` | FULL_TRANSITIVE | modern-service |
| `modern.record_updated` | modern-app (outbox) | Kafka `modern.events.v1` -> ActiveMQ `/queue/modern.events` | FULL_TRANSITIVE | legacy-sync |

**First evolution through the process: `modern.record_updated` v2 (B13).** It adds an optional
`base_version` for optimistic concurrency. It was registered as v2 with its own pinned hash; v1
stays untouched, and the check passes because an optional field is FULL-compatible. The payload's
`schema_version` stays 1. The registry version counts revisions; the payload's `schema_version` is
the major version, and changes only with a breaking change, which would also need a new subject and
topic. S06 is what happens when a producer bumps it anyway.

- **Versions are the producer's schemas (JSON Schema 2020-12).** A published version is
  immutable. Its sha256 is pinned in the registry, so editing it fails CI; a change means adding
  the next version.
- **Compatibility is FULL_TRANSITIVE.** During a migration, producers and consumers deploy
  independently, and S06 is exactly a producer that shipped ahead of its consumer. A new version
  must be readable by consumers of every older version (FORWARD), and the reverse (BACKWARD).
- **Readers are consumer-driven contracts.** Each consumer declares what it accepts. CI checks
  that each reader can read everything the latest producer version allows.

## What `migration-lab contract-check` catches

`tests/test_contract.py` exercises every row, each against a scratch copy of the registry:

| Change | Result |
|---|---|
| S06 registered as v2 (`schema_version` const 2) | **fails**: FORWARD (old consumers reject it), BACKWARD, and modern-service cannot read v2 |
| Add an optional field | passes |
| Add a required field | **fails** BACKWARD: the new version cannot read old events |
| Make a required field optional (`entity_id`) | **fails** FORWARD, and modern-service cannot read v2 |
| Edit the published v1 file | **fails**: published schema changed |
| A waiver for a problem that no longer exists | **fails**: stale waiver |

And on the current registry:

```
$ migration-lab contract-check
ok      legacy.record_updated: 1 version(s), FULL_TRANSITIVE
ok      legacy.record_updated -> modern-service: reads v1
ok      modern.record_updated: 2 version(s), FULL_TRANSITIVE
WAIVED  modern.record_updated -> legacy-sync: payload.status: writer allows ['archived'], reader does not  [waived: S07. ...]

0 error(s), 1 waived
```

**The check finds S07's root cause without running anything.**
- The modern schema allows `status: archived`.
- legacy-sync's reader schema mirrors the legacy CHECK constraint, which allows only
  `active` and `closed`.

S07, a reverse-lane incident that took a live recording to observe, shows up here as a static
incompatibility. It is waived in the registry with a reason, because it is the fault S07 exists to
record. A real migration would close it before go-live, by changing the rule or mapping the value
in the reverse lane.

## At runtime

- **modern-service** validates every bridge event against its registered reader schema. That
  replaces the old `schema_version` comparison, and the reader is compiled once and cached.
  Anything outside the schema is dead-lettered with error class `schema_validation`. That covers
  S06's version 2, and also a missing field or a string where a number belongs; a missing field
  used to fail as a bare `KeyError`.
  - Verified on the live stack on 2026-12-07: after the injector's `schema-drift`, 70 events were
    dead-lettered within 50 s, with `dlq_error_class: schema_validation`. That is the signal the
    recorded S06 has, so the dataset stays valid.
  - Cost: 48.6 µs per event to parse and validate, against 4.7 µs for `json.loads` alone, measured
    on the dev laptop. At the measured catch-up peak of 1,740 events/s that is about 8% of one
    core. modern-service has no CPU cap.
- **legacy-sync does not validate against its reader schema at runtime, on purpose.** Doing so
  would dead-letter S07's events as `schema_validation` instead of `business_rule`, the class the
  legacy DB's constraint gives them. That would change the recorded incident. The reader schema is
  enforced in CI only.
- **Producers are checked in tests, not at runtime.** Every producer's events validate against
  their subject, including all modern statuses. S06's drifted event fails the producer contract,
  so a test, not a consumer, is the first to see it.

## Not built

- **The bridge does not validate.** It forwards bytes in both directions. Validating at the
  bridge would stop bad events before Kafka (quarantine at the edge), but it would also change
  where S06 shows up, and the bridge is CPU-capped at 0.15 core.
- **No Avro or Protobuf, no wire-format schema IDs.** Events are JSON and carry
  `schema_version`. Moving to a registry with schema IDs in the message header is the production
  step.
- **CDC events (`cdc.public.records`) are not registered.** Their shape belongs to Debezium and
  the legacy table. A table migration is checked by the consumer's parse tests, not by this
  registry.
