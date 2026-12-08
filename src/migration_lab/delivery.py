"""Reconciliation for the delivery-guarantees test (P1). Pure functions, no I/O.

Three views of the same events are compared:
- published: what ActiveMQ confirmed receiving from the test producer, per key, in send order;
- topic: what reached Kafka (`legacy.events.v1`), in offset order, duplicates included;
- db: the modern database's final `version` and `apply_count` per key.

`apply_count` only grows when an upsert actually changes the row, so it counts real applies.
"""
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass

Event = tuple[str, int, str]   # (entity_id, version, event_id)


@dataclass
class Reconciliation:
    published: int                  # events sent
    keys: int
    lost_before_kafka: int          # confirmed by the broker, never reached Kafka
    kafka_copies: int               # messages in Kafka for these keys, duplicates included
    kafka_duplicates: int           # extra copies of an event already in Kafka (at-least-once)
    out_of_order_first_arrivals: int   # an event's first copy arrived after a newer version
    stale_copies: int               # copies older than a version already in Kafka (guard must drop)
    keys_missing_in_db: int
    keys_final_version_wrong: int   # db version != last published version
    applies_expected: int           # applies a correct consumer makes, replaying the Kafka order
    applies_actual: int             # sum of apply_count
    missing_applies: int            # expected but not applied (consumer-side loss)
    extra_applies: int              # applied more than once (double-apply)

    def as_dict(self) -> dict:
        return asdict(self)

    @property
    def clean(self) -> bool:
        return (self.lost_before_kafka == 0 and self.keys_missing_in_db == 0
                and self.keys_final_version_wrong == 0 and self.missing_applies == 0
                and self.extra_applies == 0)


def reconcile(published: list[Event], topic: list[Event],
              db: dict[str, tuple[int, int]], idempotent: bool = True) -> Reconciliation:
    pub_ids = {e[2] for e in published}
    last_version: dict[str, int] = {}
    for key, version, _ in published:
        last_version[key] = max(version, last_version.get(key, 0))

    topic = [e for e in topic if e[2] in pub_ids]   # ignore other producers' events
    copies = Counter(e[2] for e in topic)
    seen: set[str] = set()
    max_first: dict[str, int] = {}
    max_any: dict[str, int] = {}
    out_of_order = stale = 0
    expected: dict[str, int] = defaultdict(int)
    for key, version, event_id in topic:
        if event_id not in seen:
            seen.add(event_id)
            if version < max_first.get(key, 0):
                out_of_order += 1
            max_first[key] = max(version, max_first.get(key, 0))
        if version <= max_any.get(key, 0):
            stale += version < max_any[key]
            if not idempotent:
                expected[key] += 1      # a naive upsert applies every copy it reads
            continue
        max_any[key] = version
        expected[key] += 1

    missing = extra = wrong = absent = 0
    for key, want in last_version.items():
        if key not in db:
            absent += 1
            missing += expected[key]
            continue
        version, applies = db[key]
        wrong += version != want
        missing += max(0, expected[key] - applies)
        extra += max(0, applies - expected[key])
    return Reconciliation(
        published=len(published), keys=len(last_version),
        lost_before_kafka=len(pub_ids - set(copies)), kafka_copies=len(topic),
        kafka_duplicates=sum(n - 1 for n in copies.values()),
        out_of_order_first_arrivals=out_of_order, stale_copies=stale,
        keys_missing_in_db=absent, keys_final_version_wrong=wrong,
        applies_expected=sum(expected[k] for k in last_version),
        applies_actual=sum(db[k][1] for k in last_version if k in db),
        missing_applies=missing, extra_applies=extra)


# ---- reverse lane (B13) ------------------------------------------------------------------------
@dataclass
class ReverseReconciliation:
    """Every modern event in Kafka against legacy-sync's inbox, after a crash test of the lane.

    The inbox holds one row per processed event_id with its first outcome (applied, conflict,
    missing, stale, ...), written in the same transaction as the effect. An event in Kafka with no
    inbox row never reached the legacy side: lost in the bridge's reverse lane, ActiveMQ, or
    legacy-sync. Conflicts and lock timeouts (P5) are parked in the reverse DLQ before their
    transaction commits, so the DLQ must have grown by at least their number (more if a crash
    duplicated one)."""
    kafka_events: int               # distinct modern events published in the test window
    kafka_duplicates: int           # extra copies in Kafka (relay re-published after a crash)
    processed: int                  # distinct events with an inbox row
    lost: int                       # in Kafka, never processed by legacy-sync
    outcomes: dict                  # inbox outcome -> count
    dlq_growth: int                 # reverse DLQ depth after - before
    dlq_short: int                  # parked outcomes (conflict, lock_timeout) the DLQ growth does not cover
    outbox_left: int                # committed modern writes still unpublished after the drain

    @property
    def clean(self) -> bool:
        return self.lost == 0 and self.dlq_short == 0 and self.outbox_left == 0

    def to_dict(self) -> dict:
        return asdict(self) | {"clean": self.clean}


def reconcile_reverse(kafka_ids: list[str], inbox: dict[str, str], dlq_growth: int,
                      outbox_left: int) -> ReverseReconciliation:
    distinct = set(kafka_ids)
    outcomes = Counter(inbox[i] for i in distinct if i in inbox)
    parked = outcomes.get("conflict", 0) + outcomes.get("lock_timeout", 0)   # both go to the DLQ
    return ReverseReconciliation(len(distinct), len(kafka_ids) - len(distinct),
                                 sum(i in inbox for i in distinct),
                                 sum(i not in inbox for i in distinct), dict(sorted(outcomes.items())),
                                 dlq_growth, max(0, parked - dlq_growth), outbox_left)
