from migration_lab.delivery import reconcile

PUB = [("k1", 1, "a"), ("k1", 2, "b"), ("k2", 1, "c"), ("k1", 3, "d")]


def test_clean_run():
    r = reconcile(PUB, PUB, {"k1": (3, 3), "k2": (1, 1)})
    assert r.clean and r.kafka_duplicates == 0 and r.applies_expected == 4


def test_redelivered_duplicates_are_absorbed_by_the_version_guard():
    topic = PUB + [("k1", 2, "b"), ("k1", 3, "d")]          # bridge crash: unacked resent
    r = reconcile(PUB, topic, {"k1": (3, 3), "k2": (1, 1)})
    assert r.clean and r.kafka_duplicates == 2 and r.stale_copies == 1


def test_naive_consumer_double_applies_duplicates():
    topic = PUB + [("k1", 3, "d")]
    r = reconcile(PUB, topic, {"k1": (3, 3), "k2": (1, 1)}, idempotent=False)
    assert r.applies_expected == 5 and r.missing_applies == 1   # db shows the dup was not applied
    r = reconcile(PUB, topic, {"k1": (3, 4), "k2": (1, 1)}, idempotent=False)
    assert r.clean


def test_loss_and_out_of_order_are_reported():
    topic = [("k1", 2, "b"), ("k1", 1, "a"), ("k1", 3, "d")]   # k2 never reached Kafka
    r = reconcile(PUB, topic, {"k1": (3, 2)})
    assert r.lost_before_kafka == 1 and r.out_of_order_first_arrivals == 1
    assert r.keys_missing_in_db == 1 and not r.clean


def test_consumer_side_loss_and_stale_final_state():
    r = reconcile(PUB, PUB, {"k1": (2, 2), "k2": (1, 1)})
    assert r.missing_applies == 1 and r.keys_final_version_wrong == 1


def test_other_producers_events_are_ignored():
    r = reconcile(PUB, PUB + [("rec-1", 9, "zz")], {"k1": (3, 3), "k2": (1, 1)})
    assert r.clean and r.kafka_copies == 4


def test_reverse_reconciliation_counts_lost_parked_and_duplicates():
    from migration_lab.delivery import reconcile_reverse
    r = reconcile_reverse(["a", "b", "b", "c", "d"], {"a": "applied", "b": "conflict", "c": "applied"},
                          dlq_growth=1, outbox_left=0)
    assert (r.kafka_events, r.kafka_duplicates, r.processed, r.lost) == (4, 1, 3, 1)
    assert r.outcomes == {"applied": 2, "conflict": 1} and r.dlq_short == 0 and not r.clean
    ok = reconcile_reverse(["a", "b"], {"a": "applied", "b": "conflict"}, dlq_growth=2, outbox_left=0)
    assert ok.clean
    assert not reconcile_reverse(["a"], {"a": "conflict"}, dlq_growth=0, outbox_left=0).clean
    assert not reconcile_reverse(["a"], {"a": "applied"}, dlq_growth=0, outbox_left=3).clean
