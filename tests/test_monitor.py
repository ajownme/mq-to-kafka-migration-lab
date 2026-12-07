from collections import deque

from migration_lab.services.monitor import summarize_locks, top_writer, writers


def row(pid, state, app="legacy.app", wait=None, query="", query_start=0, query_s=0.0,
        xact_s=0.0, state_s=0.0, blockers=()):
    return {"pid": pid, "application_name": app, "state": state, "wait_event_type": wait,
            "query": query, "query_start": query_start, "query_s": query_s, "xact_s": xact_s,
            "state_s": state_s, "blockers": list(blockers)}


def test_one_lock_wait_counted_once_at_its_longest():
    holder = row(7, "idle in transaction", app="injector.stale_lock", xact_s=100, state_s=99)
    s1 = [holder, row(9, "active", wait="Lock", query_start=1, query_s=2.0, blockers=[7])]
    holder2 = row(7, "idle in transaction", app="injector.stale_lock", xact_s=101, state_s=100)
    s2 = [holder2, row(9, "active", wait="Lock", query_start=1, query_s=3.0, blockers=[7])]
    out = summarize_locks([s1, s2])
    assert out == {"db_lock_wait_ms_p95": 3000.0, "db_blocking_session_age_s": 101.0,
                   "db_blocking_session_idle_s": 100.0}


def test_idle_holder_that_blocks_nobody_is_not_reported():
    quiet = [row(7, "idle in transaction", xact_s=500, state_s=500), row(9, "active")]
    assert summarize_locks([quiet]) == {"db_lock_wait_ms_p95": 0.0,
                                        "db_blocking_session_age_s": 0.0,
                                        "db_blocking_session_idle_s": 0.0}


def test_active_blocker_has_age_but_no_idle_time():
    s = [row(7, "active", query="UPDATE records ...", xact_s=40, state_s=40),
         row(9, "active", wait="Lock", query_s=1.5, blockers=[7])]
    out = summarize_locks([s])
    assert out["db_blocking_session_age_s"] == 40.0
    assert out["db_blocking_session_idle_s"] == 0.0


def test_writers_and_top_writer_window():
    rows = [row(1, "active", app="legacy.batch_job", query="  UPDATE records SET ..."),
            row(2, "active", app="legacy.app", query="SELECT 1"),
            row(3, "idle", app="legacy.app", query="UPDATE records ..."),
            row(4, "active", app="", query="delete from records")]
    assert writers(rows) == ["legacy.batch_job", "unknown"]
    seen = deque([(0.0, "legacy.batch_job")] * 5 + [(400.0, "legacy.app")])
    assert top_writer(seen, now=400.0, window_s=300) == "legacy.app"   # old samples age out
    assert top_writer(deque(), now=0.0) is None


def test_reconcile_counts_settled_divergence_and_same_version_conflicts():
    from migration_lab.services.monitor import reconcile
    legacy = [("a", 3, "legacy", 60), ("b", 5, "legacy", 60), ("c", 2, "legacy", 60),
              ("d", 4, "legacy", 5), ("e", 1, "legacy", 60)]
    modern = [("a", 3, "legacy", 60),          # in sync
              ("b", 5, "modern", 60),          # same version, different writer: conflict
              ("c", 1, "legacy", 60),          # modern behind and settled: diverged
              ("d", 3, "legacy", 60)]          # legacy changed 5 s ago: still in flight
    assert reconcile(legacy, modern) == (3, 1)  # e is missing on the modern side: diverged


def test_a_writer_blocked_on_a_lock_is_not_the_top_writer():
    """P4: live S04's batch job sat 22 min in an UPDATE behind the stale lock and was reported as
    top_writer while it wrote nothing."""
    rows = [row(1, "active", app="legacy.batch_job", wait="Lock", query="UPDATE records SET ..."),
            row(2, "active", app="legacy.app", query="UPDATE records SET ...")]
    assert writers(rows) == ["legacy.app"]
