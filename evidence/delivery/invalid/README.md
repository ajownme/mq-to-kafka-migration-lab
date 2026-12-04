# Invalid runs

Kept for the record and not used for any result.

- `20261204T164847-idem-activemq+kafka-10crash.json`: Kafka was killed every ~55 s, faster than it
  recovers on this disk (47-66 s), so it was down for most of the run, and 74% of events were lost.
  Kafka's logs show it never reached "started" between kills. Fixed by making `delivery_test.py`
  wait until each broker serves again before continuing (docs/LESSONS.md section 5).
