# Demo recording (B9): shot list

A 3-minute screen recording of one live fault, end to end. Everything shown is real output from
the commands below. Rehearse once: the first Grafana start takes minutes (database migrations).

## Before recording (not in the video)

```
docker compose --profile apps --profile observability up -d --wait
python -m migration_lab.injector clear
```

Open Grafana at http://localhost:3000, dashboard "MQ -> Kafka migration lab", time range
"Last 15 minutes". Wait until the "Is data flowing end to end?" row is flat, about 5 minutes after
start.

## Shots

| # | Time | Screen | Do | Say (one line) |
|---|---|---|---|---|
| 1 | 0:00-0:20 | README, architecture diagram | scroll | "A legacy MQ system and a modern Kafka one, synced both ways while traffic moves over." |
| 2 | 0:20-0:40 | Grafana, all rows | point at end-to-end lag, dead letters, conflicts | "One dashboard row per question on-call asks." |
| 3 | 0:40-0:55 | terminal | `python -m migration_lab.injector schema-drift` | "A producer starts shipping events the consumer was never told about (S06)." |
| 4 | 0:55-1:35 | Grafana "Is anything failing?" | wait for dead letters to climb (about 30-50 s) | "Nothing crashes. The events land in the dead-letter queue, classed `schema_validation`." |
| 5 | 1:35-2:05 | terminal | `pytest tests/test_contract.py -k s06 -v` | "The same change, proposed as a schema version, fails CI before it ships." |
| 6 | 2:05-2:20 | terminal | `python -m migration_lab.injector clear` | "Clear it; the dead letters stay parked for a decision, not replayed blindly." |
| 7 | 2:20-2:50 | `docs/RESULTS.md` crash-test table | scroll | "Under SIGKILLs: 0 lost, 0 applied twice, in both directions, three runs each." |
| 8 | 2:50-3:00 | README dataset section | scroll | "Every incident is recorded into a dataset the AI triage repo is scored on." |

## Optional second take: the stale lock (P5)

```
python scripts/reverse_crash_test.py --crashes 0 --duration 240 --hold-lock 90 --replay
```

Show the reverse-lane panels while the lock is held (throughput keeps going, `lock_timeout`
dead letters appear), then the final JSON with `lost: 0` after the replay. About 8 minutes, so
cut to the before and after.

## After

`docker compose --profile apps --profile observability down` (add `-v` to wipe the data).
Upload the video with the repo link in the description; link it at the top of the README.
