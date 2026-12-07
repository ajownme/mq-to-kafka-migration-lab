# Data contract: incident dataset v1

This lab is an **incident data source**. It runs a legacy MQ + modern Kafka pipeline, injects
faults, records the telemetry, and publishes the result as a versioned dataset. Consumers such as
triage agents and eval harnesses depend on this contract, not on this repo's code.

Published as GitHub release assets (tag `data-v<N>`), built by `python scripts/package_data.py`:

| file | content |
|---|---|
| `incident-scenarios.yaml` | taxonomy, scenarios, ground truth, scoring weights (`schema_version: 2`) |
| `snapshots/<id>.json` | synthetic snapshots, deterministic (`gen-snapshots`), one per scenario variant |
| `snapshots-live/<id>.json` | snapshots recorded from the live Docker stack, plus `RECORDING.log` |
| `MANIFEST.json` | contract version, source commit, SHA-256 of every file |

## Snapshot (`<id>.json`)

```json
{
  "scenario_id": "S05-A",
  "samples": [{"t_s": 0, "consumer_group_lag": 4.0, "dlq_depth": 0.0, "...": 0.0}, "..."],
  "facts": {"dlq_error_class": "connection_refused", "consumer_idempotent": true},
  "meta": {"synthetic": true, "seed": 5}
}
```

- `samples`: time series in ascending `t_s` (seconds from the start of the window). A sample
  usually comes every 10 s. Keys other than `t_s` are signal names from
  `taxonomy.telemetry_signals`. A signal may be missing from a sample, so consumers must tolerate
  gaps.
- `facts`: static key/values from `taxonomy.fact_keys`, as of the **end** of the window.
- `meta`: provenance. Live snapshots carry `live: true`, `t0` (unix time of `t_s = 0`) and
  `recorded_at`. They also carry `fact_history` (`[{"t_s", "facts"}]`, facts as emitted over
  time) and `fact_overrides` (facts set by the scenario rather than observed).

**Point-in-time rule.** To evaluate at time `t`, a consumer must use only samples with
`t_s <= t`, and the facts from `fact_history` entries with `t_s <= t`, merged with
`fact_overrides`. Facts in the top-level `facts` field are end-of-window and would leak the future.
The reference implementation is `Snapshot.upto()` in `src/migration_lab/telemetry/schema.py`.

## Scenario file

Per scenario (or per variant, which inherits the scenario's fields):

| field | meaning |
|---|---|
| `id` | `S01`, or `S05-A` for a variant |
| `capture.snapshot` | snapshot file name (`{variant}` replaced by the variant letter) |
| `evaluate_at_t_s` / `sweep` | when to evaluate; `sweep` means evaluate at every cutoff (early warning) |
| `ground_truth.root_cause`, `root_cause_location` | the labeled answer |
| `ground_truth.required_signals` | evidence. An entry is a signal name, or a list of alternatives where any one satisfies it |
| `ground_truth.lead_requires_any` | (optional) signals that must have left their baseline for an early-warning flag to count |
| `ground_truth.must_rule_out` | causes a good diagnosis excludes |
| `ground_truth.expected_action_class`, `acceptable_action_tags`, `forbidden_action_tags` | the right response, and the unsafe ones |
| `autonomy` | (optional) whether an action may be automated, and under which guards |

Every value the ground truth uses comes from the `taxonomy` block. `tests/test_scenarios.py`
enforces that.

## Versioning

- **Contract version** (`MANIFEST.json: contract_version`, currently `1`): bumped when a field is
  removed, renamed, or changes meaning. Adding a signal, fact, scenario or optional field is not a
  bump.
- **Dataset release** (`data-v1`, `data-v1.1`, ...): any change to the data. Ground-truth changes
  are listed with their reasons in the release notes. Ground truth that changed after live scores
  were seen is also logged with the before numbers. See the AI repo's results page.

## Release history

| Release | Changes |
|---|---|
| `data-v1` (2026-12-04) | S01-S06, S08, S10: 11 synthetic + 10 live snapshots |
| `data-v1.1` (2026-12-07) | **Adds** S07 (reverse-lane business-rule rejection) and S09 (write conflict), synthetic + live; new taxonomy values (2 root causes, 5 signals, 2 facts, 2 acceptable tags, 1 unsafe tag). Every `data-v1` snapshot is unchanged byte for byte, and the scenario file only gains entries (existing scenarios and taxonomy values unchanged), so `contract_version` stays 1 |

## Known limits

- One live recording per scenario, from one machine (Docker Desktop on WSL 2, slow HDD).
- S07 and S09 were recorded with the reverse lane running and the batch consumer (P1d); the
  `data-v1` live recordings predate both.
- S06-B has no live recording (no live fault produces a `deserialization` dead letter).
- Facts are emitted every 10 s, so a fact can lag its cause by up to one interval.
- **`top_writer` in live S04 (`data-v1`, `data-v1.1`) is misattributed from t=670 s.** It reads
  `legacy.batch_job`, but the batch job was blocked behind the stale lock and wrote nothing. Until
  2026-12-08 the monitor counted a session waiting on a lock inside an UPDATE as writing (P4, fixed
  in the monitor; RESULTS section 1). The recorded value stays as recorded; the next release will
  carry the corrected fact.
- `e2e_lag_s_p95` (P3) is not in any recording up to `data-v1.1`.
