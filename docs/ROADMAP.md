# Roadmap

Budget: 6-8 hrs/week. Target: public release around **February 2027**, well before interview prep
starts. Dates are approximate (week 1 = week of 2 Nov 2026). Holidays will slip things; week 13 is buffer.

| Week | Phase | Output |
|---|---|---|
| 1-2 | Foundation | B1: stack runs end to end, telemetry JSONL flowing, CDC registered |
| 3-4 | Live faults | injector drives S01-S05 on the real stack; record real snapshots; compare with synthetic |
| 5-6 | Triage agent | B2: LLM agent measured (k runs), prompt iterations, tracing + cost per diagnosis |
| 7 | Reverse lane + scenarios | B3, B4: S06-S10 |
| 8 | Eval hardening | B6: noise sweeps, held-out set, result report |
| 9 | Feedback loop | B7: labels table, metrics |
| 10 | Graduated autonomy | B8: sandboxed dead-letter replay behind guards, promote/demote demo |
| 11 | Documentation | demo recording, architecture write-up, results with honest caveats |
| 12 | Release | `docs/PUBLISHING-CHECKLIST.md` fully ticked; make public |
| 13 | Buffer | slip absorber |

Rule: ship something runnable every week. If a week slips, cut scope (S10, noise sweeps) before
cutting the writeup, because the writeup is what a reviewer actually reads.
