# Publishing checklist

This is a practical checklist, not legal advice. When in doubt, ask a lawyer or get written approval.

## Employer / IP
- [ ] Read your employment/contractor agreement for IP assignment, moonlighting, exclusivity, and confidentiality clauses.
- [ ] If anything is ambiguous, get **written** approval before publishing.
- [ ] Nothing in the repo comes from work: no code, configs, schemas, topic or queue names, incident details, screenshots, metrics, or internal names. Everything here was written from scratch from general knowledge.
- [ ] Built on personal time and personal accounts/hardware.
- [ ] Any claim about results (e.g. "agent scored X") is labeled **synthetic** and reproducible from a command in the repo. Do not present synthetic numbers as production numbers.

## Naming and trademarks
- [x] The bridge is `mq-kafka-bridge` (not a cloud vendor's product name).
- [ ] Project and package names do not use third-party trademarks. Mentioning Kafka, ActiveMQ, Debezium, PostgreSQL descriptively is normal; check each project's trademark policy and avoid implying endorsement.

## Repo hygiene
- [x] Run a secrets scan; `.env` is ignored, `.env.example` has no real keys.
- [x] Remove `# UNVERIFIED` markers only for things that have actually been run (none left in `src/` or `docs/`, 2026-12-09).
- [x] `README.md` status table matches reality.
- [x] Pick a license (MIT or Apache-2.0 are common) and add `LICENSE`.
- [x] CI is green on GitHub.
- [x] Fresh-clone test (2026-12-09, Windows, no make): `git clone`, `pip install -e ".[dev,services]"`, `pytest -q` (73 passed), `migration-lab contract-check`, `migration-lab gen-snapshots`. Install time was not measured. With `.[dev]` alone, `tests/test_contract.py` fails to import (`psycopg`): use the documented install.
