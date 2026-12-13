# SkyPoints data platform

SkyPoints ingests daily airline loyalty member and redemption feeds, validates historical events and publishes current state. Members route to six physical country tables. Redemption activity remains queryable before the member arrives.

## Quick start

Use a source checkout on macOS or Linux with Python 3.12 and run from the repository root. The editable install uses the warehouse and dbt files alongside the Python package.

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[local,dev]'
umask 077
export DBT_SEND_ANONYMOUS_USAGE_STATS=false
python -m src.pipeline bootstrap
python -m src.pipeline run --input-dir data/fixtures
python -m src.pipeline demo
pytest -q
dbt test --project-dir dbt --profiles-dir dbt
```

The synthetic fixtures yield six canonical members, one per country target including unknown, and two redemption facts. Replay leaves those business results stable. Use `SKYPOINTS_DB` or put `--db PATH` before the subcommand to isolate a run. Each visible file in an intake directory must match a supported source name. Keep other assets outside it.

Durable RAW, staging and publication work resumes on the next run. A file that failed before RAW needs the original input again. The CLI exits nonzero if such a discovery remains actionable. Use `abandon-file --file-id ID --reason 'Withdrawal reference'` only after establishing that the source file was withdrawn. Keep workbooks, generated warehouses and audit logs under owner-only directories.

The demo creates a temporary database and prints the initial and final results. It moves one member from India to the USA, updates enrollment, preserves the accepted state through older and invalid events, completes a pending redemption, resolves an unmatched reference and verifies identical results on replay. The final state has seven members, three transactions, one quarantined event and zero country reconciliation errors.

To load the supplied workbooks locally, put them in the ignored `data/input/` directory and pass an explicit legacy event timestamp agreed for the load.

```sh
python -m src.pipeline run --input-dir data/input --legacy-event 2026-12-13T00:00:00+00:00
```

**Execution evidence.** DuckDB is the verified assessment backend. The supplied workbooks produced nine RAW events, eight valid members and one quarantined enrollment. Snowflake project parsing was checked offline. Native Snowflake execution, live S3 controls and production throughput remain unverified. See the [remediation report](docs/audit-remediation.md#latest-assessment-fixes) and [deployment guide](docs/deployment.md).

## Assessment deliverables

| Deliverable | Implementation |
| --- | --- |
| RAW, staging and six target tables | [Warehouse SQL](warehouse), [dbt models](dbt/models), [country publication](src/countries.py) |
| Age and 90-day staleness | [Member staging SQL](dbt/models/staging/stg_members.sql) |
| Latest-valid and atomic country moves | [Publication SQL](warehouse/prepare_publication.sql), [publisher](src/publication.py) |
| Flattened JSON and current-member join | [Redemption staging](dbt/models/staging/stg_redemptions.sql), [redemption DDL](warehouse/redemptions.sql) |
| Validation, quarantine and audit | [dbt models](dbt/models), [dbt tests](dbt/tests), [recovery tests](tests/test_recovery.py) |

Useful warehouse queries include `ops.file_metrics`, `ops.event_conflicts`, `ops.redemption_ownership_conflicts`, `ops.country_reconciliation`, `ops.duplicate_member_names`, the `stg.quarantine_*` views and `gold.redemption_with_current_member`. `python -m src.pipeline rebuild-ledger --feed members` rebuilds the signature ledger from archived staging. The same command accepts `redemptions`. Run under the publisher lock and retain archived staging.

The full dbt test run compares serving keys and source occurrences against accepted publication evidence. See the [local recovery procedure](docs/audit-remediation.md#recover-local-serving-state) if those checks fail or if upgrading a database created before the acceptance markers were added.

Read the [source contracts](docs/contracts.md), [architecture](docs/architecture.md), [decision log](docs/decisions.md) and [milestone evidence](docs/progress.md). Keep original inputs, credentials and generated private data outside Git.
