# Implementation progress

## M1 · Setup and contracts

- Read the implementation plan and all 18 PDF pages with pdfplumber. Verified three XLSX archives and profiled nine rows with openpyxl 3.1.5.
- Initialized Git on main using the existing author. The sandbox required approval to write Git metadata.
- Snowflake profiles require interactive OAuth. DuckDB is the local execution backend under the documented fallback.
- Next checkpoint adds adapters, file audit and replay-safe RAW.
- `python -m pytest -q` passed 2 contract tests. Ruff, pip check, ignore checks and diff whitespace checks passed.

## M2 · RAW ingestion

- Prior checkpoint: `9a30270`. Adapters retain original text or serialized workbook cells and apply header-driven mapping and source date normalization.
- Adapter tests initially failed collection before implementation. Final pytest passed 7 tests, Ruff passed. The three supplied workbooks loaded twice in a temporary DuckDB database and retained 9 rows (3 per source), with the impossible AUS date traceable.
- File identity includes source, feed, business date, event time and SHA-256. RAW and its durable audit checkpoint commit together. The local writer uses a process-level file lock.
- Next checkpoint applies dbt validations and derived attributes. Native cloud bulk loading follows the Snowflake deployment scripts.

## M3 · dbt member staging

- Prior checkpoint: `115c530`. Added incremental dbt staging, country seed, structured reasons, business hashes and quarantine with RAW lineage.
- The first dbt build caught a DuckDB array-function difference. The dialect macro corrected it. Pytest passed 17 cases and Ruff passed. dbt completed all 9 operations against the actual workbooks and produced 8 valid rows and 1 INVALID_ENROLLMENT quarantine.
- Birthday and 89/90/91-day decisions are tested, including February 29. Rebuilding a pending file before the audit advances preserves unique occurrences.
- Next checkpoint publishes latest valid members, then adds atomic physical targets.

## M4a · Canonical member upserts

- Prior checkpoint: `d898c16`. Set-based publication compares event time, advances unchanged watermarks, skips invalid candidates and detects conflicts against durable staged history.
- Pytest passed 20 cases, including same-time conflicts across batches and newer authoritative corrections. Ruff and diff checks passed.
- Next checkpoint adds physical targets and verifies atomic migration.

## M4b · Atomic physical routing

- Prior checkpoint: `0df6903`. Added six physical targets and exact affected-key reconciliation. Canonical updates, old-target deletions, destination writes, conflicts and the publication marker use one transaction.
- Pytest passed 22 cases. The injected failure after deletion restored the canonical row, old target and STAGED checkpoint. Retry selected USA over the intermediate AUS event and matched every canonical column. Unknown routing passed. Ruff and diff checks passed.
- Next checkpoint validates and publishes redemption documents and transactions.

## M5 · Redemption processing and local orchestration

- Prior checkpoint: `694085d`. Added JSON/NDJSON document and transaction grains, array indices, parent and transaction quarantine, incremental facts and a current-member left join.
- Pytest passed 24 cases and Ruff passed. A synthetic CLI run executed 14 dbt operations and completed both feeds. Tests verified two sample facts, duplicate collapse, stale-status replay protection, rejected miles/parents, a changing-owner conflict and late member resolution.
- Miles accept nonnegative JSON integer tokens up to signed 64-bit range. Registration, staging, publication and completion are resumable via the local pipeline.
- Next checkpoint expands recovery coverage and publishes per-file reconciliation metrics.

## M6a · Recovery regression tests

- Prior checkpoint: `7520623`. Three new recovery tests passed. Failure after RAW resumes without requiring the original input. Failure after publication retains GOLD unchanged on retry. Same content on distinct dates and same-name correction preserve independent file identities.
- Next checkpoint verifies count reconciliation and protects checksum lineage against input changes during a local load.

## M6b · RAW integrity fixes

- Prior checkpoint: `82dc9b1`. Regression tests exposed two defects. A changed source could load under a stale checksum, and invalid UTF-8 was silently replaced. RAW ingestion now rechecks checksums before commit and quarantines malformed encoding with escaped bytes.
- The two tests failed before the fixes. All 7 adapter tests passed after the fixes, along with Ruff and diff checks.

## M6c · Reconciliation and invariants

- Prior checkpoint: `8c908aa`. Per-file metrics are written in the publication transaction. Document counts and flatten counts reconcile independently. Valid events are classified into accepted, duplicate, older, conflict or superseded.
- Full suite passed 31 pytest cases. Ruff and diff checks passed. A staging-count mismatch blocked publication. The first dbt test pass exposed an eager selection dependency across the two feeds, resolved with cautious selection for member-only builds.
- Full-history dbt tests are tagged for periodic execution. Affected-key reconciliation runs in every member publication. Cloud deployment verification remains pending.

## M7a · Local CI

- Prior checkpoint: `6d98545`. The workflow installs the local dependencies, runs lint and pytest, parses dbt, runs both fixtures through the CLI and checks warehouse invariants.
- Local dbt parse and Ruff passed. The hosted workflow awaits a remote run.

## M7b · Architecture, deployment and verification

- Prior checkpoint: `f4dbb1a`. Added the Snowflake deployment entry point, internal and S3 stage SQL, manifest-based native COPY, and a credential-gated Snowflake integration test. Documented source contracts, supported local and cloud entry points, sizing estimates and tradeoffs.
- Pytest passed 37 cases with one Snowflake integration test skipped. Ruff and whitespace checks passed. After pip identified an incompatible Snowflake adapter/connector pair, an editable install succeeded with dbt-snowflake 1.12.6 and connector 5.4.0. Pip check passed. The Snowflake target parsed offline with dummy identifiers.
- Snowflake SQL execution, cloud rollback, AWS S3 access and hosted CI remain unverified. Next checkpoint adds and runs the isolated demo twice.

## M8 · Demo and final verification

- Prior checkpoint: `2cf9cae`. Added `python -m src.pipeline demo`, which uses an isolated temporary DuckDB database and synthetic fixtures.
- Ran the demo twice. The JSON summaries matched exactly and all 10 dbt tests passed on both runs. The demo retained the latest USA member after an older AUS event and an invalid newer event. It completed a redemption and resolved an unmatched current-member join. Replay left the summary stable at 7 members, 3 redemption facts, 1 quarantined event and 0 country reconciliation errors.
- The README bootstrap and fixture run completed both feeds and passed all 10 dbt tests. A separate end-to-end run and replay of the original workbooks reconciled 9 RAW, 8 published and 1 quarantined member, with 0 country errors. Only aggregate counts were captured.
- Final pytest passed 37 tests and skipped 1 credential-gated Snowflake integration test. Ruff, dependency and diff checks passed. Snowflake runtime, S3 access, hosted CI and production throughput remain unverified. Public repository publication requires user authorization.

## Post-audit remediation

- Baseline: `3e9493b` captured seven failing synthetic audit regressions. `b37ea33` replaced the Snowflake-incompatible duplicate lookup and passed targeted DuckDB tests.
- `42fa7de` fixed input parsing and verified the supplied workbook counts. `370074f` made pre-RAW recovery actionable and added an explicit terminal withdrawal state.
- `d44f606` implemented transactional ownership confirmation and replay-safe conflict handling. `ee8372e` added affected-update reconciliation and negative dbt integrity regressions.
- `e297faf` introduced the replayable event signature ledger and measured publication on the original 100,000-row history shape. `129af79` added authenticated cloud provenance, COPY evidence, local file protection and operational counters.
- Shared DuckDB and credential-gated Snowflake business vectors now exercise the same leap-day, 90/91-day, country-migration, rejection, signed-64-bit miles and late-replay assumptions. See [audit remediation](audit-remediation.md) for execution evidence and native verification limits.
- Final verification passed 63 pytest cases with one native skip in both the working checkout and a clean clone with a fresh install. Eleven dbt checks passed, supplied workbook replay held at 9 RAW / 8 GOLD / 1 rejected, and the demos matched. The report records the final history profiler scan counts and remaining cloud checks.
