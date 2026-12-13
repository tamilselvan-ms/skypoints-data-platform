# Audit remediation

Audit baseline: `49e6149`, 5.5/10, Requires changes. The independent review reproduced 37 passing pytest tests, one skipped native Snowflake test, and 10 passing DuckDB dbt checks. The audit's temporary tests were recovered and adapted into synthetic regression coverage. Source workbooks and private databases stay outside Git.

| ID | Severity | Baseline evidence | Planned resolution | Status / verification |
| --- | --- | --- | --- | --- |
| C1 | Critical | Projected correlated EXISTS under OR in shared publisher | Join distinct historical signatures | Open, documented Snowflake restriction |
| H1 | High | DuckDB publishes duplicate JSON member keys | Strict nested JSON key validation | Open, reproduced locally |
| H2 | High | First-seen multi-owner key never publishes | Audited owner confirmation and replay | Open, reproduced locally |
| H3 | High | One update materializes 100,002 historical rows | Compact transactional signature ledger | Open, profiled locally |
| H4 | High | Gold payload corruption passes dbt | Compare published values with accepted staging | Open, reproduced locally |
| H5 | High | Manifest path/count cannot attest loaded bytes | Persist full evidence and enforce a trusted immutable landing contract | Open, static review |
| M1 | Medium | Unsupported USA dates reach GOLD | Strict adapter formats and calendar bounds | Open, reproduced locally |
| M2 | Medium | Leading newline breaks formatted JSON ingest | Bounded format detection | Open, reproduced locally |
| M3 | Medium | Empty member file completes | Quarantine a missing header, retain valid header-only files | Open, reproduced locally |
| M4 | Medium | Stuck DISCOVERED batch exits zero | Make unresolved work visible to automation | Open, reproduced locally |
| M5 | Medium | Filename authority and crosswalk are provisional | Document open source decisions | Open, design assumption |
| M6 | Medium | Incomplete incident evidence and permissive local modes | Operational audit and owner-only files | Open, verified locally and from code |
| M7 | Medium | Cloud and local business edge cases lack shared tests | Shared vectors and native test plan | Open, cloud execution unverified |
| L1 | Low | README omits source checkout, intake and recovery constraints | Verify clean checkout and update commands | Open, verified from code |
| L2 | Low | Drift risk in dialect and routing contracts | Centralize declarations and test alignment | Open, verified from code |
| L3 | Low | AI log lacks decision provenance | Record actual remediation choices and evidence | Open, documentation review |

## Baseline run

- `python -m pytest -q -p no:cacheprovider --tb=short tests/test_audit_regressions.py` on the unchanged implementation returned **7 failed in 18.95 s**. The failures cover duplicate keys, multiline whitespace, source date formats, empty members, stuck RAW recovery, ownership conflicts and warehouse integrity.
- The original isolated history profile materialized **100,002 wide rows** for one affected key and one accepted update out of 100,007 staged rows. DuckDB performed a sequential staging scan. The profiled SELECT took 0.0112 s and the whole script took 0.83 s, including fixture database copy, generation and profiling. These are local measurements.

## Publisher SQL

C1 was removed from the shared SQL with an equijoin to distinct historical signatures. The redemption ownership query also uses a grouped join in place of a subquery nested under OR. The targeted member, redemption and deployment tests returned **16 passed, 1 skipped**. Execute both native publishers against an approved disposable Snowflake database, including the duplicate-signature, migration and rollback cases, to verify the live dialect. Only the static restriction and DuckDB behavior are verified.

## Input validation

H1, M1, M2 and M3 have permanent regressions. The supplied workbook load returned 9 RAW, 8 published and 1 INVALID_ENROLLMENT quarantine. The local parser rejects nested duplicate keys before DuckDB casting. The cloud loader explicitly uses strict native JSON parsing. Native parsing parity remains to be verified.

M4 now exits nonzero when registered files still require RAW and the original input was not supplied. The operator can explicitly abandon withdrawn discoveries while leaving their audit rows intact. The CLI regression plus existing recovery tests returned **4 passed**.

H2 has a durable owner-confirmation operation, occurrence lineage and replay-safe confirmed ownership. The DuckDB regression covers a first-seen mixed-owner conflict, rollback during confirmation, authorized publication, rejection at the same timestamp, and replay. Targeted publication tests returned **11 passed**. Snowflake execution remains pending.

H4 now compares entity keys, source lineage, timestamps, derived columns and business payloads with staging and detects missing or duplicate redemption document/occurrence identifiers. Affected updates reconcile inside the publication transaction. The targeted suite returned **23 passed**, including six corrupted-GOLD cases that each fail the intended dbt test.
