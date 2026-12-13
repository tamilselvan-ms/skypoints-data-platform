# Audit remediation

## Executive summary

**Verdict: Ready for assessment submission using the documented DuckDB fallback.** The independent audit started at `49e6149`, scored 5.5/10 and required changes. All seven original adversarial scenarios now pass permanent regressions. The fixture, workbook and migration paths passed independently. The published Snowflake path has an offline syntax review and shared test vectors; native execution and S3 policy/byte-identity controls remain unverified. A production launch needs that separate sign-off.

## Finding closure

| ID | Severity | Status | Implementation and evidence |
| --- | --- | --- | --- |
| C1 | Critical | PARTIALLY ADDRESSED | Removed the projected correlated subquery and OR restriction in the publisher. `warehouse/publication_metrics.sql:14`, `warehouse/prepare_publication.sql:18`. Both feeds pass on DuckDB, including one event matched to several identical archived occurrences. The native publisher still needs compilation and execution. |
| H1 | High | FIXED | `src/adapters.py:196` rejects repeated keys at every object depth before DuckDB casting, preserving raw JSON. Tested top-level, nested and escaped duplicate keys. `src/snowflake_deploy.py` explicitly requests strict Snowflake parsing and detects duplicates by comparing strict and permissive results. The latter path requires a native run. |
| H2 | High | FIXED | `warehouse/redemptions.sql:27` stores disputed occurrences and resolutions. `src/ownership.py:7` transactionally records the operator decision and publishes eligible state. Tests cover rollback, subsequent legitimate events, unauthorized events sharing the timestamp and replay. |
| H3 | High | FIXED | `warehouse/prepare_publication.sql:1` ranks pending payloads using narrow historical signatures. `src/signatures.py:13` supports full rebuild; `src/signatures.py:38` persists updates with publication. Country writes are limited to changed destinations. Physical scans may still occur, as the benchmark shows. |
| H4 | High | FIXED | `dbt/tests/published_lineage_is_valid.sql:3` compares actual GOLD fields, key and timestamp with accepted staging. Document and flattened-occurrence keys have dedicated dbt tests. `src/publication.py:84` asserts affected writes within the transaction. Six deliberately corrupted warehouses failed the intended test. |
| H5 | High | PARTIALLY ADDRESSED | `src/cloud_manifest.py:77` authenticates a content-addressed, versioned manifest and binds it to an approved stage URL. `warehouse/snowflake/stages.sql:17` persists identity and COPY evidence. Local checks cover tampering, stage URL mismatch and counts. Effective S3 immutability and native COPY remain unverified. |
| M1 | Medium | FIXED | `src/adapters.py:121` uses source-specific date formats and `dbt/macros/dialect.sql:22` rejects year zero. Permanent tests reject incompatible USA inputs. Replayed supplied workbooks returned 9 RAW, 8 GOLD and 1 invalid enrollment. |
| M2 | Medium | FIXED | `src/adapters.py:208` detects valid formatted JSON after leading whitespace and preserves the full original document. The regression publishes its expected fact. Cloud intake intentionally requires NDJSON. |
| M3 | Medium | FIXED | `src/adapters.py:90` retains an empty member file as a synthetic file-level diagnostic in RAW at row 1, with `REJECTED` terminal audit disposition. A valid header-only file completes with zero details. Both cases pass. |
| M4 | Medium | FIXED | `src/ingestion.py:19` queries unresolved discoveries and the two CLIs return nonzero for a blocked resume. Explicit abandonment preserves the reason and audit history. Verified via the local CLI failure, abandonment and successful rerun. |
| M5 | Medium | DOCUMENTED ASSUMPTION | `docs/contracts.md` documents filename-time authority, business date, same-time corrections, namespace and crosswalk, and adjudication authority. Business approval is outstanding. |
| M6 | Medium | PARTIALLY ADDRESSED | `src/ingestion.py` restricts owner-only database/lock creation and modes on existing files. `src/metrics.py` and `warehouse/redemptions.sql` persist change counters and incident lineage. Tests cover privacy modes and counter types. Cloud grants, masking, and effective access remain external. |
| M7 | Medium | PARTIALLY ADDRESSED | `tests/conftest.py` defines business vectors run by `tests/test_business_vectors.py:6` and the credential-gated native suite. DuckDB passed. No live Snowflake environment was available. |
| L1 | Low | FIXED | `README.md:5` documents the source checkout, intake, recovery, ownership and ledger commands. A fresh local clone, clean Python 3.12 venv, pinned install and README smoke run passed. |
| L2 | Low | PARTIALLY ADDRESSED | `src/snowflake_deploy.py` renders member headers from the common adapter declarations and `tests/test_contracts.py` validates every seed mapping against physical tables. Separate dialect-specific RAW parsing and bootstrap adaptations remain. Native equivalence is unverified. |
| L3 | Low | FIXED | `docs/decisions.md` records actual AI-assisted decisions, alternatives considered and rejected, and independent verification. Each remediation commit is traceable without changing the audit baseline or implying facts about earlier development. |

## Baseline run

- `python -m pytest -q -p no:cacheprovider --tb=short tests/test_audit_regressions.py` on the unchanged implementation returned **7 failed in 18.95 s**. The failures cover duplicate keys, multiline whitespace, source date formats, empty members, stuck RAW recovery, ownership conflicts and warehouse integrity.
- The original isolated history profile materialized **100,002 wide rows** for one affected key and one accepted update out of 100,007 staged rows. DuckDB performed a sequential staging scan. The profiled SELECT took 0.0112 s and the whole script took 0.83 s, including fixture database copy, generation and profiling. These are local measurements.

## Publisher SQL

C1 was removed from the shared SQL with an equijoin to distinct historical signatures. The redemption ownership query also uses a grouped join in place of a subquery nested under OR. The targeted member, redemption and deployment tests returned **16 passed, 1 skipped**. Execute both native publishers against an approved disposable Snowflake database, including the duplicate-signature, migration and rollback cases, to verify the live dialect. Only the static restriction and DuckDB behavior are verified. [Snowflake subquery operators](https://docs.snowflake.com/en/sql-reference/operators-subquery)

## Input validation

H1, M1, M2 and M3 have permanent regressions. The supplied workbook load returned 9 RAW, 8 published and 1 INVALID_ENROLLMENT quarantine. The local parser rejects nested duplicate keys before DuckDB casting. The cloud loader explicitly uses strict native JSON parsing. Native parsing parity remains to be verified.

M4 now exits nonzero when registered files still require RAW and the original input was not supplied. The operator can explicitly abandon withdrawn discoveries while leaving their audit rows intact. The CLI regression plus existing recovery tests returned **4 passed**.

H2 has a durable owner-confirmation operation, occurrence lineage and replay-safe confirmed ownership. The DuckDB regression covers a first-seen mixed-owner conflict, rollback during confirmation, authorized publication, rejection at the same timestamp, and replay. Targeted publication tests returned **11 passed**. Snowflake execution remains pending.

H4 now compares entity keys, source lineage, timestamps, derived columns and business payloads with staging and detects missing or duplicate redemption document/occurrence identifiers. Affected updates reconcile inside the publication transaction. The targeted suite returned **23 passed**, including six corrupted-GOLD cases that each fail the intended dbt test.

## Exact history without wide materialization

H3 now uses a signature ledger at `(feed, entity_key, event_ts, record_hash)`. Bootstrap initializes new ledgers; an existing warehouse backfills each feed on first use. The publisher persists valid pending signatures with GOLD and the file marker, including signatures for conflicts and older valid events. Rebuild reads all archived staging without a time cutoff. A rollback and a rebuild/late-conflict regression passed. Country merges now run only for destinations whose members changed and deletions only for actual source countries. **15 targeted tests passed.**

Using `scripts/profile_publication.py` on the same synthetic DuckDB fixture and 100,000 generated historical occurrences, comparing `49e6149` with the remediated implementation:

| Case | Before preparation | After preparation | Historical materialization / lookup |
| --- | ---: | ---: | --- |
| One new timestamp beyond history | 0.162586 s | 0.003957 s | Before: 100,002 wide eligible rows and a sequential staging scan. After: 1 wide pending row, 0 matching signatures, optimizer EMPTY_RESULT for the compact lookup. |
| One timestamp inside history | 0.164367 s | 0.005865 s | Before: 100,002 wide eligible rows and a sequential staging scan. After: 1 wide pending row, 1 matching signature, sequential signature scan still present. |

First ledger build materialized 100,005 distinct signatures and took 0.173434 s and 0.159993 s in the two cases. These single-run DuckDB timings are sensitive to environment and cache state. The steady-state measure covers publisher preparation, excluding fixture generation and ledger build. The optimizer's reported rows are operator output rows, not physical bytes or Snowflake partitions. Recreate using a completed synthetic fixture database and set PYTHONPATH to the desired checkout before running the same script, optionally with `--in-range`.

## Cloud provenance and operational controls

H5 now records full authenticated manifest identity and COPY reconciliation evidence. S3 loads require a signed content-addressed manifest and matching stage URL. A successful signature check alone does not verify the object Snowflake read. Effective S3 immutability, version verification by the producer and role grants remain external controls. The authenticated-manifest, tamper, stage-binding, COPY evidence and local file permissions tests passed. No native COPY or AWS deployment was attempted.

M6 gained owner-only local warehouse and lock creation, ownership incident lineage, and transactional counters for inserts, business updates, watermark-only updates and migrations. Old completed-file metrics keep null counters rather than fabricated values.

## Shared contracts and verification

The shared business vectors ran locally with the parser, country contract and manifest tests. **14 passed, 1 skipped**. The skipped native Snowflake case invokes the same vectors in addition to COPY, migration rollback and dbt checks. The country contract test checks every seed mapping against physical targets. Snowflake header field sets now render from the local adapter vocabulary. The unresolved source decisions and intentional input differences are documented in `docs/contracts.md` and `docs/deployment.md`.


## Final execution and reproducibility

| Verification | Before | After |
| --- | --- | --- |
| Entire pytest suite | 37 passed, 1 skipped | 63 passed, 1 skipped in 68.46 s using the working checkout |
| Audit and recovery scenarios | Seven original adversarial scenarios failed | 17 passed in 51.57 s across audit regressions, expanded corruption/header cases, rollback and durable recovery |
| Full DuckDB dbt tests | 10 passed, including the false-positive integrity test | 11 passed for the valid fixture warehouse. Six corruptions each failed the value/lineage test as expected. |
| Actual workbook run and replay | 9 RAW, 8 GOLD, 1 invalid enrollment | 9 RAW, 8 GOLD, 1 invalid enrollment, 0 country discrepancies, 8 valid signatures and two attempts per file |
| Two independent demos | Matching DuckDB summaries | Matching fresh-clone summaries. 7 final members, 3 facts, 1 quarantined member, 0 differences. |
| Snowflake offline | Parse passed, native skip | Parse passed with dbt-core 1.10.15 and dbt-snowflake 1.12.6. No native credentials or approved warehouse were available. |
| Fresh checkout | Existing environment originally used | Clean local clone at `7673e34`, new Python 3.12 venv, public PyPI install of `.[local,dev]`, README bootstrap/run, both demos, 11 dbt checks and Ruff passed. Fresh-venv pytest also returned 63 passed, 1 skipped in 67.78 s. |
| Lint, dependency check and whitespace | Passed | Ruff, pip check and git diff --check passed. |

The native verification gate remains `SKYPOINTS_SNOWFLAKE_INTEGRATION=1 pytest -q tests/test_snowflake_deployment.py` against an approved `SKYPOINTS_CI_*` database. Run the shared business vectors, both native publisher paths, COPY evidence reconciliation and the rollback injection there. Verify the external-stage URL, trusted producer, effective create-only/no-delete restrictions and IAM/KMS access separately before executing a signed S3 batch.

The final benchmark rerun added DuckDB JSON-profile scan counts. For an out-of-range update, preparation went from **0.1630 s** to **0.0055 s**. For the in-range timestamp it went from **0.1687 s** to **0.0117 s**. In both baseline runs the staging scan examined 100,007 rows and returned 100,002 wide historical rows. The new out-of-range lookup produced an EMPTY_RESULT without scanning the ledger. The new in-range lookup sequentially scanned 100,005 compact signatures and returned one. The full-width pending work remained one row in both cases. One-time rebuild took 0.1971 s and 0.1780 s, respectively. These timings differ slightly from the earlier rerun above. The recorded scan counts apply to the compared history lookups on DuckDB, not to total pipeline I/O or Snowflake partitions.

## Incremental history

| Commit | Change |
| --- | --- |
| `3e9493b` | Preserve the seven independently failing regression cases and the audit tracker |
| `b37ea33` | Replace projected correlated duplicate detection with a distinct-signature join |
| `42fa7de` | Reject ambiguous JSON and invalid source shapes |
| `370074f` | Report and explicitly retire incomplete RAW discoveries |
| `d44f606` | Audit and resolve disputed redemption ownership transactionally |
| `ee8372e` | Verify warehouse payloads and accepted source lineage |
| `e297faf` | Publish from pending payloads and a transactional signature ledger |
| `129af79` | Require authenticated cloud manifests, record COPY work, and protect local files |
| `7673e34` | Share warehouse business vectors and document source contracts |

A reachable-history scan through the implementation and parity commits found no matches to common private-key headers, AWS access keys, GitHub tokens, literal passwords or credentials embedded in URLs. The only tracked data were the two original synthetic feeds and the country mapping CSV. The scan is pattern based. The supplied workbooks, private runtime data, and credentials remain outside Git. No push or publication was attempted.

## Remaining assumptions and risks

- Confirm the authoritative event clock, separate business dates, upstream correction revisions, global ID uniqueness and the legacy crosswalk. Derived age and stale status remain as of the accepted observation date.
- Confirm the transaction grain, allowed source values, who may adjudicate owner changes, and snapshot versus delta semantics. The repository supplies a reviewed administrative operation, while its authorization belongs to the deployment owner.
- Keep S3 provenance, effective bucket policy, grants and masking under deployment control. Native Snowflake SQL, rollback, COPY and S3 reads still need live evidence.
- Establish production limits for input size, JSON expansion, retention, concurrency, and late arrivals. Measure native scan, spill, credits and SLA with representative data. The local history benchmark does not establish billion-record production throughput.

## Latest assessment fixes

| Independent finding | Change and evidence |
| --- | --- |
| C1 and the small M2 compatibility fixes | DuckDB uses `sha256` and Snowflake renders `sha2(..., 256)`. Hash inputs use an explicit ISO date format. Snowflake exact numerics still need to match the integer text pattern and signed BIGINT range. A local golden hash and Snowflake macro rendering are tested. Native parser and session parity remain unverified. |
| H1 | Publication and owner adjudication mark the winning staging occurrence in the same transaction as the serving write. A periodic dbt test uses those marks and the owner resolution audit to check for missing, unexpected and stale serving rows. It also checks for missing acceptance evidence against file metrics. Tests cover lost rows, unexpected rows, and a stale projection that still passes payload and country reconciliation. |
| H2 | Exact path-to-name binding applies before loading. External names must identify the full object key under the approved prefix or its S3 URI. The regression swaps the names of two signed, equal-count objects. |
| H3 and M1 | Workbook regressions cover formula, error and Boolean ID cells. Local empty redemption files record a rejected outcome. A valid empty array still completes successfully. |
| M3 | Pending file checks require one STG occurrence per RAW member or redemption parent and exactly the expected indexes for each valid redemption array. Equal-count duplicate, missing and shifted occurrence tests exercise these checks. |

The complete suite returned **76 passed and 1 skipped**, including 13 new regression cases. The skipped case requires native Snowflake. Offline Snowflake parsing passed. The original workbooks and their exact replay yielded nine RAW events, eight published members and one invalid enrollment. The two demo runs returned identical final results, with seven members, three redemption facts and zero country discrepancies. The workbook run, both demos and the clean recovery replay each passed all 12 DuckDB dbt checks.

H4 and M4 remain documented capacity and operations limits. In-range history scans may grow with the signature ledger. The local parser and COPY batch sizes need byte and expansion measurements for production. M5 still depends on publisher-supplied timestamps, revisions and identity contracts. For L1 and L2, CI and reproducibility cover the local source checkout, with shared SQL and explicit dialect handling where required. Native deployment checks and a fully resolved dependency lock are outside this assessment pass. [Capacity and operating assumptions](architecture.md) · [Source contracts](contracts.md) · [Cloud verification](deployment.md)

### Recover local serving state

When serving checks fail, stop the writer and preserve the suspect database for diagnosis. Recover in a separate file by restoring a verified whole-warehouse snapshot, then replay later input deliveries from the retained originals. With no known-good snapshot, replay from an empty database. Keep the original publication batches, effective legacy timestamps, delivery order, and any recorded owner decisions. They determine which occurrence won when timestamps tied. Check that every replayed batch completed and reapply decisions at their original position using `resolve-owner`.

The following commands recreate the assessment fixture in a clean DuckDB database and verify it before any cutover.

```sh
umask 077
recovery_dir="$(mktemp -d)"
export SKYPOINTS_DB="$recovery_dir/verified.duckdb"
python -m src.pipeline run --input-dir data/fixtures
python -m src.pipeline run --input-dir data/fixtures
dbt test --project-dir dbt --profiles-dir dbt
```

The fixture should contain six members, six country copies and two redemption facts, with all dbt checks passing. For recorded feeds, verify agreed file and entity totals too. Switch consumers and the writer to the verified database path after validation. An exact file replay against the suspect database will honor its existing checkpoints. A database created before acceptance marking lacks authoritative marks for its old publications. Prefer a clean replay for that upgrade, keeping the old database available until the result is verified.
