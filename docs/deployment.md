# AWS S3 and Snowflake deployment

Local verification uses DuckDB. Snowflake deployment assets and a credential-gated integration test are included. This repository has no live Snowflake or S3 execution evidence.

## Prerequisites

Use an approved assessment database and warehouse. Grant the designated service role access to that database, the warehouse and the RAW, STG, GOLD, REF and OPS schemas used by the pipeline. Keep automated publication on one designated host and share one absolute lock path across all worker invocations for the database. Each process must use the same role and run through the publisher command. The lock is host-local. Running multiple hosts requires an external coordinator before enabling writers.

Install the Snowflake dependencies and export the values shown in `.env.example`. Authentication defaults to `externalbrowser`. A designated service identity can use `SNOWFLAKE_AUTHENTICATOR=SNOWFLAKE_JWT` and its local `SNOWFLAKE_PRIVATE_KEY_PATH`. Configure credentials outside the repository.

```sh
python -m pip install -e '.[snowflake,dev]'
python -m src.snowflake_deploy bootstrap
```

Bootstrap creates data objects in the selected database and a private internal stage. To use S3, enable bucket versioning and encryption, assign a restricted IAM read role and apply the account-specific values from the stage template. Complete the IAM trust using the principal and external ID from the storage integration. Configure the stage only after the trust works. [Snowflake storage integration setup](https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration)

Use write-once object names or version-specific immutable object paths. Snowflake reads the staged path. The manifest producer must verify the source version and full SHA-256 against the immutable object before submission. ETag and Snowflake metadata checksums are unsuitable substitutes for this contract. Keep staging keys and IAM access restricted to the assessment path.

## Manifest and execution

Supply a private JSON array containing one object per file and these fields.

| Field | Value |
| --- | --- |
| `path` | Relative path to an immutable object inside the selected stage. Include `.gz` for a compressed daily file. |
| `staged_name` | Exact string returned by `METADATA$FILENAME` for that object. |
| `version` | S3 VersionId, required for S3. |
| `sha256` | Lowercase hex of the staged object's SHA-256. |
| `physical_records` | Count of file records before member header removal or JSON expansion. Include the header. |

The S3 path accepts header/detail member files and NDJSON redemption files. The internal stage also accepts an uncompressed staged file. Legacy Excel and multiline JSON are supported by the local assessment CLI. For cloud redemption ingestion, serialize any multiline object to a single record upstream. Land nonblank physical records. Keep each object immutable throughout COPY and retries.

```sh
python -m src.snowflake_deploy run --stage s3 --manifest data/input/manifest.json
# Use --stage internal for files uploaded to @raw.assessment_stage.
# Resume after staging or publication without rediscovering files.
python -m src.snowflake_deploy run
dbt test --target snowflake --project-dir dbt --profiles-dir dbt
```

COPY loads whole lines with file and row metadata in sets of up to 1,000 staged files. Malformed field counts and invalid JSON are retained as RAW and quarantined by the warehouse. Native COPY errors, such as invalid encoding or unreadable objects, abort the pending manifest load. The audit keeps the durable state and error class. Use the COPY query ID in `OPS.COPY_FAILURES` and the immutable path/version in the manifest to investigate. Raw text is preserved on successful COPY, including structurally invalid daily data. [COPY INTO](https://docs.snowflake.com/en/sql-reference/sql/copy-into-table), [staged file metadata](https://docs.snowflake.com/en/user-guide/querying-metadata)

## Cloud integration test

With an approved warehouse and a fresh disposable database named `SKYPOINTS_CI_*`, run the credential-gated test explicitly. It uploads synthetic fixtures to the internal stage and exercises COPY, dbt, replay, rollback, retry and reconciliation. The disposable database retains test artifacts.

```sh
SKYPOINTS_SNOWFLAKE_INTEGRATION=1 pytest -q tests/test_snowflake_deployment.py
```

Differences include DuckDB JSON versus Snowflake VARIANT, `json_each` versus `LATERAL FLATTEN`, list functions, strict date conversion and constraint enforcement. DuckDB verifies the transaction semantics of its local execution only. Verify native Snowflake transactions and COPY before production use. S3 stage connectivity, deployed IAM and billing/throughput measurements require an approved environment.

## Resolve a redemption ownership dispute

Review `ops.redemption_ownership_conflicts` for transaction key, candidate member, source occurrence and prior accepted lineage. An authorized operator can confirm an observed owner using the same publisher lock. Use an operator identity and a case reference or decision reason without PII.

```sh
python -m src.snowflake_deploy resolve-owner --transaction-key KEY \
  --member-key SKYPOINTS:ID --actor OPERATOR --reason 'Partner case reference'
```

For DuckDB, use the same flags with `python -m src.pipeline --db PATH resolve-owner`. The confirmation and candidate publication commit together. A confirmed owner is immutable through this operation and duplicate confirmation leaves its original audit intact. A change to an already published owner requires an unconflicted event at or above the published watermark. Later events for unauthorized owners remain auditable and cannot block eligible confirmed-owner events merely by sharing a timestamp. Independent same-owner payload disagreements remain conflicts. Use the authorized service host and warehouse role. `--actor` records the operator's assertion.
