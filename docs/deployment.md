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

## Immutable S3 landing and manifest

The S3 path requires an authenticated producer, a content-addressed key, a non-null S3 version and an approved Snowflake stage URL. Set `SKYPOINTS_S3_LANDING_PREFIX`, `SKYPOINTS_MANIFEST_PRODUCER` and `SKYPOINTS_MANIFEST_KEY_FILE`. The key file contains 32–4096 raw bytes and must be owned by the publisher user and inaccessible to group or other users. Keep it outside the repository.

The trusted producer must do the following before signing:

1. Verify private, encrypted and versioned landing and effective write-once access for that prefix. Require `If-None-Match: *` on object creation and multipart completion. Prevent deletes, delete markers and policy bypass for producer and reader identities during the ingestion/replay window. An S3 version or Object Lock alone does not pin the current key that COPY reads. Restrict the integration IAM role to list the approved prefix and read its objects, with KMS decrypt scoped to the configured S3 usage when applicable. [S3 conditional-write enforcement](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html) · [Snowflake storage integration setup](https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration)
2. Compute the full SHA-256 of the exact staged bytes, including gzip framing when compressed. Record the current S3 VersionId and verify that it is the written version at the immutable key. Do not substitute ETag, a multipart composite checksum or an unverified client checksum.
3. Put the file under `…/sha256=<sha256>/SKYPOINTS_<FEED>_YYYYMMDD_HHMMSS.<ext>[.gz]`. Verify the exact staged metadata filename and count UTF-8 physical records, including the member header. Validate cloud JSON as strict one-document-per-line JSON and keep blank lines out of the prepared cloud objects.
4. Produce a JSON envelope with two keys, `manifest` and `hmac_sha256`. The manifest object has `schema_version: 1`, `producer`, `stage_url` including its trailing slash, `immutability: "conditional-create-no-delete-v1"` and `files` as described below. Use lowercase HMAC-SHA256 hex over the UTF-8 bytes of `json.dumps(manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)`. Share the signing key only between the designated producer and publisher.

| File field | Value |
| --- | --- |
| `path` | Immutable object path relative to the stage prefix, containing the checksum segment |
| `staged_name` | Exact `METADATA$FILENAME` for that object, expressed as the full bucket-relative key (including the landing prefix) or the full S3 URI |
| `version` | Current S3 VersionId for the immutable published key |
| `sha256` | Lowercase 64-digit SHA-256 of the staged bytes |
| `physical_records` | Positive count before member header removal or JSON expansion |

The publisher verifies the envelope, producer, immutable-key convention and stage URL before external COPY. It binds each staged name to its own COPY path and matches the exact returned metadata name before committing RAW. Verify the external metadata spelling in the target Snowflake account. These are authenticated producer assertions. The publisher has no AWS credentials and cannot independently re-read S3 bytes, prove the effective bucket policy, or instruct Snowflake COPY to select a VersionId. The external write-once control is required. Never enable this route until an infrastructure owner has verified it. Internal stage runs accept the same per-file fields as a plain JSON array and require `staged_name` to equal the stage-relative COPY path. Restrict stage writes to the assessment role and use unique fixture paths. Internal uploads are a trusted operator input. Cloud manifests require a positive physical-record count and prepared objects without blank lines. The DuckDB CLI records empty redemption deliveries as rejected files.

## Execute and recover

```sh
python -m src.snowflake_deploy run --stage s3 --manifest data/input/signed-manifest.json
# For manually uploaded synthetic files:
python -m src.snowflake_deploy run --stage internal --manifest data/input/internal-manifest.json
# Resume after a durable RAW load without rediscovering files:
python -m src.snowflake_deploy run
dbt test --target snowflake --project-dir dbt --profiles-dir dbt
```

`OPS.CLOUD_MANIFEST_FILES` stores the full location, version, source/feed, checksum, event metadata, expected staged name/count and attestation provenance. `OPS.CLOUD_COPY_FILES` records query IDs, matched actual staged names and per-file counts. Join the COPY evidence to `OPS.INGESTION_AUDIT` to distinguish copied bytes from durable RAW and GOLD publication. A manifest mismatch or native COPY error prevents RAW commit. `OPS.COPY_FAILURES` retains error class and query ID when available. COPY uses sets of up to 1,000 files and aborts rather than silently dropping unreadable records. Snowflake's native decoder can abort on bad UTF-8. DuckDB quarantines the escaped line. [Snowflake COPY INTO](https://docs.snowflake.com/en/sql-reference/sql/copy-into-table)

A bare resume exits nonzero while any discovery still needs its original file. Resubmit the original manifest. If an operator establishes that a file was withdrawn, run `abandon-file --file-id ID --reason 'Withdrawal reference'` under the same writer lock. This records a terminal disposition without removing audit history. A superseding file does not implicitly retire an older discovery.

Refresh an existing installation with `bootstrap` before using new operational tables. The first publication builds missing signature ledgers from all archived staging. To rebuild after a restore, run `python -m src.snowflake_deploy rebuild-ledger --feed members` and repeat for `redemptions`. Keep archived staging intact, run under the same publisher lock and verify reconciliation afterward.

## Warehouse access

Have an administrator create and own the storage integration and restrict integration USAGE to the designated stage/loader role. Grant the service role database and warehouse USAGE, schema access, and the DDL ownership/privileges needed by bootstrap and dbt only inside the deployment database. Give consumer roles read access to approved GOLD views or masked projections, without RAW, STG quarantine, OPS manifests, or stage access. Limit administrative `resolve-owner` and `abandon-file` use to authorized operators on the publisher host. Neither the repository nor its tests provision grants, IAM policy, KMS, masking or a private network. Verify these controls in the authorized environment before enabling a real feed.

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
