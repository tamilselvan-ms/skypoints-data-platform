# Engineering and AI decisions

- Codex inspected the seven supplied attachments and profiled the workbooks with openpyxl 3.1.5. The invitation lists CSV for two legacy feeds and the delivered assets are Excel. The delivered files determine adapter layouts.
- The technical brief marks Member Name as a key. Names can repeat or change, and the workbooks reuse IDs across systems. Use a stable source namespace and source ID for canonical uniqueness and surface duplicate names as a diagnostic. An authoritative crosswalk is needed for legacy/global identity merges.
- The plan resolves “latest record wins” as latest valid source event. Report newer rejections and same-time disputes while preserving accepted state.
- The execution plan permits DuckDB after a blocked Snowflake environment gate. Local profiles require interactive OAuth and there is no configured AWS stage or unattended Snowflake credential in the runtime. Use DuckDB locally, preserve Snowflake deployment SQL and record cloud verification separately. External publication requires separate user authorization.
- Source documents and supplied workbooks stay outside Git. Project-specific contracts and synthetic fixtures are tracked.
- Codex used length-prefixed value encodings for business hashes and transaction keys. Unsupplied values have an explicit null marker. Country aliases hash to the same canonical code. Event time, ingestion metadata and derived business-date metrics are excluded. DuckDB member and redemption replay tests verify the resulting behavior.
- Codex chose a transactional affected-key reconciliation check with periodic full-history dbt tests. Case tests exposed an eager dbt selection dependency that was corrected with cautious member-only selection.
- Codex kept same-time disputes visible in OPS and separated document-level metrics from transaction-level outcomes. Verified owner-change conflicts, unresolved joins and preservation of accepted status during replay on DuckDB.
- Reviewed Snowflake's documentation for COPY and transaction boundaries. Reused the publisher SQL and dbt business rules, with dialect-specific RAW handling, parsing and physical DDL. Cloud results remain credential-gated.

## Audit remediation decisions

- Codex recovered the independent probes and ran them before editing the implementation. All seven failed and were committed as regression evidence. The original implementation and review history remain intact.
- Codex removed SELECT-list correlated EXISTS after checking Snowflake's documentation. A join over distinct signatures preserves prior duplicate classification. Offline dbt parsing was retained for model syntax verification and was not treated as native publication evidence.
- Codex considered a sliding historical window for the publication hot path and rejected it because old duplicate signatures and same-time disputes could disappear. The committed ledger retains exact valid signatures. An instrumented synthetic profile measured both an out-of-range and in-range lookup, including a surviving sequential scan.
- Codex kept the owner decision explicit and auditable after the first-seen conflict probe showed all later events could be stranded. A replay cannot change the confirmed owner. An authorized reassignment cannot roll the published watermark backward.
- Codex rejected using a checksum-shaped string, file count, or an S3 version supplied by the caller as sufficient COPY evidence. The signed manifest binds the configured producer's attestation to a verified stage URL. Content verification and effective immutability remain external because the publisher intentionally has no AWS credentials.
- Codex changed periodic integrity checks after direct GOLD corruption passed the original suite. The revised tests compare published columns with staging, and negative cases verify that the intended dbt test fails.
