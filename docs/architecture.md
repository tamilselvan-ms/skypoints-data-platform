# Architecture

```mermaid
flowchart LR
  S3["AWS S3 immutable landing and signed manifest"] --> COPY["Snowflake COPY"]
  XL["Legacy Excel"] --> PY["Python adapters"]
  COPY --> RAW["RAW member rows and JSON documents"]
  PY --> RAW
  RAW --> STG["dbt STG valid events and quarantine"]
  STG --> GOLD["GOLD current member dimension and redemption fact"]
  GOLD --> COUNTRY["Six physical country tables"]
  GOLD --> JOIN["Redemptions with current member attributes"]
  RAW --> OPS["OPS file audit"]
  GOLD --> OPS
```

## Grains and invariants

| Layer | Grain | Responsibility |
| --- | --- | --- |
| RAW member | File ID and physical source row | Preserve original data, canonicalized source fields, structural errors and lineage. |
| RAW and STG redemption document | File ID and source row | Preserve raw text and parsed JSON, validate the parent and count elements. Empty arrays are valid. |
| STG member and redemption | File ID and source row, plus JSON array index for redemptions | Keep typed attributes and historical occurrences, eligibility, reasons and stable hashes. |
| GOLD member and country | Source namespace and member ID | Keep latest valid accepted attributes and event watermark. Exactly one physical target per member. |
| GOLD redemption | Partner and transaction ID | Keep latest valid status and immutable member identity. |
| OPS | File ID and event conflict keys | Track durable progress, reconciled counts and same-time disagreements. |

Tier and active flags have length constraints. Status is initially PENDING or COMPLETED. Canonical IDs are source-scoped for legacy sources. The case-sensitive partner and transaction ID pair is provisional. Missing member references are retained and can resolve later through a left join exposing current country and tier. Business dates drive derived fields, so age and staleness represent the accepted observation date. Future analysis requiring point-in-time joins would need effective-dated membership history.

## Publication and recovery

Event time is explicit and in UTC, with the daily filename used as a proxy. Canonical SCD1 keeps the most recent valid event and advances the watermark on a newer identical payload. Conflict detection compares pending rows with a durable compact signature ledger by entity key and event time. The ledger preserves valid duplicate, older and conflicting signatures. If a conflict matches the published watermark, the accepted row is flagged disputed and the competing event cannot replace it. A newer authoritative member event can resolve the current dispute. Ownership conflicts retain rejected occurrences and previously accepted lineage. An authorized operator can confirm an observed owner, with a reason, through a transactional operation. A confirmed owner survives replay.

The designated publisher holds a host-local lock from preparation through commit. Snowflake work tables are created first because DDL implicitly commits active transactions. One DML transaction merges canonical state, deletes moved rows, writes destination copies, verifies affected keys and persists metrics and the publication marker. Failed writes roll back together. Periodic dbt tests compare complete GOLD business values and accepted occurrence lineage against staging. Affected updates are reconciled before commit. [Snowflake transactions](https://docs.snowflake.com/en/sql-reference/transactions)

The durable states are DISCOVERED, RAW_LOADED, STAGED, PUBLISHED and COMPLETED. FAILED retains the last durable state. RAW and its marker commit together. dbt can rerun a durable RAW file after a staging interruption. If publication committed before completion failed, retry finalizes the marker without repeating GOLD writes. A discovery still needing its original file is actionable and CLI recovery exits nonzero. An operator can explicitly abandon a withdrawn discovery while preserving its audit. An exact retry preserves the file identity. A checksum change at the same logical filename preserves both occurrences and invokes normal conflict rules.

## Capacity and cost

| Assumed workload | Planning result |
| --- | --- |
| 2 billion input records/day at 500 bytes each | 1 TB/day uncompressed |
| 3:1 compression, 200 MB compressed files | About 333 GB/day and 1,667 files/day |
| Four-hour ingest window | About 138,889 records/sec and 23.1 MB/sec compressed |
| Thirty days of input | 30 TB uncompressed or 10 TB compressed, before warehouse copies and JSON expansion |

Start with immutable 100–250 MB compressed files, feed/date prefixes, batch manifests and parallel native COPY. Keep parsing, FLATTEN, validation and set-based MERGE in the warehouse. dbt selects pending file identities. Publication ranks pending payloads and looks up compact historical signatures at pending timestamps. For redemptions without a known owner, the policy also checks historical owner signatures. Signature changes commit with GOLD and its marker, and all archived staging can rebuild the ledger without a time horizon. Monitor files, reject and warning rates, array expansion, spills, partition pruning, merge duration and credits. Measure actual sustained throughput and skew before choosing warehouse size, retention, or clustering. A small demo warehouse has a different operating objective from production. Multi-cluster primarily addresses concurrency.

Physical country tables add write and storage amplification. Single-publisher throughput and scans of hot members need benchmarking at representative volume. Partitioned publishers would require proven disjoint key ownership and transaction/reconciliation tests. Schedule reconciliation independently of per-batch checks. Use private encrypted S3, scoped IAM, a dedicated Snowflake service role, restricted RAW/quarantine and masked sensitive fields as needed. Retention, privacy deletion, SCD2 and orchestration are production design decisions.


The synthetic hot-key benchmark is recorded in the [remediation report](audit-remediation.md). The ledger can still require a physical scan, and its storage grows with distinct event signatures. The local reader batches rows but retains full records and has no hard NDJSON line-size or array-count cap. At production volumes define producer size/expansion limits, monitor expansion and spill, and split manifests by bounded operational batches. Cloud manifest registration is per file in Python. Native COPY and downstream SQL perform warehouse data processing.

File metrics distinguish inserts, source business updates and watermark-only updates using the accepted record hash. A new observation can change derived age or staleness while still counting as a watermark-only update. Country migrations are a subset of business updates. Owner adjudications are recorded separately from initial delivery metrics.
