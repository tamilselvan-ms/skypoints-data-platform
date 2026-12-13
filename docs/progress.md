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
