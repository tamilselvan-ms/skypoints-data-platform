# Engineering and AI decisions

- Codex inspected the seven supplied attachments and profiled the workbooks with openpyxl 3.1.5. The invitation lists CSV for two legacy feeds and the delivered assets are Excel. The delivered files determine adapter layouts.
- The technical brief marks Member Name as a key. Names can repeat or change, and the workbooks reuse IDs across systems. Use a stable source namespace and source ID for canonical uniqueness and surface duplicate names as a diagnostic. An authoritative crosswalk is needed for legacy/global identity merges.
- The plan resolves “latest record wins” as latest valid source event. Report newer rejections and same-time disputes while preserving accepted state.
- The execution plan permits DuckDB after a blocked Snowflake environment gate. Local profiles require interactive OAuth and there is no configured AWS stage or unattended Snowflake credential in the runtime. Use DuckDB locally, preserve Snowflake deployment SQL and record cloud verification separately. External publication requires separate user authorization.
- Source documents and supplied workbooks stay outside Git. Project-specific contracts and synthetic fixtures are tracked.
