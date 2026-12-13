# Source contracts

| Source | Observed layout and traps |
| --- | --- |
| AUS | Unique ID, Member Name, Tier Type, Date of Birth, Date of Enrollment, Date of Flight. Native Excel dates, literal NULL DOB and impossible enrollment date 2021-13-13. |
| IND | ID, Name, DOB, TierCode, EnrollmentDate, Individual or Corporate, Flight Date. Native Excel dates. Preserve member type in RAW. |
| USA | ID, Name, TierCode, EnrollmentDate, FlightDate. Integer MMDDYYYY dates, missing DOB by design. Left-pad eligible seven-digit numerics only. |
| Daily member | Leading pipe, H header, D detail. Header drives field mapping. Ten fields in sample, eleven when Post_Code is present. Preserve leading zeroes in identifiers and postcode. |
| Daily redemption | JSON object or NDJSON, with member_id, feed_date and redemptions array. Each transaction has txn_id, txn_date, partner, miles_redeemed and status. |

The three workbooks each contain IDs 1–3 and three rows. These are nine source occurrences and nine distinct legacy member keys before validation. Expected RAW counts are three each. The impossible AUS enrollment must quarantine. The sample redemption document produces two occurrences.

Daily file names follow `SKYPOINTS_MEMBER_YYYYMMDD_HHMMSS.dat` and `SKYPOINTS_REDEMPTION_YYYYMMDD_HHMMSS.json`. Date and time are UTC source-order proxies. Legacy files require explicit business date and event ordering. Delta feeds imply no deletion from absence. Multiple payloads at the same key and event time require review. Corrected files require a newer authoritative event time for automatic replacement.

Enrollment and flight use YYYYMMDD in the daily feed, and DOB uses MMDDYYYY. All business comparisons use file business date. Country aliases cover IN/IND, US/USA, AU/AUS, CAN, PHIL/PHL and UNK. Unknown codes route to UNK with a warning. Postcode holds up to five digits as text. Tier and active domains remain unconfirmed.

## Parsing boundaries

Daily dates use exactly eight ASCII digits and Gregorian years 0001–9999. Year zero is invalid. AUS dates are Excel dates or YYYY-MM-DD text. IND dates must be Excel dates. USA dates must be integer MMDDYYYY, with a single leading zero restored for eligible seven-digit values. Blank or literal NULL legacy values are missing. Malformed cells remain visible in the original RAW row and receive a field-specific staging error.

Excel formula and error cells are rejected. Boolean member identifiers are rejected. The quarantine reason identifies the field, and RAW retains the original row and its workbook row number.

The local member loader recognizes a valid header-only file as a completed zero-detail delivery. A zero-byte file is structurally rejected and recorded in quarantine. Both JSON paths reject duplicate object keys at any depth. Local JSON accepts one formatted object up to 8 MiB of decoded characters, including leading whitespace, or NDJSON. An external producer must emit strict JSON as NDJSON for the cloud path. Snowflake uses native parsing, whose handling of some nonstandard JSON syntax is not assumed equivalent to Python.

An empty or whitespace-only local redemption file gets one RAW diagnostic at row 1, one quarantined document and terminal audit status `REJECTED` with reason `EMPTY_REDEMPTION_FILE`. A valid JSON document with an empty redemption array counts as one valid document and zero transactions.

## Decisions still owned by the source and product teams

- Confirm that the filename represents authoritative source ordering. A late file uses its source event time as a proxy. Same-time payload changes require an explicit upstream revision or a newer authoritative event. File arrival order and checksum are not revisions.
- Confirm whether a distinct business date must be supplied. Today the filename defines the daily business date, and the explicit legacy event is normalized to UTC before deriving its business date.
- Confirm global ID uniqueness, the legacy-to-global crosswalk and any contract that requires uniqueness of Member Name. The warehouse treats legacy namespaces as distinct and reports duplicate names diagnostically.
- Confirm that (case-sensitive partner, transaction ID) defines a redemption and establish who can confirm an authoritative owner. Confirmation never comes from a later conflicting feed alone. Explicitly changing a published owner requires an observed unconflicted event at or above its watermark.
- Confirm active/tier code domains, snapshot versus delta semantics, and the production input size/array expansion and publication SLA. There is no inferred member deletion and no forced choice of a historical membership join.
