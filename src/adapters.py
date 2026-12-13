"""Lossless source occurrences with source-specific date normalization."""

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

from openpyxl import load_workbook

LEGACY = {
    "AUS": {
        "Unique ID": "member_id", "Member Name": "member_name", "Tier Type": "tier_code",
        "Date of Birth": "dob", "Date of Enrollment": "enrollment_date",
        "Date of Flight": "last_flight_date",
    },
    "IND": {
        "ID": "member_id", "Name": "member_name", "DOB": "dob", "TierCode": "tier_code",
        "EnrollmentDate": "enrollment_date", "Individual or Corporate": "member_type",
        "Flight Date": "last_flight_date",
    },
    "USA": {
        "ID": "member_id", "Name": "member_name", "TierCode": "tier_code",
        "EnrollmentDate": "enrollment_date", "FlightDate": "last_flight_date",
    },
}
FIELDS = {
    "member_name", "member_id", "enrollment_date", "last_flight_date", "tier_code",
    "agent_name", "state", "country", "dob", "is_active",
}
INVALID_BYTES = re.compile(r"[\udc80-\udcff]")
FILE_PATTERN = re.compile(r"SKYPOINTS_(MEMBER|REDEMPTION)_(\d{8})_(\d{6})\.(dat|json)")
PRETTY_JSON_LIMIT = 8 * 1024 * 1024


@dataclass(frozen=True)
class FileSpec:
    path: Path
    source: str
    feed: str
    business_date: date
    event_ts: datetime
    checksum: str
    version: str | None = None

    @property
    def file_id(self):
        identity = (self.source, self.feed, self.business_date, self.event_ts, self.checksum)
        return hashlib.sha256(json.dumps(identity, default=str).encode()).hexdigest()

    @classmethod
    def from_path(cls, path: Path, legacy_event: datetime | None = None):
        metadata = daily_file_metadata(path.name)
        if metadata:
            source, feed, event = metadata
        elif path.suffix == ".xlsx" and path.stem.upper() in LEGACY and legacy_event is not None:
            source, feed, event = "LEGACY_" + path.stem.upper(), "members", legacy_event
            if event.tzinfo is not None:
                event = event.astimezone(timezone.utc).replace(tzinfo=None)
        else:
            raise ValueError(f"Unrecognized input or missing legacy event timestamp: {path.name}")
        return cls(path, source, feed, event.date(), event, file_checksum(path))


def daily_file_metadata(name):
    match = FILE_PATTERN.fullmatch(name)
    if not match:
        return None
    kind, day, time, extension = match.groups()
    if (kind, extension) not in {("MEMBER", "dat"), ("REDEMPTION", "json")}:
        raise ValueError("File extension does not match feed")
    event = datetime.strptime(day + time, "%Y%m%d%H%M%S")
    return "SKYPOINTS", kind.lower() + "s", event


def file_checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


@dataclass(frozen=True)
class Record:
    source_row: int
    original: str
    payload: dict | None = None
    error: str | None = None


def member_flat(stream):
    fields = None
    line_number = 0
    for line_number, line in enumerate(stream, 1):
        raw = line.rstrip("\r\n")
        if INVALID_BYTES.search(raw):
            yield Record(line_number, escaped_text(raw), error="INVALID_UTF8")
            continue
        marker, *values = raw.split("|")[1:] if raw.startswith("|") else [""]
        if marker == "H":
            header = [re.sub(r"\s+", "_", value.strip().lower()) for value in values]
            valid = set(header) in (FIELDS, FIELDS | {"post_code"})
            if line_number == 1 and valid and len(header) == len(set(header)):
                fields = header
                continue
            fields = None
            error = "UNEXPECTED_HEADER"
        elif marker != "D":
            error = "UNEXPECTED_RECORD_TYPE"
        elif fields is None:
            error = "MISSING_VALID_HEADER"
        elif len(fields) != len(values):
            error = "DETAIL_FIELD_COUNT"
        else:
            yield Record(line_number, raw, dict(zip(fields, values, strict=True)))
            continue
        yield Record(line_number, raw, error=error)
    if line_number == 0:
        yield Record(1, "", error="EMPTY_MEMBER_FILE")


def legacy_date(value, country, field):
    if isinstance(value, str):
        value = value.strip()
    if value is None or isinstance(value, str) and value.upper() in {"", "NULL"}:
        return None
    try:
        if country == "USA" and type(value) is int and 1_000_000 <= value <= 99_999_999:
            parsed = datetime.strptime(f"{value:08d}", "%m%d%Y").date()
        elif country != "USA" and isinstance(value, date):
            parsed = value
        elif country == "AUS" and isinstance(value, str) and re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value
        ):
            parsed = date.fromisoformat(value)
        else:
            return f"INVALID:{value}"
    except ValueError:
        return f"INVALID:{value}"
    year, month, day = f"{parsed.year:04}", f"{parsed.month:02}", f"{parsed.day:02}"
    return month + day + year if field == "dob" else year + month + day


def legacy_excel(spec):
    country = spec.source.removeprefix("LEGACY_")
    mapping = LEGACY[country]
    book = load_workbook(spec.path, read_only=True, data_only=False)
    try:
        if len(book.worksheets) != 1:
            raise ValueError("Expected exactly one sheet")
        iterator = book.worksheets[0].iter_rows()
        header = tuple(cell.value for cell in next(iterator, ()))
        valid_header = len(header) == len(mapping) and set(header) == set(mapping)
        if not valid_header:
            yield Record(1, json.dumps(header, default=str), error="UNEXPECTED_HEADER")
        for number, cells in enumerate(iterator, 2):
            values = tuple(cell.value for cell in cells)
            if all(value is None for value in values):
                continue
            raw = json.dumps(dict(zip(header, values)), default=str) if valid_header else (
                json.dumps(values, default=str)
            )
            if not valid_header:
                yield Record(number, raw, error="MISSING_VALID_HEADER")
                continue
            normalized = {"country": country}
            for label, cell in zip(header, cells, strict=True):
                field = mapping[label]
                value = cell.value
                if cell.data_type in {"f", "e"} or (field == "member_id" and type(value) is bool):
                    yield Record(number, raw, error=f"INVALID_EXCEL_CELL_{field.upper()}")
                    break
                if field in {"dob", "enrollment_date", "last_flight_date"}:
                    value = legacy_date(value, country, field)
                normalized[field] = value
            else:
                yield Record(number, raw, normalized)
    finally:
        book.close()


def escaped_text(value):
    return value.encode("utf-8", errors="backslashreplace").decode("utf-8")


class DuplicateJSONKey(ValueError):
    pass


def strict_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise DuplicateJSONKey
        result[key] = value
    return result


def reject_json_constant(_token):
    raise ValueError("Non-JSON constant")


def redemption_record(number, raw):
    if INVALID_BYTES.search(raw):
        return Record(number, escaped_text(raw), error="INVALID_UTF8")
    try:
        json.loads(raw, object_pairs_hook=strict_object, parse_constant=reject_json_constant)
    except DuplicateJSONKey:
        return Record(number, raw, error="DUPLICATE_JSON_KEY")
    except (ValueError, RecursionError):
        return Record(number, raw, error="INVALID_JSON")
    return Record(number, raw)


def redemption_documents(stream):
    remaining = PRETTY_JSON_LIMIT
    first = stream.readline(remaining + 1)
    while first and not first.strip() and len(first) <= remaining:
        remaining -= len(first)
        first = stream.readline(remaining + 1)
    if len(first) <= remaining and first.lstrip().startswith("{"):
        try:
            json.loads(first)
        except (ValueError, RecursionError):
            # Accept a small pretty-printed object while keeping NDJSON streaming.
            rest = stream.read(remaining - len(first) + 1)
            if len(first) + len(rest) <= remaining:
                try:
                    document = json.loads(first + rest)
                except (ValueError, RecursionError):
                    pass
                else:
                    if isinstance(document, dict):
                        stream.seek(0)
                        raw_length = PRETTY_JSON_LIMIT - remaining + len(first) + len(rest)
                        yield redemption_record(1, stream.read(raw_length))
                        return
    stream.seek(0)
    has_document = False
    for number, line in enumerate(stream, 1):
        if line.strip():
            has_document = True
            yield redemption_record(number, line.rstrip("\r\n"))
    if not has_document:
        yield Record(1, "", error="EMPTY_REDEMPTION_FILE")


def records(spec):
    if spec.source.startswith("LEGACY_"):
        yield from legacy_excel(spec)
    else:
        with spec.path.open(encoding="utf-8-sig", errors="surrogateescape") as stream:
            if spec.feed == "members":
                yield from member_flat(stream)
            else:
                yield from redemption_documents(stream)
