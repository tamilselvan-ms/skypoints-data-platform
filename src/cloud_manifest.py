"""Authenticate provenance assertions from the approved immutable-landing producer."""

import hashlib
import hmac
import json
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path

from src.adapters import FileSpec, daily_file_metadata, strict_object

SAFE_PATH = re.compile(r"[A-Za-z0-9_./=+-]+")
SHA256 = re.compile(r"[0-9a-f]{64}")
LANDING_PREFIX = re.compile(r"s3://[a-z0-9][a-z0-9.-]+/[A-Za-z0-9_/=+-]+/")
IMMUTABILITY_CONTRACT = "conditional-create-no-delete-v1"


@dataclass(frozen=True)
class ManifestFile:
    path: str
    staged_name: str
    file: FileSpec
    physical_records: int

    @classmethod
    def from_dict(cls, row, *, version_required):
        path, staged_name, sha = row["path"], row["staged_name"], row["sha256"]
        if (
            not SAFE_PATH.fullmatch(path)
            or any(part in {"", ".", ".."} for part in path.split("/"))
        ):
            raise ValueError("Invalid relative COPY path")
        if not isinstance(staged_name, str) or not staged_name.strip():
            raise ValueError("Staged filename is required")
        if not version_required and staged_name != path:
            raise ValueError("Internal staged filename must equal the relative COPY path")
        if not SHA256.fullmatch(sha):
            raise ValueError("Expected lowercase SHA-256")
        version = row.get("version")
        if version_required and (not isinstance(version, str) or version.strip() in {"", "null"}):
            raise ValueError("S3 manifest requires an immutable object version")
        if version is not None and not isinstance(version, str):
            raise ValueError("Object version must be text")
        logical_name = Path(path).name.removesuffix(".gz")
        metadata = daily_file_metadata(logical_name)
        if not metadata:
            raise ValueError("Expected a standard daily feed filename")
        source, feed, event = metadata
        physical = row["physical_records"]
        if type(physical) is not int or physical < 1:
            raise ValueError("Expected a positive physical record count")
        spec = FileSpec(Path(logical_name), source, feed, event.date(), event, sha, version)
        return cls(path, staged_name, spec, physical)


@dataclass(frozen=True)
class VerifiedS3Manifest:
    files: tuple[ManifestFile, ...]
    prefix: str
    producer: str
    manifest_hash: str


def read_signing_key(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        details = os.fstat(stream.fileno())
        if (not stat.S_ISREG(details.st_mode) or details.st_uid != os.geteuid()
                or stat.S_IMODE(details.st_mode) & 0o077):
            raise ValueError("Manifest key must be a private, owner-controlled file")
        key = stream.read(4097)
    if not 32 <= len(key) <= 4096:
        raise ValueError("Manifest key must contain 32 to 4096 raw bytes")
    return key


def verify_s3_manifest(text, *, key, prefix, producer):
    if not LANDING_PREFIX.fullmatch(prefix) or not producer.strip() or len(key) < 32:
        raise ValueError("Configure the trusted S3 prefix, producer and manifest key")
    envelope = json.loads(text, object_pairs_hook=strict_object)
    if not isinstance(envelope, dict) or set(envelope) != {"manifest", "hmac_sha256"}:
        raise ValueError("Expected an authenticated S3 manifest envelope")
    manifest, signature = envelope["manifest"], envelope["hmac_sha256"]
    canonical = json.dumps(
        manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")
    expected = hmac.digest(key, canonical, "sha256").hex()
    if not isinstance(signature, str) or not hmac.compare_digest(signature.encode(), expected.encode()):
        raise ValueError("S3 manifest authentication failed")
    if not isinstance(manifest, dict) or (
        manifest.get("schema_version") != 1 or manifest.get("producer") != producer
        or manifest.get("stage_url") != prefix
        or manifest.get("immutability") != IMMUTABILITY_CONTRACT
        or not isinstance(manifest.get("files"), list) or not manifest["files"]
    ):
        raise ValueError("S3 manifest does not meet the configured provenance contract")
    files = tuple(ManifestFile.from_dict(row, version_required=True) for row in manifest["files"])
    landing_key = prefix.removeprefix("s3://").split("/", 1)[1]
    for item in files:
        if Path(item.path).parent.name != f"sha256={item.file.checksum}":
            raise ValueError("S3 paths must be content-addressed by the attested SHA-256")
        if item.staged_name not in (landing_key + item.path, prefix + item.path):
            raise ValueError("S3 staged filename must identify the same bucket object as the COPY path")
    return VerifiedS3Manifest(files, prefix, producer, hashlib.sha256(canonical).hexdigest())


def verify_stage_location(db, manifest):
    rows = db.execute("describe stage raw.s3_landing").fetchall()
    stage_urls = []
    for parent, name, _, value, _ in rows:
        if parent == "STAGE_LOCATION" and name == "URL" and isinstance(value, str):
            stage_urls = json.loads(value) if value.startswith("[") else [value]
    if stage_urls != [manifest.prefix]:
        raise ValueError("Snowflake stage URL does not match the authenticated landing prefix")
