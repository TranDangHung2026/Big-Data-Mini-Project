"""Source-compatible batch metadata and non-destructive raw framing.

Observed schemas: older COMMITTED has batch_timestamp/topology_version only;
newer markers additionally record committed_at and optionally valid.
Observed raw framing: LF JSONL and literal backslash-n between JSON values.
Payload bytes are NEVER rewritten, and an absent commit time is never invented.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib

CONTRACT_VERSION = "R4.1.1-observed-raw-schemas"


def timestamp(value, field):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"COMMITTED.{field} must be a nonempty ISO8601 string with timezone")
    try:
        dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError as exc:
        raise ValueError(f"COMMITTED.{field}: invalid ISO8601 timestamp") from exc
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"COMMITTED.{field} must include timezone")
    return dt.astimezone(timezone.utc)


@dataclass(frozen=True)
class CommitInfo:
    batch_time: datetime
    committed_time: datetime | None

    @property
    def time_recorded(self):
        return self.committed_time is not None

    def audit_fields(self):
        return {
            "marker_schema": "dated_commit" if self.time_recorded else "legacy_marker_without_commit_time",
            "commit_time_recorded": self.time_recorded,
            "committed_at_utc": self.committed_time.isoformat() if self.time_recorded else None,
            "commit_time_basis": "source_committed_at" if self.time_recorded else "not_recorded_in_source",
        }


def parse_commit(meta, *, expected_topology=None, expected_batch=None):
    """Validate recorded fields; absence differs from a present-but-invalid value."""
    if not isinstance(meta, dict):
        raise ValueError("COMMITTED.json must be an object")
    version = meta.get('topology_version')
    if not isinstance(version, str) or not version.strip():
        raise ValueError("COMMITTED.topology_version is missing/invalid")
    if expected_topology is not None and version != expected_topology:
        raise ValueError("COMMITTED.topology_version does not match the selected version")
    if 'batch_timestamp' not in meta:
        raise ValueError("COMMITTED.batch_timestamp is missing")
    batch = timestamp(meta['batch_timestamp'], 'batch_timestamp')
    if expected_batch is not None and batch != expected_batch:
        raise ValueError("Batch folder timestamp and COMMITTED.batch_timestamp disagree")
    # A marker's presence asserts completion, not the (unknown) completion time.
    # In particular do NOT substitute batch time, HTTP time, mtime or wall clock.
    committed = timestamp(meta['committed_at'], 'committed_at') if 'committed_at' in meta else None
    if committed is not None and committed < batch:
        raise ValueError("COMMITTED.committed_at precedes batch_timestamp")
    if 'valid' in meta and (type(meta['valid']) is not int or meta['valid'] < 0):
        raise ValueError("COMMITTED.valid must be a nonnegative integer when supplied")
    return CommitInfo(batch, committed)


class _ScalarRawFrames:
    """Bounded streaming frames, preserving the SHA-256 of all original bytes.

    Split actual LF/CR delimiters and the literal two-byte \\n only OUTSIDE JSON
    strings. Never replace \\n inside a JSON string (e.g. a road name/message).
    Returned frames are parsed separately by the caller's strict JSON decoder;
    invalid records remain errors, never silently converted into observations.
    A frame index is a logical record number, not necessarily a physical line.
    """
    def __init__(self, stream, *, max_record_bytes=1024**2, max_bytes=64*1024**2, chunk_bytes=64*1024):
        if any(type(x) is not int or x < 1 for x in (max_record_bytes, max_bytes, chunk_bytes)):
            raise ValueError("Raw framing limits must be positive integers")
        self.stream = stream
        self.max_record_bytes, self.max_bytes, self.chunk_bytes = max_record_bytes, max_bytes, chunk_bytes
        self.bytes_read = self.records = self.physical_separators = self.escaped_separators = 0
        self.digest = hashlib.sha256()
        self._used = False

    @property
    def framing(self):
        if self.escaped_separators and self.physical_separators:
            return 'mixed_jsonl_and_literal_backslash_n'
        if self.escaped_separators:
            return 'literal_backslash_n_between_records'
        return 'jsonl'

    def __iter__(self):
        if self._used:
            raise RuntimeError("RawFrames is a single-pass reader")
        self._used = True
        buffer = bytearray()
        in_string = escaped = pending_slash = False
        for chunk in iter(lambda: self.stream.read(self.chunk_bytes), b''):
            if not isinstance(chunk, bytes):
                raise TypeError("RawFrames needs a binary stream")
            self.bytes_read += len(chunk)
            if self.bytes_read > self.max_bytes:
                raise ValueError("Raw bytes exceed safety limit")
            self.digest.update(chunk)
            for byte in chunk:
                if pending_slash:
                    pending_slash = False
                    if byte == 110:  # literal backslash + n, outside a string
                        self.escaped_separators += 1
                        if buffer.strip():
                            self.records += 1
                            yield self.records, bytes(buffer)
                        buffer.clear(); in_string = escaped = False
                        continue
                    buffer.append(92)  # not a recognized delimiter: keep, JSON decoder decides
                if byte in (10, 13):  # physical JSONL boundary, even for a malformed line
                    self.physical_separators += 1
                    if buffer.strip():
                        self.records += 1
                        yield self.records, bytes(buffer)
                    buffer.clear(); in_string = escaped = False
                    continue
                if not in_string and byte == 92:
                    pending_slash = True
                    continue
                buffer.append(byte)
                if len(buffer) > self.max_record_bytes:
                    raise ValueError("Raw JSON record exceeds safety limit")
                if in_string:
                    if escaped:
                        escaped = False
                    elif byte == 92:
                        escaped = True
                    elif byte == 34:
                        in_string = False
                elif byte == 34:
                    in_string = True
        if pending_slash:
            buffer.append(92)
        if len(buffer) > self.max_record_bytes:
            raise ValueError("Raw JSON record exceeds safety limit")
        if buffer.strip():
            self.records += 1
            yield self.records, bytes(buffer)

class RawFrames(_ScalarRawFrames):
    """Fast standard-JSONL path; legacy framing retains the exact scalar parser.

    Physical CR/LF splitting runs in C (regex). Only physical lines containing
    literal backslash-n need the string-aware scanner. Original-byte digest,
    record limits and malformed-record behavior are preserved. A single legacy
    physical line is additionally capped at 64 MiB to bound buffering.
    """
    def __iter__(self):
        import io
        import re
        if self._used: raise RuntimeError('RawFrames is a single-pass reader')
        self._used=True
        pending=bytearray()
        def frames(line):
            if b'\\n' not in line:
                if len(line)>self.max_record_bytes:raise ValueError('Raw JSON record exceeds safety limit')
                if line.strip():yield line
            else:
                old=_ScalarRawFrames(io.BytesIO(line),max_record_bytes=self.max_record_bytes,
                                     max_bytes=max(1,len(line)),chunk_bytes=self.chunk_bytes)
                for _,record in old:yield record
                self.escaped_separators+=old.escaped_separators
        for chunk in iter(lambda:self.stream.read(self.chunk_bytes),b''):
            if not isinstance(chunk,bytes):raise TypeError('RawFrames needs a binary stream')
            self.bytes_read+=len(chunk)
            if self.bytes_read>self.max_bytes:raise ValueError('Raw bytes exceed safety limit')
            self.digest.update(chunk)
            pieces=re.split(br'[\r\n]',chunk)
            for part in pieces[:-1]:
                pending.extend(part)
                for value in frames(bytes(pending)):
                    self.records+=1;yield self.records,value
                pending.clear();self.physical_separators+=1
            pending.extend(pieces[-1])
            if len(pending)>max(64*1024*1024,self.max_record_bytes):
                raise ValueError('Single physical legacy line exceeds buffer safety limit')
            if len(pending)>self.max_record_bytes and b'\\n' not in pending:
                raise ValueError('Raw JSON record exceeds safety limit')
        for value in frames(bytes(pending)):
            self.records+=1;yield self.records,value
