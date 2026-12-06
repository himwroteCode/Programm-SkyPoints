"""Redemption JSON feed → Bronze rows (one per member object).

Accepts NDJSON (one member object per line, the format to use at scale), a JSON array of member objects,
or a single object (the specification's sample). A malformed NDJSON line is kept with PAYLOAD NULL so the DQ
gate can reject it (DQ-20) while the rest of the file loads.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

from skypoints.ingest.flat_file import FileRejected

FILE_NAME_PATTERN = r"^redemptions_(?P<feed_date>\d{8})_(?P<file_ts>\d{8})\.(?:json|ndjson)$"


@dataclass(frozen=True)
class JsonRow:
    line_no: int
    payload: str | None  # canonical JSON text of the member object; None when malformed
    raw_text: str


@dataclass(frozen=True)
class ParsedJson:
    source_file: str
    feed_date: date
    rows: tuple[JsonRow, ...]


def _row(line_no: int, text: str) -> JsonRow:
    try:
        value = json.loads(text)
    except json.JSONDecodeError:
        return JsonRow(line_no, None, text)
    return _object_row(line_no, value, text)


def _object_row(line_no: int, value: object, raw: str) -> JsonRow:
    if not isinstance(value, dict):
        return JsonRow(line_no, None, raw)
    return JsonRow(line_no, json.dumps(value), raw)


def parse_redemption_file(path: Path, feed_date: date | None = None) -> ParsedJson:
    match = re.match(FILE_NAME_PATTERN, path.name)
    if feed_date is None:
        if not match:
            raise FileRejected("DQ-12", f"file name {path.name!r} does not match {FILE_NAME_PATTERN}")
        feed_date = datetime.strptime(match.group("feed_date"), "%Y%m%d").date()

    text = path.read_text(encoding="utf-8-sig")
    stripped = text.strip()
    if stripped.startswith("["):
        try:
            items = json.loads(stripped)
        except json.JSONDecodeError as err:
            raise FileRejected("DQ-20", f"JSON array does not parse: {err}") from err
        rows = [_object_row(i, item, json.dumps(item)) for i, item in enumerate(items, start=1)]
    else:
        try:  # a single (possibly pretty-printed) object
            rows = [_object_row(1, json.loads(stripped), stripped)] if stripped else []
        except json.JSONDecodeError:  # NDJSON: one object per line
            rows = [_row(no, line.strip()) for no, line in enumerate(text.splitlines(), start=1) if line.strip()]
    return ParsedJson(path.name, feed_date, tuple(rows))
