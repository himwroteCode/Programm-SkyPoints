"""Member profile flat file → Bronze rows.

Locally this stands in for `COPY INTO BRONZE.MEMBER_PROFILE_RAW` (sql/snowflake/10_load_bronze.sql): every
line is kept as received, values stay strings, and only file-level problems stop the file. Row-level
problems are judged later, in SQL, by the DQ gate.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

from skypoints.config import MemberLayout


class FileRejected(Exception):
    """A file-level rule failed: the whole file is rejected (severity FAIL_FILE)."""

    def __init__(self, rule_id: str, detail: str) -> None:
        super().__init__(f"{rule_id}: {detail}")
        self.rule_id = rule_id
        self.detail = detail


@dataclass(frozen=True)
class BronzeRow:
    line_no: int
    record_type: str
    raw_line: str
    field_count: int
    values: dict[str, str | None] = field(default_factory=dict)


@dataclass(frozen=True)
class ParsedFile:
    source_file: str
    feed_date: date
    file_ts: str | None
    header: tuple[str, ...]
    rows: tuple[BronzeRow, ...]
    expected_rows: int | None
    warnings: tuple[str, ...]

    @property
    def detail_rows(self) -> int:
        return sum(1 for r in self.rows if r.record_type == "D")


def _normalise(name: str) -> str:
    return re.sub(r"[\s_]+", "", name).lower()


def parse_file_name(name: str, pattern: str) -> tuple[date, str | None] | None:
    match = re.match(pattern, name)
    if not match:
        return None
    feed_date = datetime.strptime(match.group("feed_date"), "%Y%m%d").date()
    return feed_date, match.groupdict().get("file_ts")


def split_line(line: str, delimiter: str) -> list[str]:
    """`|D|a|b` → ['D', 'a', 'b']: every line starts with the delimiter, so the first field is empty."""
    fields = line.split(delimiter)
    if fields and fields[0] == "":
        fields = fields[1:]
    return fields


def _map_header(header: list[str], layout: MemberLayout) -> tuple[dict[int, str], list[str]]:
    lookup = {_normalise(h): col.name for col in layout.columns for h in (col.name, *col.headers)}
    mapping: dict[int, str] = {}
    warnings: list[str] = []
    for index, name in enumerate(header):
        column = lookup.get(_normalise(name))
        if column is None:
            warnings.append(f"DQ-13: unknown header column {name!r} kept in Bronze RAW_LINE only")
        else:
            mapping[index] = column
    present = set(mapping.values())
    missing_mandatory = [c.name for c in layout.columns if c.mandatory and c.name not in present]
    if missing_mandatory:
        raise FileRejected("DQ-13", f"header has no mandatory column(s) {', '.join(missing_mandatory)}")
    warnings += [
        f"DQ-13: header has no optional column {c.name}; loaded as NULL"
        for c in layout.columns
        if not c.mandatory and c.name not in present
    ]
    return mapping, warnings


def parse_member_file(path: Path, layout: MemberLayout, feed_date: date | None = None) -> ParsedFile:
    named = parse_file_name(path.name, layout.file_name_pattern)
    if feed_date is None:
        if named is None:
            raise FileRejected("DQ-12", f"file name {path.name!r} does not match {layout.file_name_pattern}")
        feed_date = named[0]
    file_ts = named[1] if named else None

    lines = [
        (no, line.rstrip("\r\n"))
        for no, line in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), start=1)
        if line.strip()
    ]
    if not lines:
        raise FileRejected("DQ-12", "file is empty")

    first_no, first_line = lines[0]
    header_fields = split_line(first_line, layout.delimiter)
    if header_fields[0].strip() != layout.header_type:
        raise FileRejected("DQ-12", f"line {first_no} is not a header record")
    header = tuple(h.strip() for h in header_fields[1:])
    mapping, warnings = _map_header(list(header), layout)

    rows: list[BronzeRow] = [BronzeRow(first_no, layout.header_type, first_line, len(header))]
    expected_rows: int | None = None
    for no, line in lines[1:]:
        fields = split_line(line, layout.delimiter)
        record_type, data = fields[0].strip(), fields[1:]
        if record_type == layout.header_type:
            raise FileRejected("DQ-12", f"second header record on line {no}")
        values: dict[str, str | None] = {}
        if record_type == layout.detail_type:
            values = {col.name: None for col in layout.columns}
            for index, column in mapping.items():
                values[column] = data[index] if index < len(data) else None
        elif record_type == layout.trailer_type:
            expected_rows = int(data[0]) if data and data[0].strip().isdigit() else None
        rows.append(BronzeRow(no, record_type, line, len(data), values))

    parsed = ParsedFile(str(path.name), feed_date, file_ts, header, tuple(rows), expected_rows, tuple(warnings))
    if expected_rows is not None and expected_rows != parsed.detail_rows:
        raise FileRejected("DQ-12", f"trailer says {expected_rows} rows, file has {parsed.detail_rows}")
    return parsed
