"""Adapter for the per-country Excel samples (data/sample/excel/*.xlsx) → the member flat-file layout.

The workbooks are not a production input. They use three different layouts, have no Country column and
number their rows 1, 2, 3 instead of carrying member ids, so the adapter:
  * takes the country from the file name (AUS.xlsx → AUS);
  * derives a stable 6-digit member id from the Member Name, the specification's key column, because the
    sheets carry nothing else that identifies a member across files (this is what makes Mike, present in
    USA.xlsx and AUS.xlsx, one member who moved country);
  * writes dates in the specification's formats (YYYYMMDD, DOB as MMDDYYYY), padding integer dates whose
    leading zero was lost (1052022 → 01052022);
  * passes anything it cannot convert through unchanged, so the DQ gate judges it (e.g. '2021-13-13').
Columns outside the specification (Individual or Corporate) are dropped.
"""

from __future__ import annotations

import hashlib
import re
from datetime import date, datetime
from pathlib import Path

from openpyxl import load_workbook

HEADER_MAP = {
    "membername": "MEMBER_NAME",
    "name": "MEMBER_NAME",
    "tiertype": "TIER_CODE",
    "tiercode": "TIER_CODE",
    "dateofbirth": "DOB",
    "dob": "DOB",
    "dateofenrollment": "ENROLLMENT_DATE",
    "enrollmentdate": "ENROLLMENT_DATE",
    "dateofflight": "LAST_FLIGHT_DATE",
    "flightdate": "LAST_FLIGHT_DATE",
}
OUTPUT_COLUMNS = {
    "MEMBER_NAME": "Member_Name",
    "MEMBER_ID": "Member_Id",
    "ENROLLMENT_DATE": "Enrollment_Date",
    "LAST_FLIGHT_DATE": "Last_Flight_Date",
    "TIER_CODE": "Tier_Code",
    "COUNTRY": "Country",
    "DOB": "DOB",
}


def excel_member_id(name: str) -> str:
    """Stable 6-digit id from the normalised name; the leading 9 marks it as derived."""
    digest = hashlib.sha1(name.strip().upper().encode(), usedforsecurity=False).hexdigest()
    return "9" + f"{int(digest, 16) % 100_000:05d}"


def _date(value: object, fmt: str) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime | date):
        return value.strftime(fmt)
    if isinstance(value, int | float) and float(value).is_integer():
        text = f"{int(value):08d}"  # MMDDYYYY stored as a number: the leading zero was lost
        try:
            return datetime.strptime(text, "%m%d%Y").strftime(fmt)
        except ValueError:
            return text
    return str(value).strip()


def _normalise(header: object) -> str:
    return re.sub(r"[^a-z]", "", str(header or "").lower())


def convert_workbook(path: Path) -> list[dict[str, str | None]]:
    """One record per data row, keyed by the member layout's column names."""
    country = path.stem.upper()
    sheet = load_workbook(path, read_only=True, data_only=True).worksheets[0]
    rows = sheet.iter_rows(values_only=True)
    columns = [HEADER_MAP.get(_normalise(h)) for h in next(rows)]
    if "MEMBER_NAME" not in columns:
        raise ValueError(f"{path.name}: no Member Name column in {columns}")
    records = []
    for row in rows:
        values = {col: value for col, value in zip(columns, row, strict=False) if col}
        name = str(values.get("MEMBER_NAME") or "").strip()
        if not name:
            continue
        records.append(
            {
                "MEMBER_NAME": name,
                "MEMBER_ID": excel_member_id(name),
                "ENROLLMENT_DATE": _date(values.get("ENROLLMENT_DATE"), "%Y%m%d"),
                "LAST_FLIGHT_DATE": _date(values.get("LAST_FLIGHT_DATE"), "%Y%m%d"),
                "TIER_CODE": values.get("TIER_CODE"),
                "COUNTRY": country,
                "DOB": _date(values.get("DOB"), "%m%d%Y"),
            }
        )
    return records


def write_member_file(records: list[dict[str, str | None]], target: Path) -> Path:
    """Write records as a pipe-delimited member file with a header record."""
    keys = list(OUTPUT_COLUMNS)
    lines = ["|H|" + "|".join(OUTPUT_COLUMNS[k] for k in keys)]
    lines += ["|D|" + "|".join(str(r.get(k) or "") for k in keys) for r in records]
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return target
