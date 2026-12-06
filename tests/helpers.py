"""Small builders shared by the integration tests."""

from __future__ import annotations

from datetime import date

HEADER = "|H|Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|Agent_Name|State|Country|DOB|Is_Active"


def member_line(
    name: str = "Elena",
    member_id: str = "223457",
    enrolled: str = "20101012",
    last_flight: str = "20121013",
    tier: str = "GLD",
    agent: str = "Sam",
    state: str = "CA",
    country: str = "USA",
    dob: str = "03051985",
    active: str = "A",
) -> str:
    return f"|D|{name}|{member_id}|{enrolled}|{last_flight}|{tier}|{agent}|{state}|{country}|{dob}|{active}"


def member_file(*lines: str) -> str:
    return "\n".join([HEADER, *lines]) + "\n"


def file_name(feed_date: date, prefix: str = "members", ext: str = "txt") -> str:
    return f"{prefix}_{feed_date:%Y%m%d}_09000000.{ext}"
