"""Loads the YAML configuration in config/: column layout, countries, rules and business parameters."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(os.environ.get("SKYPOINTS_HOME", Path(__file__).resolve().parents[2]))
CONFIG_DIR = PROJECT_ROOT / "config"
SQL_DIR = PROJECT_ROOT / "sql"


@dataclass(frozen=True)
class Column:
    name: str
    headers: tuple[str, ...]
    position: int
    type: str
    length: int | None
    mandatory: bool
    format: str | None = None
    null_rule: str | None = None
    spec_key: bool = False
    business_key: bool = False


@dataclass(frozen=True)
class MemberLayout:
    delimiter: str
    file_name_pattern: str
    header_type: str
    detail_type: str
    trailer_type: str
    columns: tuple[Column, ...]

    def column(self, name: str) -> Column:
        return next(c for c in self.columns if c.name == name)


@dataclass(frozen=True)
class Country:
    code: str
    name: str
    table: str
    aliases: tuple[str, ...]
    enabled: bool = True


@dataclass(frozen=True)
class Config:
    member_layout: MemberLayout
    countries: tuple[Country, ...]
    params: dict[str, Any] = field(default_factory=dict)
    dq_rules: tuple[dict[str, Any], ...] = ()


def _read_yaml(name: str, config_dir: Path) -> Any:
    path = config_dir / name
    if not path.exists():
        return None
    with path.open(encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _layout(raw: dict[str, Any]) -> MemberLayout:
    columns = tuple(
        Column(
            name=c["name"],
            headers=tuple(c["headers"]),
            position=c["position"],
            type=c["type"],
            length=c.get("length"),
            mandatory=bool(c["mandatory"]),
            format=c.get("format"),
            null_rule=c.get("null_rule"),
            spec_key=bool(c.get("spec_key", False)),
            business_key=bool(c.get("business_key", False)),
        )
        for c in raw["columns"]
    )
    types = raw["record_types"]
    return MemberLayout(
        delimiter=raw["delimiter"],
        file_name_pattern=raw["file_name_pattern"],
        header_type=types["header"],
        detail_type=types["detail"],
        trailer_type=types["trailer"],
        columns=columns,
    )


@cache
def load_config(config_dir: Path = CONFIG_DIR) -> Config:
    countries = _read_yaml("countries.yaml", config_dir) or {"countries": []}
    return Config(
        member_layout=_layout(_read_yaml("member_layout.yaml", config_dir)),
        countries=tuple(
            Country(
                code=c["code"],
                name=c["name"],
                table=c["table"],
                aliases=tuple(a.upper() for a in c["aliases"]),
                enabled=bool(c.get("enabled", True)),
            )
            for c in countries["countries"]
        ),
        params=_read_yaml("pipeline.yaml", config_dir) or {},
        dq_rules=tuple((_read_yaml("dq_rules.yaml", config_dir) or {}).get("rules", [])),
    )
