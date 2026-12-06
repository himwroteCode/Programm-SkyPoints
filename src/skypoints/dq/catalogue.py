"""Data quality rule catalogue (config/dq_rules.yaml) rendered into SQL expressions."""

from __future__ import annotations

from skypoints.config import Config


def rendered_expressions(config: Config, dialect: str) -> dict[str, str]:
    """SQL for the DQ columns of the cleansing views. Filled in by the rule catalogue."""
    empty = "CAST([] AS VARCHAR[])" if dialect == "duckdb" else "ARRAY_CONSTRUCT()"
    return {"member_reject_reason": "CAST(NULL AS VARCHAR)", "member_warnings": empty}
