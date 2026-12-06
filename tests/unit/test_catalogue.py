from skypoints.config import load_config
from skypoints.dq.catalogue import load_rules, rendered_expressions

SEVERITIES = {"REJECT", "WARN", "FAIL_FILE", "FAIL_RUN", "SKIP"}
CLASSES = {"AUTO_RETRY", "CONFIG_FIX", "SOURCE_FIX"}


def test_dq_every_rule_is_complete():
    for rule in load_rules(load_config()):
        assert rule.id.startswith("DQ-")
        assert rule.severity in SEVERITIES, rule
        assert rule.level in {"FILE", "ROW", "SET", "CROSS", "RUN"}, rule
        assert rule.description, rule
        if rule.severity == "REJECT":
            assert rule.reject_class in CLASSES, rule


def test_dq4_column_rules_are_generated_from_the_column_spec():
    rules = {(r.id, r.severity, r.column) for r in load_rules(load_config()) if r.column}
    assert ("DQ-1", "REJECT", "MEMBER_NAME") in rules
    assert ("DQ-2", "REJECT", "MEMBER_ID") in rules
    assert ("DQ-3", "REJECT", "ENROLLMENT_DATE") in rules
    assert ("DQ-4", "REJECT", "MEMBER_NAME") in rules  # mandatory column too long
    assert ("DQ-4", "WARN", "AGENT_NAME") in rules  # optional column too long
    assert not any(c == "DOB" and i == "DQ-4" for i, _, c in rules)  # dates are checked by parsing


def test_dq_field_count_is_checked_before_column_rules():
    reason = rendered_expressions(load_config(), "duckdb")["member_reject_reason"]
    assert reason.index("'DQ-14'") < reason.index("'DQ-1'") < reason.index("'DQ-9'")


def test_dq_rules_render_for_both_dialects():
    duck = rendered_expressions(load_config(), "duckdb")["member_warnings"]
    snow = rendered_expressions(load_config(), "snowflake")["member_warnings"]
    assert duck.startswith("list_filter(")
    assert snow.startswith("ARRAY_COMPACT(ARRAY_CONSTRUCT(")
    assert "'DQ-5'" in duck and "'DQ-5'" in snow
