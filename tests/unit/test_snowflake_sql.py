"""sql/snowflake/ is rendered from sql/snowflake/templates/ and config/: it must never drift from either."""

import re

from skypoints.config import SQL_DIR, load_config
from skypoints.dq.catalogue import load_rules
from skypoints.snowflake import TEMPLATE_DIR, render_all

OUT_DIR = SQL_DIR / "snowflake"


def test_snowflake_files_are_in_step_with_templates_and_config():
    rendered = render_all(load_config())
    assert set(rendered) == {p.name for p in OUT_DIR.glob("*.sql")}
    stale = [name for name, text in rendered.items() if (OUT_DIR / name).read_text(encoding="utf-8") != text]
    assert stale == [], f"run `skypoints sql render` to refresh {stale}"


def test_snowflake_files_have_no_placeholders_left():
    for path in OUT_DIR.glob("*.sql"):
        assert "{{" not in path.read_text(encoding="utf-8"), path.name


def test_every_template_is_rendered():
    assert {p.name for p in TEMPLATE_DIR.glob("*.sql")} <= set(render_all(load_config()))


def test_snowflake_views_carry_every_row_rule():
    views = (OUT_DIR / "20_silver_views.sql").read_text(encoding="utf-8")
    for rule in load_rules(load_config()):
        if rule.fails_when:
            assert f"'{rule.id}'" in views, rule.id


def test_snowflake_seed_lists_every_country_and_rule():
    seed = (OUT_DIR / "06_seed_config.sql").read_text(encoding="utf-8")
    config = load_config()
    for country in config.countries:
        assert f"'{country.table}'" in seed
    assert len(re.findall(r"^SELECT '(DQ-\d+)'", seed, re.MULTILINE)) == len(load_rules(config))


def test_snowflake_dialect_uses_snowflake_functions():
    views = (OUT_DIR / "20_silver_views.sql").read_text(encoding="utf-8")
    assert "TRY_TO_DATE(" in views and "ARRAY_CONSTRUCT(" in views
    assert "try_strptime" not in views and "list_filter" not in views


def test_render_writes_every_file_then_reports_no_change(tmp_path):
    from skypoints.snowflake import write_all

    config = load_config()
    assert sorted(write_all(config, tmp_path)) == sorted(render_all(config))
    assert write_all(config, tmp_path) == []
