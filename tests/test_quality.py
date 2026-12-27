from conftest import small_config

from adp.alerts import alert_message
from adp.quality import failures, run_checks, violations


def loaded(make_env, **config):
    env = make_env(config=small_config(**config) if config else None)
    env.gen.full_load(30)
    env.load()
    return env


def failed(env, severity="error"):
    return [r["check"] for r in failures(run_checks(env.pipe.con, "2025-01-31"), severity)]


def test_clean_data_passes_every_check(make_env):
    env = loaded(make_env)
    assert failed(env) == [] and failed(env, "warning") == []


def test_checks_detect_broken_warehouse_content(make_env):
    env = loaded(make_env)
    env.pipe.con.execute("UPDATE silver.sales SET product_id = 'P999999', net_amount = 0 "
                         "WHERE _key = (SELECT min(_key) FROM silver.sales)")
    assert failed(env) == ["sales_amounts", "known_products"]


def test_missing_and_shrunken_days_raise_warnings(make_env):
    env = loaded(make_env)
    env.pipe.con.execute("DELETE FROM silver.sales WHERE CAST(sold_at AS DATE) = '2025-01-31' "
                         "AND line_no > 1")
    assert failed(env, "warning") == ["daily_volume"]
    env.pipe.con.execute("DELETE FROM silver.sales WHERE CAST(sold_at AS DATE) = '2025-01-31'")
    assert "freshness" in failed(env, "warning")


def test_gate_names_the_broken_rule():
    rows = [{"quantity": -1, "unit_price": 2, "product_id": "P1"},
            {"quantity": "x", "unit_price": 2, "product_id": ""}]
    assert violations("sales", rows) == ["quantity must be positive, 2 rows",
                                         "product_id is required, 1 rows"]


def test_alert_only_when_a_person_is_needed():
    clean = {"at": "t", "status": "ok", "through": "2025-01-01", "wrong": 0, "issues": []}
    assert alert_message([]) == "" and alert_message([clean]) == ""
    recovered = {**clean, "rejected": 2}
    assert alert_message([recovered]) == ""
    warning = {**clean, "issues": [{"check": "daily_volume", "severity": "warning", "failed": 1}]}
    assert "warnings" in alert_message([warning])
    broken = {"at": "t", "status": "failed", "error": "OSError"}
    assert "failed" in alert_message([clean, broken]) and "OSError" in alert_message([broken])
