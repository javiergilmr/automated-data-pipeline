import pytest
from conftest import small_config

from adp.api import fetch_page, local_api
from adp.pipeline import SimulatedCrash
from adp.reconcile import is_clean, reconcile


def assert_reconciled(env):
    report = reconcile(env.gen, env.pipe)
    assert is_clean(report), report


def test_full_then_incremental_at_every_grain(make_env):
    env = make_env()
    env.gen.full_load(14)
    env.load()
    assert_reconciled(env)
    for grain in ("day", "day", "week", "month"):
        env.gen.next(grain)
        env.load()
        assert_reconciled(env)


def test_result_does_not_depend_on_how_history_was_delivered(make_env):
    stepwise, at_once = make_env("a"), make_env("b")
    stepwise.gen.full_load(9)
    stepwise.gen.next("day", 21)
    at_once.gen.full_load(30)
    for env in (stepwise, at_once):
        env.load()
    assert stepwise.pipe.current_state() == at_once.pipe.current_state()


@pytest.mark.parametrize("fault", ["missing_file", "corrupted_file", "invalid_values"])
@pytest.mark.parametrize("source", ["erp", "pos", "crm", "csv"])
def test_broken_batch_is_rejected_then_recovered(make_env, source, fault):
    inject = [{"date": "2025-01-12", "source": source, "fault": fault}]
    env = make_env(config=small_config(inject=inject))
    env.gen.full_load(9)
    env.load()
    env.gen.next("week")
    rejected = [r for r in env.load() if r["status"] == "rejected"]
    assert [r["batch_id"].split("-")[0] for r in rejected] == [source]
    assert rejected[0]["rows_new"] == 0
    env.gen.redeliver(rejected[0]["batch_id"])
    env.load()
    assert env.pipe.unresolved() == []
    assert_reconciled(env)


def test_duplicate_batch_is_skipped(make_env):
    inject = [{"date": "2025-01-11", "source": "pos", "fault": "duplicate"}]
    env = make_env(config=small_config(inject=inject))
    env.gen.full_load(9)
    env.gen.next("day")
    statuses = [r["status"] for r in env.load() if r["batch_id"].startswith("pos-incremental")]
    assert statuses == ["loaded", "duplicate"]
    assert_reconciled(env)


def test_crash_rolls_back_the_whole_delivery(make_env):
    env = make_env()
    env.gen.full_load(9)
    with pytest.raises(SimulatedCrash):
        env.pipe.load_files(fail_after=1)
    assert env.scalar("SELECT count(*) FROM bronze.records") == 0
    assert env.scalar("SELECT count(*) FROM meta.deliveries") == 0
    env.load()
    assert_reconciled(env)


def test_reprocessing_is_idempotent(make_env):
    env = make_env()
    env.gen.full_load(20)
    env.gen.next("day", 3)
    env.load()
    state = env.pipe.current_state()
    rows = env.scalar("SELECT count(*) FROM bronze.records")
    audit = env.pipe.con.execute("SELECT * FROM meta.deliveries ORDER BY delivery").fetchall()
    env.pipe.reset_watermarks()
    replayed = env.pipe.replay("2025-01-01", "2025-12-31")
    env.load()
    assert replayed and sum(r["rows_new"] for r in replayed) == 0
    assert env.scalar("SELECT count(*) FROM bronze.records") == rows
    assert env.pipe.current_state() == state
    assert env.pipe.con.execute(
        "SELECT * FROM meta.deliveries ORDER BY delivery").fetchall() == audit


def test_backfill_repairs_lost_data(make_env):
    env = make_env()
    env.gen.full_load(30)
    env.load()
    assert env.pipe.purge("sales", "2025-01-05", "2025-01-11") > 0
    assert not is_clean(reconcile(env.gen, env.pipe))
    env.gen.backfill("pos", 4, 10)
    env.load()
    assert_reconciled(env)


def test_schema_evolution_is_absorbed(make_env):
    env = make_env()
    env.gen.full_load(9)
    env.load()
    assert env.scalar("SELECT count(payment_method) FROM silver.sales") == 0
    assert env.scalar("SELECT count(postal_code) = count(*) FROM silver.customers")
    env.gen.next("month")
    env.load()
    assert env.scalar("SELECT count(payment_method) FROM silver.sales") > 0
    assert env.scalar("SELECT count(postal_code) = count(*) FROM silver.customers")
    assert env.scalar("SELECT count(*) FROM meta.schema_fields WHERE schema_version = 2") == 4


def test_history_and_gold_models(make_env):
    env = make_env()
    env.gen.full_load(40)
    env.load()
    assert env.scalar("SELECT count(*) FROM silver.customers_history WHERE NOT is_current") > 0
    assert env.scalar(
        "SELECT count(*) FROM silver.customers_history WHERE valid_to < valid_from") == 0
    assert env.scalar("SELECT count(*) FROM silver.customers_history WHERE is_current") == \
        env.scalar("SELECT count(*) FROM silver.customers")
    assert env.scalar("SELECT sum(net_sales) FROM gold.daily_sales") == \
        env.scalar("SELECT sum(net_amount) FROM silver.sales")


def test_api_client_retries_transient_failures(make_env):
    env = make_env()
    env.gen.full_load(5)
    with local_api(env.ws.api_feed, failure_rate=0.5) as url:
        assert env.pipe.load_api(url) > 0
        assert env.pipe.load_api(url) == 0
        assert fetch_page(url, 0, limit=10)["has_more"]


def test_corrected_sales_stay_on_the_day_they_were_sold(make_env):
    env = make_env()
    env.gen.full_load(30)
    env.load()
    assert env.scalar("SELECT count(*) FROM silver.sales WHERE _version > 1") > 0
    # The transaction id embeds the business day: T<day>-<number>.
    assert env.scalar(
        "SELECT count(*) FROM silver.sales WHERE CAST(sold_at AS DATE) <> "
        "DATE '2025-01-01' + CAST(substr(transaction_id, 2, 5) AS INTEGER)") == 0
    assert env.scalar("SELECT max(sales_date) <= DATE '2025-01-31' FROM gold.daily_sales")


def test_business_breakdowns_add_up_to_total_sales(make_env):
    env = make_env(config=small_config(rates={**small_config().rates, "customer_delete": 0.01,
                                              "product_delete": 0.01}))
    env.gen.full_load(30)
    env.load()
    total = env.scalar("SELECT sum(net_amount) FROM silver.sales")
    for view in ("sales_by_department", "sales_by_segment"):
        assert env.scalar(f"SELECT sum(net_sales) FROM gold.{view}") == total
    assert env.scalar("SELECT count(*) FROM gold.sales_by_department "
                      "WHERE department = 'UNKNOWN'") == 0
    assert env.scalar("SELECT count(*) FROM gold.sales_by_segment WHERE segment = 'unknown'") == 0
