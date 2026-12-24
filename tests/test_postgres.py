"""Needs a disposable database: the test drops and recreates the `oms` schema."""

import os

import pytest

from adp.reconcile import is_clean, reconcile

DSN = os.environ.get("ADP_PG_TEST_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ADP_PG_TEST_DSN is not set")


def test_change_data_capture_from_postgres(make_env):
    env = make_env(dsn=DSN)
    env.gen.full_load(20)
    env.load()
    env.gen.next("week", 2)
    env.load()
    report = reconcile(env.gen, env.pipe)
    assert is_clean(report), report
    assert env.scalar("SELECT count(*) FROM silver.online_orders WHERE status = 'delivered'") > 0
    env.pipe.reset_watermarks()
    assert env.pipe.load_postgres(DSN) == 0
