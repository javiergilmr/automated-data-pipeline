import dataclasses

import pytest

from adp.api import local_api
from adp.config import load_config
from adp.delivery import Generator, Workspace
from adp.pipeline import Pipeline


def small_config(**overrides):
    """A tiny world with no random batch faults, so each test injects what it needs."""
    base = load_config()
    values = {
        "world": {**base.world, "customers": 150, "products": 200, "stores": 4,
                  "baskets_per_day": 20},
        "rates": {**base.rates, "late": 0.1, "sale_update": 0.05, "sale_delete": 0.02,
                  "customer_change": 0.02, "price_change": 0.02},
        "batch_faults": {"duplicate": 0.0, "missing_file": 0.0, "corrupted_file": 0.0,
                         "invalid_values": 0.0,
                         "out_of_order": True},
        "schema_evolution": {"date": "2025-01-20"},
        "inject": [],
    }
    return dataclasses.replace(base, **{**values, **overrides})


class Env:
    def __init__(self, root, config, dsn=None):
        self.cfg, self.ws, self.dsn = config, Workspace(root), dsn
        self.gen = Generator(config, self.ws, dsn)
        self.pipe = Pipeline(self.ws)

    def load(self):
        results = self.pipe.load_files()
        with local_api(self.ws.api_feed) as url:
            self.pipe.load_api(url)
        if self.dsn:
            self.pipe.load_postgres(self.dsn)
        return results

    def scalar(self, sql):
        return self.pipe.con.execute(sql).fetchone()[0]


@pytest.fixture
def make_env(tmp_path):
    created = []

    def build(name="ws", config=None, dsn=None):
        env = Env(tmp_path / name, config or small_config(), dsn)
        created.append(env)
        return env

    yield build
    for env in created:
        env.pipe.close()
