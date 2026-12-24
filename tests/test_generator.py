import pytest
from conftest import small_config

from adp.delivery import period_end
from adp.world import World


def landing_bytes(env):
    return {p.relative_to(env.ws.landing).as_posix(): p.read_bytes()
            for p in sorted(env.ws.landing.rglob("*")) if p.is_file()}


def test_same_config_produces_identical_bytes(make_env):
    first, second = make_env("a"), make_env("b")
    for env in (first, second):
        env.gen.full_load(20)
        env.gen.next("day", 3)
    assert landing_bytes(first) == landing_bytes(second)
    assert first.ws.api_feed.read_bytes() == second.ws.api_feed.read_bytes()


def test_new_periods_never_rewrite_history(make_env):
    env = make_env()
    env.gen.full_load(20)
    before = landing_bytes(env)
    env.gen.next("week")
    after = landing_bytes(env)
    assert len(after) > len(before)
    assert all(after[name] == content for name, content in before.items())


@pytest.mark.parametrize(("start", "grain", "end"), [
    ("2025-01-01", "day", "2025-01-01"),
    ("2025-01-01", "week", "2025-01-05"),
    ("2025-01-06", "week", "2025-01-12"),
    ("2025-02-10", "month", "2025-02-28"),
    ("2025-12-31", "month", "2025-12-31"),
])
def test_periods_align_with_the_calendar(start, grain, end):
    config = small_config()
    assert config.date_of(period_end(config, config.day_of(start), grain)).isoformat() == end


def test_world_contains_the_controlled_scenarios():
    world = World(small_config())
    records = [(day, r) for day in range(30) for r in world.records(day)]
    assert any(r.op == "I" and r.arrival > day for day, r in records), "late arrivals"
    assert any(r.op == "U" and r.entity == "sales" for _, r in records), "updates"
    assert any(r.op == "D" and r.entity == "sales" for _, r in records), "deletes"
    assert any(r.op == "U" and r.entity == "customers" for _, r in records), "history"
    # A correction can reach the warehouse before the (late) original it corrects.
    arrivals = {(r.entity, r.key, r.version): r.arrival for _, r in records}
    assert any(version == 2 and arrival < arrivals[(entity, key, 1)]
               for (entity, key, version), arrival in arrivals.items()), "out of order"


def test_guardrails(make_env):
    env = make_env()
    with pytest.raises(RuntimeError, match="full load"):
        env.gen.next()
    env.gen.full_load(5)
    with pytest.raises(RuntimeError, match="already delivered"):
        env.gen.full_load(6)
    with pytest.raises(ValueError, match="within the delivered"):
        env.gen.backfill("pos", 0, 99)
    changed = make_env("ws", small_config(inject=[{"date": "2025-01-09", "source": "pos",
                                                   "fault": "duplicate"}]))
    with pytest.raises(RuntimeError, match="Configuration changed"):
        changed.gen.next()
