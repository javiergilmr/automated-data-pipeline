"""Compare the warehouse with the generator's ground truth."""

from __future__ import annotations

from .delivery import Generator
from .pipeline import Pipeline


def reconcile(generator: Generator, pipeline: Pipeline) -> list[dict]:
    state = generator.state()
    expected = generator.world.expected_state(state.last_day)
    actual = pipeline.current_state()
    if not state.postgres:
        expected.pop("online_orders")
    report = []
    for entity, truth in expected.items():
        loaded = actual[entity]
        report.append({
            "entity": entity,
            "expected": len(truth),
            "actual": len(loaded),
            "missing": len(truth.keys() - loaded.keys()),
            "unexpected": len(loaded.keys() - truth.keys()),
            "stale": sum(1 for k in truth.keys() & loaded.keys() if truth[k] != loaded[k]),
        })
    return report


def is_clean(report: list[dict]) -> bool:
    return all(r["missing"] == r["unexpected"] == r["stale"] == 0 for r in report)
