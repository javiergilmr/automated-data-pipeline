"""Configuration loading."""

from __future__ import annotations

import hashlib
import json
import tomllib
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = ROOT / "config" / "default.toml"
DEFAULT_PROFILE = ROOT / "config" / "reference_profile.json"

GRAINS = ("day", "week", "month")


@dataclass(frozen=True)
class Config:
    world: dict
    rates: dict
    batch_faults: dict
    schema_evolution: dict
    inject: list
    grain: str
    profile: dict

    @property
    def seed(self) -> int:
        return self.world["seed"]

    @property
    def start_date(self) -> date:
        return date.fromisoformat(self.world["start_date"])

    def day_of(self, value: str | date) -> int:
        """Day index (0 = start_date) of a calendar date."""
        value = date.fromisoformat(value) if isinstance(value, str) else value
        return (value - self.start_date).days

    def date_of(self, day: int) -> date:
        return self.start_date + timedelta(days=day)

    def fingerprint(self) -> str:
        """Identifies everything that influences generated content."""
        payload = [self.world, self.rates, self.batch_faults, self.schema_evolution,
                   self.inject, self.profile]
        return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]


def load_config(path: Path | str = DEFAULT_CONFIG,
                profile_path: Path | str = DEFAULT_PROFILE) -> Config:
    raw = tomllib.loads(Path(path).read_text(encoding="utf-8"))
    grain = raw.get("delivery", {}).get("grain", "day")
    if grain not in GRAINS:
        raise ValueError(f"delivery.grain must be one of {GRAINS}, got {grain!r}")
    return Config(
        world=raw["world"],
        rates=raw["rates"],
        batch_faults=raw["batch_faults"],
        schema_evolution=raw["schema_evolution"],
        inject=raw.get("inject", []),
        grain=grain,
        profile=json.loads(Path(profile_path).read_text(encoding="utf-8")),
    )
