"""Turn world records into source-system deliveries (files, API feed, OLTP writes)."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import shutil
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path

from .config import GRAINS, Config
from .contracts import to_source_schema
from .world import ENTITIES, FILE_SOURCES, SOURCES, Record, World

META = ("op", "version", "event_time")
# What a faulty source system writes into the first rows of each file.
BAD_VALUES = {"sales": ("quantity", -1), "products": ("unit_price", 0),
              "customers": ("email", "unknown"), "coupon_redemptions": ("customer_id", "")}


@dataclass
class Workspace:
    root: Path

    def __post_init__(self):
        self.root = Path(self.root)

    @property
    def landing(self) -> Path:
        return self.root / "landing"

    @property
    def api_feed(self) -> Path:
        return self.root / "api_store" / "loyalty_events.jsonl"

    @property
    def state_file(self) -> Path:
        return self.root / "state.json"

    @property
    def warehouse(self) -> Path:
        return self.root / "warehouse.duckdb"


@dataclass
class State:
    fingerprint: str
    postgres: bool
    last_day: int = -1
    seq: int = 0
    batches: dict = field(default_factory=dict)


def period_end(config: Config, first: int, grain: str) -> int:
    """Last day of the calendar day/ISO week/month that contains day `first`."""
    if grain not in GRAINS:
        raise ValueError(f"grain must be one of {GRAINS}, got {grain!r}")
    start = config.date_of(first)
    if grain == "day":
        return first
    if grain == "week":
        return first + 6 - start.weekday()
    next_month = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
    return config.day_of(next_month) - 1


class Generator:
    def __init__(self, config: Config, workspace: Workspace, postgres_dsn: str | None = None):
        self.cfg = config
        self.ws = workspace
        self.world = World(config)
        self.dsn = postgres_dsn

    # -- state -------------------------------------------------------------

    def state(self) -> State:
        if not self.ws.state_file.exists():
            return State(self.cfg.fingerprint(), postgres=bool(self.dsn))
        state = State(**json.loads(self.ws.state_file.read_text(encoding="utf-8")))
        if state.fingerprint != self.cfg.fingerprint():
            raise RuntimeError("Configuration changed since this workspace was created; "
                               "run `adp reset` or use another --workspace.")
        if state.postgres != bool(self.dsn):
            raise RuntimeError("ADP_PG_DSN must be set (or unset) exactly as it was at full load.")
        return state

    def _save(self, state: State) -> None:
        self.ws.root.mkdir(parents=True, exist_ok=True)
        temp = self.ws.state_file.with_suffix(".tmp")
        temp.write_text(json.dumps(state.__dict__, indent=1), encoding="utf-8")
        temp.replace(self.ws.state_file)

    # -- public operations -------------------------------------------------

    def full_load(self, until: int) -> list[str]:
        state = self.state()
        if state.last_day >= 0:
            raise RuntimeError("Full load already delivered; use `next`.")
        if until < 0:
            raise ValueError("The full load must end on or after start_date.")
        if self.dsn:
            from . import pg
            pg.reset(self.dsn)
        return self._deliver(state, 0, until, "full")

    def next(self, grain: str | None = None, periods: int = 1) -> list[str]:
        """Deliver only the following periods; history is never rewritten."""
        state = self.state()
        if state.last_day < 0:
            raise RuntimeError("Run the full load first.")
        delivered = []
        for _ in range(periods):
            first = state.last_day + 1
            last = period_end(self.cfg, first, grain or self.cfg.grain)
            delivered += self._deliver(state, first, last, "incremental")
        return delivered

    def backfill(self, source: str, first: int, last: int) -> str:
        """Re-export the business days [first, last] of one file source."""
        state = self.state()
        if source not in FILE_SOURCES:
            raise ValueError(f"Backfill applies to file sources {FILE_SOURCES}; "
                             "re-extract API/PostgreSQL with `adp load --reset-watermarks`.")
        if not 0 <= first <= last <= state.last_day:
            raise ValueError("Backfill range must lie within the delivered history.")
        records = [r for day in range(first, last + 1) for r in self.world.records(day)
                   if r.arrival <= state.last_day]
        batch_id = self._batch_id(source, first, last, "backfill")
        state.batches[batch_id] = {"source": source, "first": first, "last": last,
                                   "load_type": "backfill"}
        self._write_batch(state, batch_id, records, faults=set(), attempt=1)
        self._save(state)
        return batch_id

    def redeliver(self, batch_id: str) -> str:
        """Send a clean copy of an earlier batch (recovery from missing/corrupted files)."""
        state = self.state()
        if batch_id not in state.batches:
            raise KeyError(f"Unknown batch {batch_id}")
        info = state.batches[batch_id]
        if info["load_type"] == "backfill":
            raise ValueError("Run the backfill again instead of redelivering it.")
        records = self.world.arrivals(info["first"], info["last"])
        attempt = 1 + max(int(p.name.rsplit("__a", 1)[1])
                          for p in (self.ws.landing / info["source"]).glob(f"*__{batch_id}__a*"))
        self._write_batch(state, batch_id, records, faults=set(), attempt=attempt)
        self._save(state)
        return batch_id

    # -- delivery ----------------------------------------------------------

    def _batch_id(self, source: str, first: int, last: int, load_type: str) -> str:
        span = f"{self.cfg.date_of(first)}_{self.cfg.date_of(last)}"
        return f"{source}-{load_type}-{span}"

    def _faults(self, batch_id: str, source: str, first: int, last: int,
                load_type: str) -> set[str]:
        if load_type == "full":
            return set()
        rng = self.world.rng("faults", batch_id)
        faults = {name for name in ("duplicate", "missing_file", "corrupted_file",
                                    "invalid_values")
                  if rng.random() < self.cfg.batch_faults[name]}
        faults |= {i["fault"] for i in self.cfg.inject
                   if i["source"] == source and first <= self.cfg.day_of(i["date"]) <= last}
        return faults

    def _deliver(self, state: State, first: int, last: int, load_type: str) -> list[str]:
        records = self.world.arrivals(first, last)
        delivered = []
        for source in SOURCES:
            if source == "postgres" and not self.dsn:
                continue
            batch_id = self._batch_id(source, first, last, load_type)
            own = [r for r in records if ENTITIES[r.entity][0] == source]
            if source == "api":
                self._publish_api(own, batch_id)
            elif source == "postgres":
                from . import pg
                pg.apply(self.dsn, batch_id, self._order_for_delivery(own, batch_id))
            else:
                state.batches[batch_id] = {"source": source, "first": first, "last": last,
                                           "load_type": load_type}
                faults = self._faults(batch_id, source, first, last, load_type)
                self._write_batch(state, batch_id, own, faults, attempt=1)
            delivered.append(batch_id)
        state.last_day = last
        self._save(state)
        return delivered

    def _order_for_delivery(self, records: list[Record], salt: str) -> list[Record]:
        ordered = sorted(records, key=lambda r: (r.arrival, r.entity, r.key, r.version))
        if self.cfg.batch_faults["out_of_order"]:
            self.world.rng("order", salt).shuffle(ordered)
        return ordered

    def _publish_api(self, records: list[Record], batch_id: str) -> None:
        self.ws.api_feed.parent.mkdir(parents=True, exist_ok=True)
        with self.ws.api_feed.open("a", encoding="utf-8", newline="\n") as feed:
            for r in self._order_for_delivery(records, batch_id):
                row = {"op": r.op, "version": r.version, "event_time": r.event_time, **r.data}
                feed.write(json.dumps(row) + "\n")

    def _write_batch(self, state: State, batch_id: str, records: list[Record],
                     faults: set[str], attempt: int) -> None:
        info = state.batches[batch_id]
        source = info["source"]
        evolved = info["last"] >= self.cfg.day_of(self.cfg.schema_evolution["date"])
        schema_version = 2 if evolved else 1
        files = self._render(source, batch_id, records, schema_version,
                             invalid="invalid_values" in faults)
        rng = self.world.rng("damage", batch_id)
        missing = rng.choice(files)["name"] if "missing_file" in faults else None
        candidates = [f for f in files if f["name"] != missing and f["rows"]]
        corrupted = (rng.choice(candidates)["name"]
                     if "corrupted_file" in faults and candidates else None)
        manifest = {
            "batch_id": batch_id, "source": source, "load_type": info["load_type"],
            "period_start": str(self.cfg.date_of(info["first"])),
            "period_end": str(self.cfg.date_of(info["last"])),
            "schema_version": schema_version,
            "files": [{k: v for k, v in f.items() if k != "content"} for f in files],
        }
        copies = 2 if "duplicate" in faults else 1
        for _ in range(copies):
            state.seq += 1
            folder = self.ws.landing / source / f"{state.seq:06d}__{batch_id}__a{attempt}"
            shutil.rmtree(folder, ignore_errors=True)
            folder.mkdir(parents=True)
            for f in files:
                if f["name"] == missing:
                    continue
                content = f["content"]
                if f["name"] == corrupted:
                    content = content[: len(content) * 3 // 5] + b"\x00\x00"
                (folder / f["name"]).write_bytes(content)
            # Written last: a folder without manifest is a delivery still in progress.
            (folder / "manifest.json").write_text(json.dumps(manifest, indent=1),
                                                  encoding="utf-8", newline="\n")

    def _render(self, source: str, batch_id: str, records: list[Record],
                schema_version: int, invalid: bool = False) -> list[dict]:
        files = []
        for entity, (owner, _) in ENTITIES.items():
            if owner != source:
                continue
            own = self._order_for_delivery([r for r in records if r.entity == entity],
                                           f"{batch_id}:{entity}")
            rows = [{"op": r.op, "version": r.version, "event_time": r.event_time,
                     **to_source_schema(entity, r.data, schema_version)} for r in own]
            if invalid and entity in BAD_VALUES:  # well-formed file, impossible values
                column, value = BAD_VALUES[entity]
                for row in rows[:3]:
                    row[column] = value
            if entity == "sales":  # POS exports one file per store group
                for part in (0, 1):
                    subset = [x for x in rows if int(x["store_id"][1:]) % 2 == part]
                    files.append(_file(f"sales_part{part + 1}.jsonl", entity, "jsonl", subset))
            else:
                template = to_source_schema(entity, self._template(entity), schema_version)
                header = [*META, *template]
                files.append(_file(f"{entity}.csv", entity, "csv", rows, header))
        return files

    def _template(self, entity: str) -> dict:
        from .contracts import SCHEMAS
        return dict.fromkeys(SCHEMAS[entity])


def _file(name: str, entity: str, fmt: str, rows: list[dict],
          header: list[str] | None = None) -> dict:
    if fmt == "jsonl":
        text = "".join(json.dumps(row) + "\n" for row in rows)
    else:
        buffer = io.StringIO()
        writer = csv.DictWriter(buffer, fieldnames=header, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
        text = buffer.getvalue()
    content = text.encode("utf-8")
    return {"name": name, "entity": entity, "format": fmt, "rows": len(rows),
            "sha256": hashlib.sha256(content).hexdigest(), "content": content}
