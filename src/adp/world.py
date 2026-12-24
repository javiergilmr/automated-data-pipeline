"""Deterministic synthetic retail world.

Every record is a pure function of (config, origin day). A record also carries its
arrival day: the day the source system hands it over. Late-arriving data, corrections
and deletes are records whose arrival day is later than the business day they describe,
so any delivery window can be produced on its own, without regenerating history.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime, time, timedelta

from .config import Config

SOURCES = ("erp", "pos", "crm", "csv", "api", "postgres")
FILE_SOURCES = ("erp", "pos", "crm", "csv")

# entity -> (source system, business key fields)
ENTITIES = {
    "products": ("erp", ("product_id",)),
    "stores": ("erp", ("store_id",)),
    "sales": ("pos", ("transaction_id", "line_no")),
    "customers": ("crm", ("customer_id",)),
    "coupon_redemptions": ("csv", ("redemption_id",)),
    "loyalty_events": ("api", ("event_id",)),
    "online_orders": ("postgres", ("order_id",)),
}

FIRST_NAMES = ("Alex", "Sam", "Noa", "Kim", "Ari", "Robin", "Jules", "Dani", "Cris", "Mar")
LAST_NAMES = ("Vega", "Soler", "Marin", "Ortiz", "Lozano", "Rey", "Campos", "Ibarra", "Pardo")
CITIES = ("Northport", "Lakeside", "Riverton", "Hillcrest", "Eastfield", "Westbury")
SEGMENTS = ("value", "family", "premium", "occasional")
REGIONS = ("north", "south", "east", "west")
FORMATS = ("supermarket", "hypermarket", "convenience")
ADJECTIVES = ("Classic", "Fresh", "Golden", "Daily", "Select", "Rustic", "Bright", "Pure")
PAYMENTS = ("card", "cash", "mobile", "gift_card")


@dataclass(frozen=True)
class Record:
    arrival: int
    entity: str
    op: str  # I, U or D
    version: int
    event_time: str
    data: dict

    @property
    def key(self) -> str:
        return "|".join(str(self.data[f]) for f in ENTITIES[self.entity][1])


def _pick(rng: random.Random, weighted: list) -> object:
    values, weights = zip(*weighted, strict=True)
    return rng.choices(values, weights=weights)[0]


class World:
    def __init__(self, config: Config):
        self.cfg = config
        self.profile = config.profile
        self.rates = config.rates
        self._days: dict[int, list[Record]] = {}
        # Master data evolves day by day; _masters[d] is the state at the end of day d.
        self._masters: list[tuple[dict, dict]] = []
        self._master_records: list[list[Record]] = []

    @property
    def horizon(self) -> int:
        """Largest possible distance between a record's origin day and its arrival."""
        return max(self.rates["max_correction_days"], 4) + self.rates["max_late_days"]

    def rng(self, *parts: object) -> random.Random:
        return random.Random(":".join(str(p) for p in (self.cfg.seed, *parts)))

    def records(self, day: int) -> list[Record]:
        """All records originated on `day`, including their future corrections."""
        if day not in self._days:
            self._evolve_masters(day)
            self._days[day] = self._master_records[day] + self._activity(day)
        return self._days[day]

    def arrivals(self, first: int, last: int) -> list[Record]:
        """Records a source hands over between two days, both included."""
        return [r for origin in range(max(0, first - self.horizon), last + 1)
                for r in self.records(origin) if first <= r.arrival <= last]

    def expected_state(self, as_of: int) -> dict[str, dict[str, int]]:
        """Ground truth: live business keys and versions once everything up to `as_of` arrived."""
        latest: dict[tuple[str, str], Record] = {}
        for record in self.arrivals(0, as_of):
            slot = (record.entity, record.key)
            if slot not in latest or record.version > latest[slot].version:
                latest[slot] = record
        state: dict[str, dict[str, int]] = {entity: {} for entity in ENTITIES}
        for (entity, key), record in latest.items():
            if record.op != "D":
                state[entity][key] = record.version
        return state

    # -- master data -------------------------------------------------------

    def _stamp(self, rng: random.Random, day: int, hour: int | None = None) -> str:
        hour = _pick(rng, self.profile["hour"]) if hour is None else hour
        moment = datetime.combine(self.cfg.date_of(day), time(hour))
        return (moment + timedelta(seconds=rng.randrange(3600))).isoformat()

    def _new_customer(self, rng: random.Random, number: int) -> dict:
        first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
        return {
            "customer_id": f"C{number:07d}",
            "full_name": f"{first} {last}",
            "email": f"{first}.{last}.{number}@example.com".lower(),
            "city": rng.choice(CITIES),
            "postal_code": f"{rng.randrange(10000, 99999)}",
            "segment": rng.choice(SEGMENTS),
            "marketing_opt_in": rng.random() < 0.6,
        }

    def _new_product(self, rng: random.Random, number: int) -> dict:
        department = _pick(rng, self.profile["department"])
        low, q1, median, q3, high = self.profile["price_quantiles"][department]
        a, b = rng.choice(((low, q1), (q1, median), (median, q3), (q3, high)))
        private = rng.random() < self.profile["private_label_share"]
        return {
            "product_id": f"P{number:06d}",
            "description": f"{rng.choice(ADJECTIVES)} {department.title()} item {number}",
            "department": department,
            "brand": "Private" if private else "National",
            "unit_price": round(max(0.1, rng.uniform(a, b)), 2),
            "unit_of_measure": rng.choice(("EA", "KG", "PK")),
        }

    def _evolve_masters(self, day: int) -> None:
        while len(self._masters) <= day:
            current = len(self._masters)
            rng = self.rng("master", current)
            records = (self._seed_masters(rng) if current == 0
                       else self._change_masters(rng, current))
            customers, products = (
                ({}, {}) if current == 0 else
                (dict(self._masters[-1][0]), dict(self._masters[-1][1])))
            for r in records:
                target = {"customers": customers, "products": products}.get(r.entity)
                if target is None:
                    continue
                if r.op == "D":
                    target.pop(r.key)
                else:
                    target[r.key] = (r.version, r.data)
            self._masters.append((customers, products))
            self._master_records.append(records)

    def _seed_masters(self, rng: random.Random) -> list[Record]:
        world = self.cfg.world
        stamp = self._stamp(rng, 0, hour=0)
        records = [Record(0, "stores", "I", 1, stamp, {
            "store_id": f"S{n:03d}",
            "name": f"Store {n:03d}",
            "region": rng.choice(REGIONS),
            "format": rng.choice(FORMATS),
        }) for n in range(1, world["stores"] + 1)]
        records += [Record(0, "customers", "I", 1, stamp, self._new_customer(rng, n))
                    for n in range(1, world["customers"] + 1)]
        records += [Record(0, "products", "I", 1, stamp, self._new_product(rng, n))
                    for n in range(1, world["products"] + 1)]
        return records

    def _change_masters(self, rng: random.Random, day: int) -> list[Record]:
        customers, products = self._masters[day - 1]
        records = []
        for version, data in customers.values():
            draw = rng.random()
            if draw < self.rates["customer_delete"]:
                records.append(Record(day, "customers", "D", version + 1,
                                      self._stamp(rng, day), data))
            elif draw < self.rates["customer_delete"] + self.rates["customer_change"]:
                changed = dict(data)
                if rng.random() < 0.5:
                    changed["segment"] = rng.choice([s for s in SEGMENTS if s != data["segment"]])
                else:
                    changed["city"] = rng.choice([c for c in CITIES if c != data["city"]])
                    changed["postal_code"] = f"{rng.randrange(10000, 99999)}"
                records.append(Record(day, "customers", "U", version + 1,
                                      self._stamp(rng, day), changed))
        for version, data in products.values():
            draw = rng.random()
            if draw < self.rates["product_delete"]:
                records.append(Record(day, "products", "D", version + 1,
                                      self._stamp(rng, day), data))
            elif draw < self.rates["product_delete"] + self.rates["price_change"]:
                price = round(max(0.1, data["unit_price"] * rng.uniform(0.9, 1.12)), 2)
                records.append(Record(day, "products", "U", version + 1, self._stamp(rng, day),
                                      {**data, "unit_price": price}))
        per_day = self.rates["new_customers_per_day"]
        first = self.cfg.world["customers"] + (day - 1) * per_day + 1
        records += [Record(day, "customers", "I", 1, self._stamp(rng, day),
                           self._new_customer(rng, first + i)) for i in range(per_day)]
        return records

    # -- transactional activity --------------------------------------------

    def _late(self, rng: random.Random, day: int) -> int:
        if rng.random() < self.rates["late"]:
            return day + rng.randint(1, self.rates["max_late_days"])
        return day

    def _activity(self, day: int) -> list[Record]:
        rng = self.rng("activity", day)
        customers, products = self._masters[day]
        customer_ids, product_ids = list(customers), list(products)
        stores = [f"S{n:03d}" for n in range(1, self.cfg.world["stores"] + 1)]
        weekday = dict(self.profile["weekday"])[day % 7] * 7
        baskets = max(1, round(self.cfg.world["baskets_per_day"] * weekday * rng.uniform(0.9, 1.1)))
        records: list[Record] = []
        for n in range(1, baskets + 1):
            tx = f"T{day:05d}-{n:05d}"
            store, customer = rng.choice(stores), rng.choice(customer_ids)
            stamp = self._stamp(rng, day)
            arrival = self._late(rng, day)  # a whole basket is late together
            payment = rng.choice(PAYMENTS)
            total = 0.0
            for line in range(1, _pick(rng, self.profile["basket_size"]) + 1):
                sale = self._sale_line(rng, tx, line, store, customer,
                                       rng.choice(product_ids), products, payment)
                sale["sold_at"] = stamp  # business date; corrections keep it
                total += sale["net_amount"]
                records.append(Record(arrival, "sales", "I", 1, stamp, sale))
                records += self._correction(rng, day, sale)
            total = round(total, 2)
            records.append(Record(arrival, "loyalty_events", "I", 1, stamp, {
                "event_id": f"L-{tx}", "customer_id": customer, "event_type": "earn",
                "points": int(total), "transaction_id": tx,
            }))
            if rng.random() < 0.05:
                records.append(Record(arrival, "coupon_redemptions", "I", 1, stamp, {
                    "redemption_id": f"R-{tx}", "customer_id": customer,
                    "coupon_code": f"CPN{rng.randrange(1, 60):04d}",
                    "campaign": f"CMP{day // 30 + 1:03d}", "transaction_id": tx,
                }))
        for n in range(1, max(1, baskets // 8) + 1):
            records += self._order(rng, day, n, rng.choice(customer_ids), rng.choice(stores))
        return records

    def _sale_line(self, rng, tx, line, store, customer, product, products, payment) -> dict:
        price = products[product][1]["unit_price"]
        quantity = _pick(rng, self.profile["quantity"])
        gross = price * quantity
        discounted = rng.random() < self.profile["discount_rate"]
        discount = round(gross * self.profile["discount_share"], 2) if discounted else 0.0
        return {
            "transaction_id": tx, "line_no": line, "store_id": store,
            "customer_id": customer, "product_id": product, "quantity": quantity,
            "unit_price": price, "discount": discount,
            "net_amount": round(gross - discount, 2), "payment_method": payment,
        }

    def _correction(self, rng: random.Random, day: int, sale: dict) -> list[Record]:
        draw = rng.random()
        if draw >= self.rates["sale_update"] + self.rates["sale_delete"]:
            return []
        arrival = day + rng.randint(1, self.rates["max_correction_days"])
        stamp = self._stamp(rng, arrival)
        if draw < self.rates["sale_delete"]:
            return [Record(arrival, "sales", "D", 2, stamp, sale)]
        quantity = sale["quantity"] + 1
        net = round(sale["net_amount"] + sale["unit_price"], 2)
        return [Record(arrival, "sales", "U", 2, stamp,
                       {**sale, "quantity": quantity, "net_amount": net})]

    def _order(self, rng, day, number, customer, store) -> list[Record]:
        order = {
            "order_id": f"O{day:05d}-{number:04d}", "customer_id": customer,
            "store_id": store, "status": "created",
            "total_amount": round(rng.uniform(8, 180), 2),
        }
        arrival = self._late(rng, day)
        records = [Record(arrival, "online_orders", "I", 1, self._stamp(rng, day), order)]
        if rng.random() < self.rates["order_cancel"]:
            steps = [("cancelled", day + 1)]
        else:
            shipped = day + rng.randint(1, 2)
            steps = [("shipped", shipped), ("delivered", shipped + rng.randint(1, 2))]
        version = 1
        for status, when in steps:
            version += 1
            records.append(Record(when, "online_orders", "U", version, self._stamp(rng, when),
                                  {**order, "status": status}))
        if rng.random() < self.rates["order_delete"]:
            when = steps[-1][1]
            records.append(Record(when, "online_orders", "D", version + 1,
                                  self._stamp(rng, when), order))
        return records
