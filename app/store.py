"""In-memory per-route minute counters with per-customer drill-down.

Storage layout (all access guarded by a single re-entrant lock; operations are
O(window * customers) and intentionally tiny)::

    routes[route][customer][epoch_minute] = [request_count, five_xx_count]

Keeping *raw* per-customer-per-minute cells is the key invariant: the set of
customers shown individually is only a *view* derived from the current display
config (``K`` + priority list).  When the on-call changes K or the priority
list, customers that leave the visible set are simply re-partitioned into
``other`` at query time, and their counts keep their original minute keys and
therefore expire by their original minute.  No counts are ever moved or
rewritten during a config change.

Window semantics
----------------
* The window is the current minute plus the previous four minutes
  (5 buckets): ``[now-4, now]``.
* A record whose minute is inside that window is accepted even if it arrives
  late; a record outside the window is rejected by the API layer.
* Buckets older than ``now-4`` are pruned on ingest.  Queries with an explicit
  ``as_of`` reference minute only change the read horizon; they never mutate
  storage.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Callable, Iterable, Optional

from .timeutil import LOOKBACK_MINUTES, current_minute, parse_minute

#: Hard safety cap for K so a misconfigured request cannot create huge responses.
MAX_K = 10_000

#: Hard cap for a customer/route label length.
MAX_NAME_LEN = 128


class WindowClosedError(ValueError):
    """Raised when an ingested minute falls outside the accepted window."""

    def __init__(self, minute: int, now_minute: int, low: int, high: int):
        self.minute = minute
        self.now_minute = now_minute
        self.low = low
        self.high = high
        super().__init__(
            f"minute {minute} is outside the accepted window [{low}, {high}] "
            f"(server current minute {now_minute})"
        )


class ConfigValidationError(ValueError):
    """Raised when a display configuration is invalid."""


@dataclass(frozen=True)
class DisplayConfig:
    """Per-route display policy.

    ``priority_customers`` is ordered: the list order is the display order for
    priority rows.  Invariant enforced on write: ``len(priority_customers) <= k``.
    """

    k: int
    priority_customers: tuple[str, ...] = ()

    def to_view(self, explicit: bool, default_k: int) -> dict:
        return {
            "k": self.k,
            "priority_customers": list(self.priority_customers),
            "source": "explicit" if explicit else "default",
            "default_k": default_k,
            "priority_count": len(self.priority_customers),
            "regular_slots": max(0, self.k - len(self.priority_customers)),
        }


#: minute -> [requests, errors_5xx]
BucketMap = dict[int, list[int]]
#: customer -> minute buckets
CustomerMap = dict[str, BucketMap]


class MinuteStore:
    def __init__(
        self,
        clock_minute: Optional[Callable[[], int]] = None,
        default_k: int = 5,
        lookback: int = LOOKBACK_MINUTES,
    ) -> None:
        self._clock_minute: Callable[[], int] = clock_minute or current_minute
        self._lookback = lookback
        self.default_k = default_k
        self._lock = threading.RLock()
        self._routes: dict[str, CustomerMap] = {}
        self._configs: dict[str, DisplayConfig] = {}
        self.ingest_accepted = 0
        self.ingest_rejected = 0

    # ------------------------------------------------------------------ clock
    def now_minute(self) -> int:
        return int(self._clock_minute())

    def resolve_as_of(self, as_of: Optional[object]) -> int:
        if as_of is None:
            return self.now_minute()
        if isinstance(as_of, int) and not isinstance(as_of, bool):
            return as_of
        return parse_minute(as_of)  # type: ignore[arg-type]

    def bounds_for(self, as_of: Optional[object] = None) -> tuple[int, int, int]:
        cur = self.resolve_as_of(as_of)
        return cur - self._lookback, cur, cur

    # --------------------------------------------------------------- configs
    def get_config(self, route: str) -> DisplayConfig:
        with self._lock:
            return self._configs.get(route) or DisplayConfig(k=self.default_k)

    def config_view(self, route: str) -> dict:
        with self._lock:
            explicit = route in self._configs
            cfg = self._configs.get(route) or DisplayConfig(k=self.default_k)
        return cfg.to_view(explicit=explicit, default_k=self.default_k)

    def list_routes(self) -> list[str]:
        with self._lock:
            return sorted(set(self._routes) | set(self._configs))

    @staticmethod
    def normalize_names(names: Iterable[str]) -> tuple[str, ...]:
        normalized: list[str] = []
        seen: set[str] = set()
        for raw in names:
            if not isinstance(raw, str):
                raise ConfigValidationError("priority customers must be strings")
            name = raw.strip()
            if not name:
                raise ConfigValidationError("priority customer names must not be empty")
            if len(name) > MAX_NAME_LEN:
                raise ConfigValidationError(
                    f"customer name exceeds {MAX_NAME_LEN} characters: {name[:32]!r}"
                )
            if name in seen:
                raise ConfigValidationError(f"duplicate priority customer: {name!r}")
            seen.add(name)
            normalized.append(name)
        return tuple(normalized)

    def update_config(self, route: str, k: int, priority_customers: Iterable[str]) -> DisplayConfig:
        """Validate and atomically replace a route's (K, priority list) policy."""
        if not isinstance(k, int) or isinstance(k, bool):
            raise ConfigValidationError("k must be an integer")
        if k < 0:
            raise ConfigValidationError("k must be >= 0")
        if k > MAX_K:
            raise ConfigValidationError(f"k must be <= {MAX_K}")
        priority = self.normalize_names(priority_customers)
        if len(priority) > k:
            raise ConfigValidationError(
                f"priority list has {len(priority)} customer(s) but K={k}; "
                "the priority list can contain at most K customers"
            )
        cfg = DisplayConfig(k=k, priority_customers=priority)
        with self._lock:
            # Single assignment: readers either see the old or the new policy,
            # never a half-updated (K, list) pair.
            self._configs[route] = cfg
        return cfg

    # --------------------------------------------------------------- ingest
    def ingest(
        self,
        route: str,
        customer: str,
        status_code: int,
        minute: object,
    ) -> dict:
        m = minute if isinstance(minute, int) and not isinstance(minute, bool) else parse_minute(minute)
        cur = self.now_minute()
        low = cur - self._lookback
        if m < low or m > cur:
            self.ingest_rejected += 1
            raise WindowClosedError(minute=m, now_minute=cur, low=low, high=cur)

        is_5xx = 500 <= int(status_code) < 600
        with self._lock:
            customer_map = self._routes.setdefault(route, {})
            buckets = customer_map.setdefault(customer, {})
            cell = buckets.get(m)
            if cell is None:
                buckets[m] = [1, 1 if is_5xx else 0]
            else:
                cell[0] += 1
                if is_5xx:
                    cell[1] += 1
            self.ingest_accepted += 1
            self._prune_locked(customer_map, cur)
        return {
            "accepted": 1,
            "route": route,
            "customer": customer,
            "minute": m,
            "status_code": int(status_code),
            "errors_5xx": 1 if is_5xx else 0,
            "window": [low, cur],
        }

    def _prune_locked(self, customer_map: CustomerMap, cur: int) -> None:
        low = cur - self._lookback
        empty: list[str] = []
        for customer, buckets in customer_map.items():
            for m in list(buckets.keys()):
                if m < low:
                    del buckets[m]
            if not buckets:
                empty.append(customer)
        for customer in empty:
            del customer_map[customer]

    def reset(self) -> None:
        with self._lock:
            self._routes.clear()
            self._configs.clear()
            self.ingest_accepted = 0
            self.ingest_rejected = 0

    # --------------------------------------------------------------- query
    @staticmethod
    def _empty_series(low: int, high: int) -> dict[int, list[int]]:
        return {m: [0, 0] for m in range(low, high + 1)}

    @staticmethod
    def _points(series: dict[int, list[int]]) -> list[dict]:
        return [
            {"minute": m, "requests": cell[0], "errors_5xx": cell[1]}
            for m, cell in sorted(series.items())
        ]

    def query(self, route: str, as_of: Optional[object] = None) -> dict:
        low, high, cur = self.bounds_for(as_of)
        minutes = list(range(low, high + 1))

        with self._lock:
            explicit = route in self._configs
            cfg = self._configs.get(route) or DisplayConfig(k=self.default_k)
            customer_map = self._routes.get(route, {})

            # Aggregate every customer's in-window cells, and the route
            # level per-minute series, in one pass.
            agg: dict[str, BucketMap] = {}
            route_series = self._empty_series(low, high)
            for customer, buckets in customer_map.items():
                per: BucketMap = {}
                for m, cell in buckets.items():
                    if low <= m <= high:
                        per[m] = cell
                        route_series[m][0] += cell[0]
                        route_series[m][1] += cell[1]
                if per:
                    agg[customer] = per

            priority = list(cfg.priority_customers)
            priority_set = set(priority)

            # Rank non-priority customers by window requests desc, then 5xx
            # desc, then name asc -- deterministic and explainable.
            regular_rows: list[tuple[str, int, int]] = []
            for customer, per in agg.items():
                if customer in priority_set:
                    continue
                req = sum(cell[0] for cell in per.values())
                err = sum(cell[1] for cell in per.values())
                regular_rows.append((customer, req, err))
            regular_rows.sort(key=lambda row: (-row[1], -row[2], row[0]))

            regular_slots = max(0, cfg.k - len(priority))
            top_regular = [name for name, _, _ in regular_rows[:regular_slots]]

            # Display order: priority in configured order first (they always
            # get a row, even with zero in-window traffic), then top regulars.
            listed_names = priority + top_regular
            listed_set = set(listed_names)

            customers_out: list[dict] = []
            listed_req = listed_err = 0
            listed_minute_series = self._empty_series(low, high)

            for name in listed_names:
                per = agg.get(name, {})
                series = self._empty_series(low, high)
                req = err = 0
                for m in minutes:
                    cell = per.get(m)
                    if cell is not None:
                        series[m][0] = cell[0]
                        series[m][1] = cell[1]
                        req += cell[0]
                        err += cell[1]
                    listed_minute_series[m][0] += series[m][0]
                    listed_minute_series[m][1] += series[m][1]
                customers_out.append(
                    {
                        "customer": name,
                        "tier": "priority" if name in priority_set else "regular",
                        "requests": req,
                        "errors_5xx": err,
                        "minute_series": self._points(series),
                    }
                )
                listed_req += req
                listed_err += err

            # Everyone not individually listed shares one per-minute "other".
            other_series = self._empty_series(low, high)
            other_req = other_err = 0
            for customer, per in agg.items():
                if customer in listed_set:
                    continue
                for m, cell in per.items():
                    other_series[m][0] += cell[0]
                    other_series[m][1] += cell[1]
                    other_req += cell[0]
                    other_err += cell[1]

            route_req = sum(cell[0] for cell in route_series.values())
            route_err = sum(cell[1] for cell in route_series.values())

            per_minute_match = all(
                listed_minute_series[m][0] + other_series[m][0] == route_series[m][0]
                and listed_minute_series[m][1] + other_series[m][1] == route_series[m][1]
                for m in minutes
            )
            totals_match = (
                listed_req + other_req == route_req
                and listed_err + other_err == route_err
            )

        return {
            "route": route,
            "window": {
                "as_of_minute": cur,
                "from_minute": low,
                "to_minute": high,
                "minutes": minutes,
                "bucket_count": len(minutes),
            },
            "config": cfg.to_view(explicit=explicit, default_k=self.default_k),
            "totals": {"requests": route_req, "errors_5xx": route_err},
            # Flat aliases so the two reported totals are obvious at top level.
            "total_requests": route_req,
            "total_errors_5xx": route_err,
            "minute_series": self._points(route_series),
            "customers": customers_out,
            "other": {
                "customer": "__other__",
                "label": "其他（未单列客户共用）",
                "requests": other_req,
                "errors_5xx": other_err,
                "minute_series": self._points(other_series),
            },
            "reconciliation": {
                "match": bool(totals_match and per_minute_match),
                "totals_match": bool(totals_match),
                "per_minute_match": bool(per_minute_match),
                "listed_requests": listed_req,
                "other_requests": other_req,
                "total_requests": route_req,
                "listed_errors_5xx": listed_err,
                "other_errors_5xx": other_err,
                "total_errors_5xx": route_err,
            },
        }
