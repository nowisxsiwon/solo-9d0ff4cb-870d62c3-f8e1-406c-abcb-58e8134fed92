"""In-memory per-route minute counters with per-customer drill-down and
collector-level isolation (withdrawal of a duplicated gateway collector).

Storage layout (all access guarded by a single re-entrant lock; operations are
O(window * customers * collectors) and intentionally tiny)::

    routes[route][customer][collector_id][epoch_minute] = [request_count, five_xx_count]

``collector_id`` is ``None`` for legacy reports that carry no collector number
(``POST /v1/records`` without the optional field).  Keeping *raw*
per-customer-per-collector-per-minute cells is the key invariant: both the
display set (K + priority list) and the isolated-collector set are only *views*
derived at query time.

* When the on-call changes K or the priority list, customers that leave the
  visible set are re-partitioned into ``other`` at query time; no counts move.
* When a collector is isolated, its cells are swept out of storage once and the
  withdrawal is recorded.  Afterwards every query simply skips that
  ``collector_id`` while aggregating the remaining raw cells, so totals,
  customer ranking and the ``other`` bucket are recomputed by the same rules.

Window semantics
----------------
* The window is the current minute plus the previous four minutes
  (5 buckets): ``[now-4, now]``.
* A record whose minute is inside that window is accepted even if it arrives
  late; a record outside the window is rejected by the API layer.
* Buckets older than ``now-4`` are pruned on ingest.  Queries with an explicit
  ``as_of`` reference minute only change the read horizon; they never mutate
  storage.  The isolated-collector set is a single snapshot taken inside the
  query's critical section, so one query always uses one isolation state --
  including per-minute ``at_minute`` replays.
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

#: Hard cap for a collector id length.
MAX_COLLECTOR_LEN = 128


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


class CollectorIsolatedError(ValueError):
    """Raised when an ingest carries a collector id that has been isolated."""

    def __init__(self, collector_id: str):
        self.collector_id = collector_id
        super().__init__(
            f"collector {collector_id!r} is isolated: its reports are rejected "
            "and its previously accepted counts have been withdrawn"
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


@dataclass(frozen=True)
class IsolationRecord:
    """Immutable record of one collector isolation.

    The withdrawn counters only count cells that were inside the five-minute
    window at the moment isolation took effect (``[now-4, now]``); older cells
    belonging to the collector are deleted as well but were already invisible to
    every query, so they are not counted as withdrawn requests.  Because the
    record is frozen and stored once, repeating the isolation call is an
    idempotent read that returns the first result verbatim.
    """

    collector_id: str
    isolated_at_minute: int
    window_from_minute: int
    window_to_minute: int
    withdrawn_requests: int
    withdrawn_errors_5xx: int
    affected_routes: tuple[str, ...] = ()

    def to_view(self, already_isolated: bool) -> dict:
        return {
            "ok": True,
            "collector_id": self.collector_id,
            "isolated": True,
            "already_isolated": already_isolated,
            "isolated_at_minute": self.isolated_at_minute,
            "window": {
                "from_minute": self.window_from_minute,
                "to_minute": self.window_to_minute,
                "bucket_count": self.window_to_minute - self.window_from_minute + 1,
            },
            "withdrawn_requests": self.withdrawn_requests,
            "withdrawn_errors_5xx": self.withdrawn_errors_5xx,
            "affected_routes": list(self.affected_routes),
        }


#: minute -> [requests, errors_5xx]
BucketMap = dict[int, list[int]]
#: collector_id (None = legacy/unattributed) -> minute buckets
CollectorBucketMap = dict[Optional[str], BucketMap]
#: customer -> per-collector buckets
CustomerMap = dict[str, CollectorBucketMap]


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
        #: collector_id -> frozen isolation record (the withdrawal snapshot).
        self._isolated: dict[str, IsolationRecord] = {}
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

    # ------------------------------------------------------------- validation
    @staticmethod
    def normalize_collector(collector_id: Optional[str]) -> Optional[str]:
        """Normalize an inbound collector id; ``None`` means a legacy report."""
        if collector_id is None:
            return None
        if not isinstance(collector_id, str):
            raise ValueError("collector_id must be a string")
        cid = collector_id.strip()
        if not cid:
            raise ValueError("collector_id must not be empty or whitespace")
        if len(cid) > MAX_COLLECTOR_LEN:
            raise ValueError(f"collector_id exceeds {MAX_COLLECTOR_LEN} characters")
        return cid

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
        collector_id: Optional[str] = None,
    ) -> dict:
        cid = self.normalize_collector(collector_id)
        m = minute if isinstance(minute, int) and not isinstance(minute, bool) else parse_minute(minute)
        cur = self.now_minute()
        low = cur - self._lookback
        is_5xx = 500 <= int(status_code) < 600
        with self._lock:
            # Policy rejection first: once isolated, not a single cell of this
            # collector may land in storage, regardless of the minute.
            if cid is not None and cid in self._isolated:
                self.ingest_rejected += 1
                raise CollectorIsolatedError(cid)
            if m < low or m > cur:
                self.ingest_rejected += 1
                raise WindowClosedError(minute=m, now_minute=cur, low=low, high=cur)

            customer_map = self._routes.setdefault(route, {})
            collector_map = customer_map.setdefault(customer, {})
            buckets = collector_map.setdefault(cid, {})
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
            "collector_id": cid,
            "minute": m,
            "status_code": int(status_code),
            "errors_5xx": 1 if is_5xx else 0,
            "window": [low, cur],
        }

    def _prune_locked(self, customer_map: CustomerMap, cur: int) -> None:
        low = cur - self._lookback
        empty_customers: list[str] = []
        for customer, collector_map in customer_map.items():
            empty_collectors: list[Optional[str]] = []
            for cid, buckets in collector_map.items():
                for m in list(buckets.keys()):
                    if m < low:
                        del buckets[m]
                if not buckets:
                    empty_collectors.append(cid)
            for cid in empty_collectors:
                del collector_map[cid]
            if not collector_map:
                empty_customers.append(customer)
        for customer in empty_customers:
            del customer_map[customer]

    def reset(self) -> None:
        with self._lock:
            self._routes.clear()
            self._configs.clear()
            self._isolated.clear()
            self.ingest_accepted = 0
            self.ingest_rejected = 0

    # ------------------------------------------------------------- isolation
    def isolate_collector(self, collector_id: str) -> tuple[IsolationRecord, bool]:
        """Isolate a collector id and withdraw everything it has reported.

        Returns ``(record, already_isolated)``.  On the first call the sweep
        runs inside the store lock: every cell carrying this collector id is
        removed, the in-window portion is summed into the frozen withdrawal
        counters, and empty customer/route maps are cleaned up.  Repeat calls
        never sweep again -- they return the stored first result, which makes
        retries idempotent by construction.
        """
        cid = self.normalize_collector(collector_id)
        if cid is None:
            raise ValueError("collector_id is required to isolate a collector")
        cur = self.now_minute()
        low = cur - self._lookback

        with self._lock:
            existing = self._isolated.get(cid)
            if existing is not None:
                return existing, True

            withdrawn_req = 0
            withdrawn_err = 0
            affected: set[str] = set()
            empty_routes: list[str] = []

            for route, customer_map in self._routes.items():
                empty_customers: list[str] = []
                for customer, collector_map in customer_map.items():
                    # pop removes this collector's whole cell set in one step;
                    # other collectors' cells are never touched.
                    buckets = collector_map.pop(cid, None)
                    if buckets is not None:
                        affected.add(route)
                        for m, cell in buckets.items():
                            if low <= m <= cur:
                                withdrawn_req += cell[0]
                                withdrawn_err += cell[1]
                    if not collector_map:
                        empty_customers.append(customer)
                for customer in empty_customers:
                    del customer_map[customer]
                if not customer_map:
                    empty_routes.append(route)
            for route in empty_routes:
                del self._routes[route]

            record = IsolationRecord(
                collector_id=cid,
                isolated_at_minute=cur,
                window_from_minute=low,
                window_to_minute=cur,
                withdrawn_requests=withdrawn_req,
                withdrawn_errors_5xx=withdrawn_err,
                affected_routes=tuple(sorted(affected)),
            )
            # Single assignment publishes the policy and the snapshot together.
            self._isolated[cid] = record
            return record, False

    def isolation_view(self, collector_id: str) -> Optional[dict]:
        cid = self.normalize_collector(collector_id)
        if cid is None:
            raise ValueError("collector_id is required")
        with self._lock:
            record = self._isolated.get(cid)
        if record is None:
            return None
        return record.to_view(already_isolated=True)

    def list_isolation_views(self) -> list[dict]:
        with self._lock:
            records = sorted(self._isolated.values(), key=lambda r: r.isolated_at_minute)
        return [record.to_view(already_isolated=True) for record in records]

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
            # One snapshot per query: every aggregation below -- totals,
            # customer rows, other, minute series and at_minute replays -- uses
            # exactly this isolation state.
            excluded = frozenset(self._isolated)
            explicit = route in self._configs
            cfg = self._configs.get(route) or DisplayConfig(k=self.default_k)
            customer_map = self._routes.get(route, {})

            # Aggregate every non-isolated collector's in-window cells per
            # customer, and the route level per-minute series, in one pass.
            agg: dict[str, BucketMap] = {}
            route_series = self._empty_series(low, high)
            for customer, collector_map in customer_map.items():
                per: BucketMap = {}
                for cid, buckets in collector_map.items():
                    if cid in excluded:
                        continue
                    for m, cell in buckets.items():
                        if low <= m <= high:
                            # Fresh list: several collectors may merge into one
                            # customer/minute cell and we must not alias storage.
                            target = per.get(m)
                            if target is None:
                                per[m] = [cell[0], cell[1]]
                            else:
                                target[0] += cell[0]
                                target[1] += cell[1]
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
            excluded_list = sorted(excluded)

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
            # Collector ids excluded from every figure above (isolation view).
            "excluded_collectors": excluded_list,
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
