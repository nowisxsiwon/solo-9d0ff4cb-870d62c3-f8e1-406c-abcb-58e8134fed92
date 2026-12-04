"""FastAPI application: gateway route/customer/minute metrics with K-customer
compression and a per-route priority list.

Run locally (without Docker)::

    uvicorn app.main:app --host 0.0.0.0 --port 8000

Then open http://127.0.0.1:8000/docs for the interactive demo.
"""

from __future__ import annotations

import os
from typing import Callable, Literal, Optional, Union

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator, model_validator

from .store import (
    MAX_COLLECTOR_LEN,
    MAX_NAME_LEN,
    CollectorIsolatedError,
    ConfigValidationError,
    MinuteStore,
    WindowClosedError,
)
from .timeutil import WINDOW_BUCKETS, parse_minute


# --------------------------------------------------------------------------- #
# Request / response schemas
# --------------------------------------------------------------------------- #
class RecordIn(BaseModel):
    """One gateway request observation.

    ``minute`` is the occurrence minute as an integer epoch minute
    (``int(unix_seconds // 60)``), or an ISO-8601 string (UTC when naive).
    The accepted window is the server's current minute plus the previous four.

    ``collector_id`` is optional: a legacy payload without it is accepted
    unchanged and the observation is stored as unattributed (it can never be
    withdrawn by a collector isolation).
    """

    route: str = Field(..., min_length=1, max_length=MAX_NAME_LEN, description="路由标识，例如 order-api")
    customer: str = Field(..., min_length=1, max_length=MAX_NAME_LEN, description="客户标识")
    status_code: int = Field(..., ge=100, le=599, description="HTTP 状态码；500-599 计入 5xx")
    minute: Union[int, str] = Field(
        ...,
        description="发生分钟：Unix 纪元分钟整数（如 29939405）或 ISO-8601 字符串（如 2026-12-04T06:05:00Z）",
    )
    collector_id: Optional[str] = Field(
        default=None,
        max_length=MAX_COLLECTOR_LEN,
        description="采集器编号（可选）。省略即旧格式照常上报；该编号被隔离后，带此编号的上报一律拒收",
    )

    @field_validator("route", "customer")
    @classmethod
    def _strip_labels(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("must not be empty or whitespace")
        return value

    @field_validator("collector_id")
    @classmethod
    def _strip_collector(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        value = value.strip()
        if not value:
            raise ValueError("collector_id must not be empty or whitespace")
        return value


class ConfigIn(BaseModel):
    """Simultaneous K + priority-list update for one route.

    The priority list may contain at most ``k`` customers.  The whole payload is
    validated before the route policy is replaced atomically.
    """

    k: int = Field(..., ge=0, le=10_000, description="该路由最多单列的客户数 K")
    priority_customers: list[str] = Field(
        default_factory=list,
        description="优先名单（按展示顺序），长度不得超过 K；排障客户放入这里即可持续单列",
    )

    @field_validator("priority_customers")
    @classmethod
    def _strip_priority(cls, values: list[str]) -> list[str]:
        cleaned: list[str] = []
        for value in values:
            if not isinstance(value, str):
                raise ValueError("priority customers must be strings")
            name = value.strip()
            if not name:
                raise ValueError("priority customer names must not be empty")
            if len(name) > MAX_NAME_LEN:
                raise ValueError(f"customer name exceeds {MAX_NAME_LEN} characters")
            cleaned.append(name)
        if len(set(cleaned)) != len(cleaned):
            raise ValueError("priority customers must be unique")
        return cleaned

    @model_validator(mode="after")
    def _check_capacity(self) -> "ConfigIn":
        if len(self.priority_customers) > self.k:
            raise ValueError(
                f"priority list has {len(self.priority_customers)} customers but k={self.k}"
            )
        return self


class RouteConfigIn(ConfigIn):
    """Config update keyed by a route carried in the JSON body."""

    route: str = Field(..., min_length=1, max_length=MAX_NAME_LEN)

    @field_validator("route")
    @classmethod
    def _strip_route(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("route must not be empty")
        return value


class MinutePoint(BaseModel):
    minute: int
    requests: int = Field(..., ge=0)
    errors_5xx: int = Field(..., ge=0)


class ConfigView(BaseModel):
    k: int
    priority_customers: list[str]
    source: Literal["explicit", "default"]
    default_k: int
    priority_count: int
    regular_slots: int


class CustomerBreakdown(BaseModel):
    customer: str
    tier: Literal["priority", "regular"]
    requests: int
    errors_5xx: int
    minute_series: list[MinutePoint]


class OtherAggregate(BaseModel):
    customer: str
    label: str
    requests: int
    errors_5xx: int
    minute_series: list[MinutePoint]


class Reconciliation(BaseModel):
    match: bool
    totals_match: bool
    per_minute_match: bool
    listed_requests: int
    other_requests: int
    total_requests: int
    listed_errors_5xx: int
    other_errors_5xx: int
    total_errors_5xx: int


class Totals(BaseModel):
    requests: int = Field(..., ge=0)
    errors_5xx: int = Field(..., ge=0)


class StatsResponse(BaseModel):
    route: str
    window: dict
    config: ConfigView
    totals: Totals
    total_requests: int
    total_errors_5xx: int
    minute_series: list[MinutePoint]
    customers: list[CustomerBreakdown]
    other: OtherAggregate
    excluded_collectors: list[str] = Field(
        default_factory=list,
        description="本次查询排除的采集器编号（已隔离）；总量、排名、其他均不含这些来源",
    )
    reconciliation: Reconciliation


class IngestAck(BaseModel):
    ok: bool = True
    accepted: int
    route: str
    customer: str
    collector_id: Optional[str] = Field(None, description="实际入账的采集器编号；旧格式上报为 null")
    minute: int
    status_code: int
    errors_5xx: int
    window: list[int]


class IsolationWindow(BaseModel):
    from_minute: int
    to_minute: int
    bucket_count: int


class IsolationAck(BaseModel):
    """Result of isolating (withdrawing) one collector id.

    Repeating the call for the same id returns this same first result:
    ``already_isolated=true`` and identical withdrawal counters.
    """

    ok: bool = True
    collector_id: str
    isolated: bool = True
    already_isolated: bool = Field(
        ..., description="false=本次生效并撤回；true=此前已隔离，直接返回首次结果（重试幂等）"
    )
    isolated_at_minute: int = Field(..., description="隔离生效时的服务器纪元分钟")
    window: IsolationWindow = Field(..., description="隔离生效时的五分钟窗口 [now-4, now]")
    withdrawn_requests: int = Field(..., ge=0, description="隔离生效时窗口内撤回的请求数（该采集器）")
    withdrawn_errors_5xx: int = Field(..., ge=0, description="隔离生效时窗口内撤回的 5xx 数（该采集器）")
    affected_routes: list[str] = Field(
        default_factory=list, description="撤回动作触及的路由（含窗口外仅被清扫的路由）"
    )


class CollectorIsolationBody(BaseModel):
    collector_id: str = Field(
        ..., min_length=1, max_length=MAX_COLLECTOR_LEN,
        description="要隔离/撤回的采集器编号（含 / 等特殊字符时用此 body 形式）",
    )

    @field_validator("collector_id")
    @classmethod
    def _strip_collector(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("collector_id must not be empty or whitespace")
        return value


class IsolationListResponse(BaseModel):
    isolated: list[IsolationAck]
    count: int


class ConfigAck(BaseModel):
    ok: bool = True
    route: str
    config: ConfigView


class ClockResponse(BaseModel):
    now_minute: int
    window_from_minute: int
    window_to_minute: int
    window_buckets: int
    hint: str


# --------------------------------------------------------------------------- #
# Application factory
# --------------------------------------------------------------------------- #
def create_app(
    clock_minute: Optional[Callable[[], int]] = None,
    default_k: Optional[int] = None,
) -> FastAPI:
    if default_k is None:
        try:
            default_k = int(os.environ.get("DEFAULT_K", "5"))
        except ValueError:
            default_k = 5
    default_k = max(0, min(default_k, 10_000))

    app = FastAPI(
        title="网关客户指标压缩服务",
        version="1.1.0",
        # /docs is served below with vendored Swagger UI assets so the demo
        # works on an offline/internal network (no jsdelivr CDN dependency).
        docs_url=None,
        redoc_url=None,
        description=(
            "接收网关每笔请求的 **路由 / 客户 / 状态码 / 发生分钟**（可带 **采集器编号**），"
            "按路由统计当前分钟及前四分钟（共 5 个分钟桶）的请求数与 5xx 数。\n\n"
            "每路由最多单列 K 个客户：优先名单先占位（名单长度 ≤ K），"
            "余位按窗口内请求量排序给普通客户；其余客户共用一份按分钟计数的「其他」。"
            "调整 K 与优先名单后，分项按原始分钟桶重新划分，被挤出的计数并入「其他」且仍按原分钟过期；"
            "每次查询的各分项与「其他」之和恒等于路由两项总数。\n\n"
            "**采集器隔离（撤回重复上报）**：`POST /v1/collectors/{collector_id}/isolation` "
            "隔离一台采集器——已入账计数立即撤回（返回隔离生效时五分钟窗口内撤回的请求数与 5xx 数），"
            "此后该编号的上报一律拒收；其他采集器的上报与查询不受影响。"
            "隔离接口可安全重试：重复调用始终返回首次结果。"
            "隔离后路由总览与单路由统计都排除该来源，按原规则重算总数、客户排名与「其他」；"
            "一次查询使用同一隔离状态，`at_minute` 按分钟回看同样适用。\n\n"
            "分钟一律使用 Unix 纪元分钟（`int(unix_seconds//60)`）或 ISO-8601 字符串。"
            "可先调 `GET /v1/clock` 取当前分钟。"
        ),
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Vendored Swagger UI assets so /docs works without a CDN.
    static_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
    app.mount("/static", StaticFiles(directory=static_dir), name="static")

    store = MinuteStore(clock_minute=clock_minute, default_k=default_k)
    app.state.store = store

    def _store(request: Request) -> MinuteStore:
        return request.app.state.store

    def _parse_as_of(as_of: Optional[str]) -> Optional[int]:
        if as_of is None or as_of.strip() == "":
            return None
        try:
            return parse_minute(as_of)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail={"code": "BAD_AS_OF", "message": str(exc)}) from exc

    # ------------------------------------------------------------- meta
    @app.get("/docs", include_in_schema=False)
    def custom_docs() -> object:
        return get_swagger_ui_html(
            openapi_url=app.openapi_url,
            title=f"{app.title} - Swagger UI",
            swagger_js_url="/static/swagger/swagger-ui-bundle.js",
            swagger_css_url="/static/swagger/swagger-ui.css",
            swagger_favicon_url="/static/swagger/favicon-32x32.png",
        )

    @app.get("/", include_in_schema=False)
    def root() -> RedirectResponse:
        return RedirectResponse(url="/docs")

    @app.get("/healthz", tags=["meta"], summary="健康检查")
    def healthz(request: Request) -> dict:
        s = _store(request)
        return {"status": "ok", "service": "gateway-customer-metrics", "version": app.version,
                "now_minute": s.now_minute()}

    @app.get("/v1/clock", tags=["meta"], response_model=ClockResponse,
             summary="取服务器当前分钟与受理窗口")
    def clock(request: Request) -> ClockResponse:
        s = _store(request)
        low, high, cur = s.bounds_for()
        return ClockResponse(
            now_minute=cur,
            window_from_minute=low,
            window_to_minute=high,
            window_buckets=WINDOW_BUCKETS,
            hint=(
                "POST /v1/records 的 minute 取 now_minute（当前桶）到 window_from_minute（前4分钟）之间；"
                "可用 $(($(date +%s)/60)) 在 shell 中取得当前纪元分钟。"
            ),
        )

    # ----------------------------------------------------------- ingest
    @app.post(
        "/v1/records",
        tags=["ingest"],
        response_model=IngestAck,
        status_code=202,
        summary="上报一笔网关请求（可带采集器编号；不带编号的旧格式照常受理）",
    )
    def ingest_record(payload: RecordIn, request: Request) -> IngestAck:
        s = _store(request)
        try:
            ack = s.ingest(
                route=payload.route,
                customer=payload.customer,
                status_code=payload.status_code,
                minute=payload.minute,
                collector_id=payload.collector_id,
            )
        except CollectorIsolatedError as exc:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "COLLECTOR_ISOLATED",
                    "message": str(exc),
                    "collector_id": exc.collector_id,
                },
            ) from exc
        except WindowClosedError as exc:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "OUT_OF_WINDOW",
                    "message": str(exc),
                    "minute": exc.minute,
                    "now_minute": exc.now_minute,
                    "window": [exc.low, exc.high],
                },
            ) from exc
        except ValueError as exc:
            raise HTTPException(status_code=422, detail={"code": "BAD_MINUTE", "message": str(exc)}) from exc
        return IngestAck(**ack)

    # ----------------------------------------------------------- config
    def _apply_config(s: MinuteStore, route: str, payload: ConfigIn) -> ConfigAck:
        try:
            cfg = s.update_config(route, payload.k, payload.priority_customers)
        except ConfigValidationError as exc:
            raise HTTPException(status_code=422, detail={"code": "BAD_CONFIG", "message": str(exc)}) from exc
        return ConfigAck(route=route, config=cfg.to_view(explicit=True, default_k=s.default_k))

    @app.put(
        "/v1/routes/{route}/config",
        tags=["config"],
        response_model=ConfigAck,
        summary="按路由同时调整 K 与优先名单（路径带路由）",
    )
    def put_route_config(route: str, payload: ConfigIn, request: Request) -> ConfigAck:
        return _apply_config(_store(request), route, payload)

    @app.put(
        "/v1/config",
        tags=["config"],
        response_model=ConfigAck,
        summary="按路由同时调整 K 与优先名单（路由在 body，适合含 / 的路由名）",
    )
    def put_config_body(payload: RouteConfigIn, request: Request) -> ConfigAck:
        return _apply_config(_store(request), payload.route, payload)

    @app.get(
        "/v1/routes/{route}/config",
        tags=["config"],
        response_model=ConfigAck,
        summary="读取某路由当前 K 与优先名单（未配置时返回默认 K）",
    )
    def get_route_config(route: str, request: Request) -> ConfigAck:
        s = _store(request)
        return ConfigAck(route=route, config=s.config_view(route))

    # --------------------------------------------------------- isolation
    def _do_isolate(s: MinuteStore, collector_id: str) -> IsolationAck:
        try:
            record, already = s.isolate_collector(collector_id)
        except ValueError as exc:
            raise HTTPException(
                status_code=422, detail={"code": "BAD_COLLECTOR", "message": str(exc)}
            ) from exc
        return IsolationAck(**record.to_view(already_isolated=already))

    # Registered before any path that could shadow it; the body form exists so
    # collector ids containing "/" stay usable.
    @app.post(
        "/v1/collectors/isolation",
        tags=["isolation"],
        response_model=IsolationAck,
        summary="按编号隔离一台采集器并撤回其全部已入账计数（编号在 body，重试返回首次结果）",
    )
    def isolate_collector_body(payload: CollectorIsolationBody, request: Request) -> IsolationAck:
        return _do_isolate(_store(request), payload.collector_id)

    @app.post(
        "/v1/collectors/{collector_id}/isolation",
        tags=["isolation"],
        response_model=IsolationAck,
        summary="按编号隔离一台采集器并撤回其全部已入账计数（编号在路径；重试幂等）",
    )
    def isolate_collector(collector_id: str, request: Request) -> IsolationAck:
        return _do_isolate(_store(request), collector_id)

    @app.get(
        "/v1/collectors/{collector_id}/isolation",
        tags=["isolation"],
        response_model=IsolationAck,
        summary="查询某编号的隔离/撤回结果（未隔离返回 404）",
    )
    def get_collector_isolation(collector_id: str, request: Request):
        s = _store(request)
        try:
            view = s.isolation_view(collector_id)
        except ValueError as exc:
            raise HTTPException(
                status_code=422, detail={"code": "BAD_COLLECTOR", "message": str(exc)}
            ) from exc
        if view is None:
            raise HTTPException(
                status_code=404,
                detail={"code": "NOT_ISOLATED", "message": f"collector {collector_id!r} is not isolated"},
            )
        return IsolationAck(**view)

    @app.get(
        "/v1/collectors",
        tags=["isolation"],
        response_model=IsolationListResponse,
        summary="列出全部已隔离采集器及其撤回快照",
    )
    def list_isolated_collectors(request: Request) -> IsolationListResponse:
        views = _store(request).list_isolation_views()
        return IsolationListResponse(isolated=[IsolationAck(**v) for v in views], count=len(views))

    # ------------------------------------------------------------ query
    @app.get(
        "/v1/routes/{route}/stats",
        tags=["query"],
        response_model=StatsResponse,
        summary="查询某路由当前及前四分钟的请求/5xx 与客户分项",
    )
    def route_stats(
        route: str,
        request: Request,
        at_minute: Optional[str] = Query(
            None,
            description="可选：以该纪元分钟/ISO 时间作为“当前分钟”只读回看（自测或排障回放用），不影响存储",
        ),
    ) -> StatsResponse:
        s = _store(request)
        as_of = _parse_as_of(at_minute)
        try:
            return StatsResponse(**s.query(route, as_of=as_of))
        except ValueError as exc:
            raise HTTPException(status_code=422, detail={"code": "BAD_AS_OF", "message": str(exc)}) from exc

    @app.get(
        "/v1/stats",
        tags=["query"],
        response_model=StatsResponse,
        summary="按 route 查询（query 参数，路由名可含任意字符）",
    )
    def stats_by_query(
        request: Request,
        route: str = Query(..., min_length=1, max_length=MAX_NAME_LEN),
        at_minute: Optional[str] = Query(None, description="可选：只读回看的参考当前分钟"),
    ) -> StatsResponse:
        s = _store(request)
        as_of = _parse_as_of(at_minute)
        return StatsResponse(**s.query(route.strip(), as_of=as_of))

    @app.get("/v1/routes", tags=["query"], summary="列出所有有数据或已配置的路由（总量已排除隔离采集器）")
    def list_routes(request: Request) -> dict:
        s = _store(request)
        items = []
        for route in s.list_routes():
            stats = s.query(route)
            items.append(
                {
                    "route": route,
                    "config": stats["config"],
                    "totals": stats["totals"],
                    "excluded_collectors": stats["excluded_collectors"],
                    "reconciliation": {"match": stats["reconciliation"]["match"]},
                }
            )
        return {"routes": items, "count": len(items)}

    # ------------------------------------------------------------ demo
    # Collector ids used by the seed.  Most traffic comes from the healthy
    # collector; ``gw-dup-7`` duplicates part of the same route/customer stream
    # so the on-call can isolate it from /docs and watch its counts get
    # withdrawn while everything else keeps reporting.
    SEED_MAIN_COLLECTOR = "gw-main-1"
    SEED_DUP_COLLECTOR = "gw-dup-7"

    @app.post(
        "/v1/demo/seed",
        tags=["demo"],
        summary="写入一套贴近排障场景的演示数据并配置名单（基于服务器当前分钟，含采集器编号）",
    )
    def demo_seed(request: Request) -> dict:
        s = _store(request)
        cur = s.now_minute()

        # (route, customer, {offset_from_current: (requests, errors_5xx)})
        scenario = {
            "order-api": {
                "vip-troubleshoot": {4: (2, 0), 3: (3, 1), 2: (4, 0), 1: (5, 2), 0: (6, 1)},
                "regular-alpha": {0: (10, 1)},
                "regular-beta": {1: (8, 0)},
                "regular-gamma": {2: (3, 3)},
                "bulk-other-1": {3: (5, 2)},
                "bulk-other-2": {0: (2, 0)},
            },
            "pay-api": {
                "pay-vip": {0: (7, 0), 1: (3, 1)},
                "pay-fast": {0: (9, 0)},
                "pay-slow": {2: (4, 4)},
                "pay-noise": {1: (6, 0)},
            },
        }
        configs = {
            "order-api": (3, ["vip-troubleshoot"]),
            "pay-api": (2, ["pay-vip"]),
        }
        # Extra duplicated observations attributable to gw-dup-7.  They land in
        # the same route/customer/minute cells as ordinary traffic but under
        # their own collector id, so isolating gw-dup-7 withdraws exactly these.
        duplicate_stream = {
            "order-api": {
                # (customer, minute_offset, status_code): repeat times
                ("vip-troubleshoot", 0, 503): 2,
                ("vip-troubleshoot", 1, 200): 3,
                ("regular-alpha", 0, 200): 4,
                ("bulk-other-2", 0, 200): 1,
            },
            "pay-api": {
                ("pay-vip", 0, 200): 2,
                ("pay-slow", 2, 503): 2,
            },
        }

        seeded_records = 0
        for route, customers in scenario.items():
            k, priority = configs[route]
            s.update_config(route, k, priority)
            for customer, by_offset in customers.items():
                for offset, (req_count, err_count) in by_offset.items():
                    minute = cur - offset
                    # All writes go through the same validated ingest path
                    # as real traffic (window check + 5xx classification).
                    for _ in range(req_count - err_count):
                        s.ingest(route, customer, 200, minute,
                                 collector_id=SEED_MAIN_COLLECTOR)
                    for _ in range(err_count):
                        s.ingest(route, customer, 503, minute,
                                 collector_id=SEED_MAIN_COLLECTOR)
                    seeded_records += req_count

        dup_records = 0
        for route, stream in duplicate_stream.items():
            for (customer, offset, code), times in stream.items():
                for _ in range(times):
                    s.ingest(route, customer, code, cur - offset,
                             collector_id=SEED_DUP_COLLECTOR)
                    dup_records += 1

        summary = []
        for route in scenario:
            stats = s.query(route)
            summary.append(
                {
                    "route": route,
                    "config": stats["config"],
                    "totals": stats["totals"],
                    "listed": [c["customer"] for c in stats["customers"]],
                    "other_requests": stats["other"]["requests"],
                    "excluded_collectors": stats["excluded_collectors"],
                    "reconciliation_match": stats["reconciliation"]["match"],
                }
            )
        return {
            "ok": True,
            "now_minute": cur,
            "seeded_records": seeded_records,
            "duplicate_collector": SEED_DUP_COLLECTOR,
            "duplicate_records": dup_records,
            "hint": (
                f"调 POST /v1/collectors/{SEED_DUP_COLLECTOR}/isolation 即可撤回该采集器的 "
                f"{dup_records} 笔重复上报；响应给出窗口内撤回的请求数/5xx 数，"
                "随后该编号上报被拒收，路由统计按剩余来源重算。"
            ),
            "routes": summary,
        }

    @app.post("/v1/admin/reset", tags=["demo"], summary="清空全部计数与配置（演示/自测用，内存态）")
    def admin_reset(request: Request) -> dict:
        s = _store(request)
        s.reset()
        return {"ok": True, "reset": True}

    return app


# Module-level ASGI app used by uvicorn / Docker: ``uvicorn app.main:app``.
app = create_app()


if __name__ == "__main__":  # pragma: no cover
    import uvicorn

    uvicorn.run("app.main:app", host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), reload=False)
