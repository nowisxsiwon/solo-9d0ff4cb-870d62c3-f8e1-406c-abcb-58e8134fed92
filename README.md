# 网关客户指标压缩服务（FastAPI + Docker Compose）

面向网关值班场景：客户标签太多、指标基数爆炸。服务按 **路由** 接收每笔请求的
`路由 / 客户 / 状态码 / 发生分钟`（可带 **采集器编号**），统计 **当前分钟及前四分钟
（共 5 个分钟桶）** 的请求数与 5xx 数；每条路由最多单列 `K` 个客户——优先名单先占位，
余位给窗口内请求量最高的普通客户，其余客户共用一份按分钟计数的「其他」。值班员可随时
按路由同时调整 `K` 与优先名单（名单长度 ≤ K），调整期间上报、查询不中断，且每次查询的
分项与「其他」之和恒等于路由两项总数。

同一路由可能由多台网关采集器上报。当值班员发现其中一台重复上报时，可按 **采集器编号**
将其隔离：该编号已经入账的计数立即撤回，此后该编号的上报一律拒收，而其他采集器的上报与
全部查询照常工作；隔离接口可安全重试，重复调用始终返回首次撤回结果。

- 技术栈：Python 3.11 + FastAPI + Pydantic v2 + Uvicorn，纯内存分钟桶，无外部依赖。
- 启动：`docker compose up --build`，然后打开 <http://localhost:8000/docs> 交互演示。
- 健康检查：`GET /healthz`；接口契约见 `/openapi.json` 与 `/docs`（中文说明）。

---

## 1. 需求与实现对照

| 需求 | 实现 |
| --- | --- |
| FastAPI 接收每笔请求的路由、客户、状态码、发生分钟 | `POST /v1/records`，Pydantic 校验四字段；`minute` 接受 Unix 纪元分钟整数或 ISO-8601 字符串 |
| 上报可带采集器编号，旧格式照常上报 | `RecordIn.collector_id` 可选（去空白、≤128 字符、空串 422）；省略时记为无归属 `null`，受理窗口/响应码与旧格式完全一致，ack 回显归一化后的编号 |
| 按编号隔离一台采集器，撤回它的已入账计数 | `POST /v1/collectors/{collector_id}/isolation`（含 `/` 的编号用 body 形式 `POST /v1/collectors/isolation`）：同一把锁内删除该编号全部原始单元格，返回隔离生效时五分钟窗口 `[now-4,now]` 内撤回的请求数 `withdrawn_requests` 与 5xx 数 `withdrawn_errors_5xx`、生效分钟、窗口与触及路由 |
| 隔离接口重试仍返回首次结果 | 撤回快照存为不可变 `IsolationRecord`；重复调用不再清扫，直接返回同一份快照（仅 `already_isolated` 由 false 变 true，计数/分钟/路由逐字段相同）。并发重复调用下也恰好只有一次生效 |
| 隔离生效后拒收此编号的上报 | 入库在窗口校验之前先查隔离集，命中即 `422 COLLECTOR_ISOLATED`（未来分钟等其他非法情形也不例外）；`ingest_rejected` 计数 |
| 撤回期间其他采集器仍可完成上报 | 隔离临界区只做字典删除（微秒级）；其他编号与无归属旧格式的写入走独立单元格，实测 6 写入线程 + 3 查询线程与中途隔离交错，0 错误、全程对账 |
| 隔离后总览与单路由统计排除该来源，按原规则重算 | 查询在同一临界区快照隔离集 `excluded_collectors`，聚合时跳过对应 `collector_id`；总数、逐分钟序列、优先/普通客户排名（请求量 desc、5xx desc、名字 asc）与「其他」全部由剩余原始单元格按原规则重算，对账不变量保持 |
| 一次查询使用同一隔离状态，按分钟回看也适用 | 每次查询只取一次隔离集快照并贯穿五个分钟桶的全部计算；`?at_minute=` 回看共用同一当前隔离状态（隔离是当前生效策略，不随参考分钟变化） |
| 隔离生效前照常收报和查询 | 未隔离时查询路径与旧版本行为一致（`excluded_collectors=[]`）；只有显式调用隔离接口才改变状态，`POST /v1/admin/reset` 会连同隔离记录一起清空 |
| 按路由查当前及前四分钟的请求数和 5xx 数 | `GET /v1/routes/{route}/stats`；`window.minutes` 为 `[now-4 … now]` 5 个桶，`minute_series` 给路由级逐分钟两项计数，`totals` 给窗口合计 |
| 每路由最多单列 K 个客户，优先名单先留位，余位给普通客户 | 查询时计算展示集：优先名单（按配置顺序，始终给行，零流量也显示）+ `K-len(名单)` 个普通客户，按窗口请求数 desc、5xx desc、客户名 asc 取 Top |
| 值班员按路由同时调整 K 和优先名单，名单最多 K 个 | `PUT /v1/routes/{route}/config`（或 `PUT /v1/config` 路由在 body），同一 payload 校验通过后**原子替换**；`len(priority) > k`、重复、空名、`k<0` 均返回 422，旧策略保持不变 |
| 被挤出的计数并入「其他」，仍按原分钟过期 | 存储保留**原始** `route→customer→minute→[req,5xx]` 单元格；K/名单变更只是查询时重新分区，不搬运、不改写计数。离开展示集的客户按其原始分钟桶汇入 `other.minute_series`，过期也按原始分钟 |
| 窗口内迟到照收，窗口外退回 | 入库校验 `now-4 ≤ minute ≤ now`；窗口内（含 `now-4` 边界、迟到数分钟）返回 202；更早或未来分钟返回 422 `OUT_OF_WINDOW`，响应带允许区间 |
| 调整时仍可上报和查询 | 全局一把可重入锁只保护字典读写（微秒级临界区）；配置是单次赋值的不可变快照；实测 6 上报线程 + 1 配置线程 + 3 查询线程并发无错误、所有查询对账通过 |
| 分项 + 其他 = 所报两项总数 | 分区是原始计数的严格划分；响应内 `reconciliation` 同时校验窗口合计与**逐分钟**分区和，`match=true` 才返回（自测中随机 churn 与并发下从未破坏） |
| Docker Compose 启动，/docs 演示 | `Dockerfile`（python:3.11-slim，内置 HEALTHCHECK）+ `docker-compose.yml`（端口 8000、健康检查、`DEFAULT_K`）；`/` 跳转 `/docs`；另有 `POST /v1/demo/seed` 一键造场景与 `scripts/demo.sh` 走查 |

## 2. 核心设计：为什么“改名单”不会算错

如果把聚合结果直接存成“当前名单客户 + 一个 other 桶”，那么改名单时就必须把客户
计数在桶之间搬运，极易丢失原始分钟、破坏过期语义。本服务反过来：

```
存储（唯一事实源）:
  routes[route][customer][collector_id][epoch_minute] = [requests, errors_5xx]
  （collector_id=None 表示不带编号的旧格式上报）

配置（每路由一份，原子替换）:
  DisplayConfig(k=K, priority_customers=[...有序...])

隔离（每编号一份不可变撤回快照，单次赋值发布）:
  isolated[collector_id] = IsolationRecord(生效分钟, 窗口, 撤回请求数, 撤回5xx数, 触及路由...)

查询（纯函数式视图，加锁快照后计算）:
  1. 同一临界区内取隔离集快照（本次查询全程不变，at_minute 回看亦然）；
  2. 取窗口 [cur-4, cur] 内、collector_id 不在隔离集的全部原始分钟单元格；
  3. 展示集 = 优先名单 ∪ Top-(K-|P|) 普通客户（确定性排序）；
  4. 每个展示客户输出各自 5 个分钟点；
  5. 其余所有客户按分钟求和进 other；
  6. 路由级 minute_series 由剩余原始单元格累加；
  7. 对账：Σ客户行 + other，在总量和每个分钟点上都必须等于路由序列。
```

因此：

- **换名单/K 是纯重分区**：被提升的客户立刻带着自己的原始分钟曲线出现（哪怕此前它在
  “其他”里）；被挤出的客户立刻回到 other，分钟分布原样保留；
- **隔离是一次性清扫 + 持续视图过滤**：隔离在同一把锁内 `pop` 掉该编号的全部单元格
  （其他采集器的单元格不触碰），把窗口内被撤计数冻进 `IsolationRecord`，随后每次查询
  只是多跳过一个 `collector_id`——排名、「其他」、总数与对账逻辑与换名单完全同构；
  清扫同时删除变空的 customer/route 映射，所以“只由该采集器上报”的客户会彻底消失而不是
  留下零行，数据只靠它支撑的路由也会从 `/v1/routes` 清单移除（显式配置过的路由保留）；
- **撤回计数只算窗口内**：窗口外的旧桶本来就对任何查询不可见，隔离时一并删除但不计入
  `withdrawn_*`，保证响应数字与“五分钟窗口内撤回量”的语义严格一致；
- **过期按原始分钟**：入库时只裁剪 `minute < now-4` 的桶；查询可选 `?at_minute=`
  只读回看（不改变存储与服务端时钟），便于排障回放和自测；
- **不变量是结构性的**，不依赖额外修补逻辑。

并发模型：FastAPI 同步端点跑在线程池；`MinuteStore` 用 `threading.RLock` 保护所有
字典与配置读写，临界区内只做内存加减，不存在长事务。单进程 Uvicorn 与当前内存态
匹配（多副本/多 worker 需要外置共享存储，见第 7 节）。

## 3. 目录结构

```
/workspace
├── app/
│   ├── __init__.py
│   ├── timeutil.py        # 纪元分钟 / ISO-8601 解析、窗口常量（5 桶=当前+前4）
│   ├── store.py           # MinuteStore：按采集器分维的原始分钟桶、配置原子更新、
│   │                      #   采集器隔离/撤回快照、查询分区与对账
│   ├── main.py            # FastAPI 工厂 create_app(clock_minute=...)、路由、Pydantic 模型、
│   │                      #   isolation 分组端点、demo/reset
│   └── static/swagger/    # 本地化的 Swagger UI 5.18 资产（/docs 不依赖 CDN，离线可用）
├── scripts/
│   ├── selfcheck.py       # 确定性自测：TestClient + 假时钟，21 组检查（含换名单/到期/随机/
│   │                      #   并发/混合来源/隔离撤回/隔离并发）
│   ├── live_check.py      # 对真实运行的服务器做 HTTP 活测（38 项，含完整隔离流程）；
│   │                      # --expiry 用真实时钟等约 5 分钟验证到期
│   └── demo.sh            # curl 分步演示（seed → 查询 → 改 K/名单 → 上报 → 隔离 → 拒收/重算）
├── requirements.txt       # 与实测一致的版本钉选
├── Dockerfile             # python:3.11-slim + uvicorn + HEALTHCHECK
├── docker-compose.yml     # 一键启动服务
├── .dockerignore / .gitignore
└── README.md
```

## 4. 用 Docker Compose 启动（交付的主路径）

前置：安装 Docker Engine + Compose 插件（`docker compose version` 可用）。

```bash
cd /workspace
docker compose up --build -d        # 构建并后台启动
docker compose ps                   # 健康状态应为 healthy
docker compose logs -f              # 看日志
# 浏览器打开 http://localhost:8000/docs
docker compose down                 # 停止（内存数据随容器释放）
```

Compose 把宿主 `8000` 映射到容器 `8000`，设置 `DEFAULT_K=5`（路由未显式配置时的
默认 K），并带与 Dockerfile 一致的 Python 健康检查。容器内启动命令：

```
uvicorn app.main:app --host 0.0.0.0 --port 8000 --proxy-headers
```

`/docs` 的 Swagger UI 资源（`swagger-ui-bundle.js / swagger-ui.css / favicon`，
取自 swagger-ui-dist 5.18.2，CSS 内图标均为 data URI）已随仓库放在
`app/static/swagger/` 并由应用挂载到 `/static`，因此内网/离线环境打开 `/docs`
也能完整渲染，不依赖 jsdelivr CDN。

### 在 /docs 里的推荐演示动线

1. 打开 <http://localhost:8000/docs>，找到 `demo` 分组，执行
   `POST /v1/demo/seed`（会按服务器当前分钟造好 `order-api`、`pay-api` 两套场景并
   配好名单；数据按采集器编号入账，其中 `gw-dup-7` 是一台重复上报的采集器，共 14 笔，
   响应的 `hint` 会直接给出下一步要调的隔离接口）；
2. 执行 `GET /v1/routes/order-api/stats`：看到混合来源总量
   `totals={requests:58,errors_5xx:12}`、K=3、优先客户 `vip-troubleshoot`，
   `excluded_collectors=[]`、`reconciliation.match=true`；
3. 执行 `PUT /v1/routes/order-api/config`，body 改为
   `{"k":2,"priority_customers":["vip-troubleshoot","regular-alpha"]}`
   —— 同时调 K 和名单；再查同一接口，总数不变、对账仍为 true；
4. 找到 `isolation` 分组，执行
   `POST /v1/collectors/gw-dup-7/isolation`：响应
   `already_isolated=false`、`withdrawn_requests=14`、`withdrawn_errors_5xx=4`、
   `affected_routes=["order-api","pay-api"]`，窗口即隔离生效时的 `[now-4,now]`；
5. 再执行一次同一接口（模拟重试）：`already_isolated=true`，撤回计数/生效分钟/窗口
   与首次完全一致；也可用 `GET /v1/collectors/gw-dup-7/isolation` 与
   `GET /v1/collectors` 查询快照与全部隔离记录；
6. 再查 `GET /v1/routes/order-api/stats`：总量回到无重复的 `48/10`，
   `excluded_collectors=["gw-dup-7"]`，客户排名与「其他」已按剩余来源重算，
   对账仍为 true；`GET /v1/routes` 总览的每条路由也带相同的排除清单；
7. 在 `ingest` 分组用 `POST /v1/records` 带 `"collector_id":"gw-dup-7"` 上报一笔，
   得到 `422 COLLECTOR_ISOLATED`；换一个编号（或省略编号走旧格式）再上报则 `202`
   正常入账，统计随即增长。

也可以直接跑脚本化走查（需要本机有 curl、python3；jq 可选）：

```bash
bash scripts/demo.sh http://localhost:8000
```

## 5. 本地裸机运行（本环境实际采用的验证方式）

本交付环境没有安装 Docker 守护进程/CLI 且无 root、禁止 user namespace，无法在此
实际执行 `docker compose up`；因此我用与镜像同系的 Python 3.11 建 venv 直接跑
Uvicorn 完成了全部实测（Dockerfile 基于 `python:3.11-slim`（Debian 12 bookworm），
与本机 Python 3.11.2 / Debian 12 一致，依赖版本已在 venv 中实测安装并运行）：

```bash
python3 -m venv .venv                       # 若 ensurepip 缺失：python3 -m venv --without-pip 后用 get-pip 引导
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 6. API 参考

所有计数均为窗口内整数；5xx 定义为 `500 ≤ status_code < 600`。

### `POST /v1/records` → 202

```json
{ "route": "order-api", "customer": "vip-troubleshoot", "status_code": 503,
  "minute": 29939424, "collector_id": "gw-main-1" }
```

- `collector_id` **可选**：省略或显式 `null` 即旧格式，记账为无归属（ack 中回显
  `collector_id: null`）；字符串会去首尾空白，空白串/超长返回标准 422。
- `minute`：纪元分钟整数，或 `"2026-12-04T06:05:00Z"` 形式的 ISO-8601（ naive 按 UTC）。
- 窗口外：`422`，`detail.code = "OUT_OF_WINDOW"`，并回带 `minute / now_minute / window`。
- 采集器已隔离：`422`，`detail.code = "COLLECTOR_ISOLATED"`（隔离判定先于窗口判定）。
- 字段非法（缺字段、状态码不在 100–599、客户名空白等）：FastAPI/Pydantic 标准 422。

### 采集器隔离（撤回重复上报）

| 方法与路径 | 说明 |
| --- | --- |
| `POST /v1/collectors/{collector_id}/isolation` | 隔离该编号并撤回其全部已入账计数；编号含 `/` 时改用下一行 |
| `POST /v1/collectors/isolation` | 等价的 body 形式：`{"collector_id": "dc/rack-3/9"}` |
| `GET /v1/collectors/{collector_id}/isolation` | 查询撤回快照；未隔离返回 `404 NOT_ISOLATED` |
| `GET /v1/collectors` | 列出全部已隔离采集器及其不可变快照 |

首次隔离响应（重试同一接口时除 `already_isolated` 变为 `true` 外，其余字段逐字不变）：

```json
{
  "ok": true, "collector_id": "gw-dup-7", "isolated": true,
  "already_isolated": false,
  "isolated_at_minute": 29939424,
  "window": { "from_minute": 29939420, "to_minute": 29939424, "bucket_count": 5 },
  "withdrawn_requests": 14,
  "withdrawn_errors_5xx": 4,
  "affected_routes": ["order-api", "pay-api"]
}
```

语义要点：`withdrawn_*` 只统计隔离生效时五分钟窗口内的单元格（窗口外旧桶同时清扫但
不可见、不计入）；`affected_routes` 列出所有被清扫触及的路由（含只有窗口外数据的路由）；
隔离是单向策略，进程生命周期内没有“解除隔离”接口，`POST /v1/admin/reset` 会清空隔离记录。

### `PUT /v1/routes/{route}/config` 与 `PUT /v1/config`（body 带 `route`）

```json
{ "k": 3, "priority_customers": ["vip-troubleshoot", "regular-alpha"] }
```

约束：`k` 为 0–10000 的整数；名单元素为去空白后非空、≤128 字符、不重复；
`len(priority_customers) ≤ k`。失败 422 且**不影响**现有策略。
读取：`GET /v1/routes/{route}/config`。

### `GET /v1/routes/{route}/stats`（主查询）

可选 query：`?at_minute=29939424`（整数纪元分钟或 ISO 字符串）——以该时刻为“当前
分钟”只读回看，用于回放/自测，不影响服务端窗口与存储。另有等价的
`GET /v1/stats?route=order-api`（路由名含 `/` 等特殊字符时用 URL 编码的 query 形式；
`PUT /v1/config` 的 body 形式同理）。

响应骨架（真实演示数据，分钟为当时服务器纪元分钟）：

```json
{
  "route": "order-api",
  "window": { "as_of_minute": 29939424, "from_minute": 29939420,
              "to_minute": 29939424, "minutes": [29939420, ..., 29939424], "bucket_count": 5 },
  "config": { "k": 3, "priority_customers": ["vip-troubleshoot"], "source": "explicit",
              "default_k": 5, "priority_count": 1, "regular_slots": 2 },
  "totals": { "requests": 48, "errors_5xx": 10 },
  "total_requests": 48, "total_errors_5xx": 10,
  "minute_series": [ {"minute": 29939420, "requests": 2, "errors_5xx": 0}, "...共5点..." ],
  "customers": [
    { "customer": "vip-troubleshoot", "tier": "priority", "requests": 20, "errors_5xx": 4,
      "minute_series": [ {"minute": 29939420, "requests": 2, "errors_5xx": 0}, "..."] },
    { "customer": "regular-alpha", "tier": "regular", "requests": 10, "errors_5xx": 1, "minute_series": [...] },
    { "customer": "regular-beta",  "tier": "regular", "requests": 8,  "errors_5xx": 0, "minute_series": [...] }
  ],
  "other": { "customer": "__other__", "label": "其他（未单列客户共用）",
             "requests": 10, "errors_5xx": 5, "minute_series": [...] },
  "excluded_collectors": [],
  "reconciliation": { "match": true, "totals_match": true, "per_minute_match": true,
                      "listed_requests": 38, "other_requests": 10, "total_requests": 48,
                      "listed_errors_5xx": 5, "other_errors_5xx": 5, "total_errors_5xx": 10 }
}
```

> 上例是 seed 后、改名单前的状态（K=3、1 个优先、2 个普通余位）。改名单为
> `K=2 + [vip, alpha]` 后，`customers` 只剩前两者，`other` 变为 `18/5`，
> `reconciliation` 仍 `match=true`。隔离某采集器后，`excluded_collectors` 列出该编号，
> 响应中所有数字（含 `minute_series` 与 `other`）都不再包含该来源，对账仍恒为 true。

其他：`GET /v1/routes`（路由清单+配置+总量）、`GET /v1/clock`（当前分钟与窗口）、
`GET /healthz`、`POST /v1/demo/seed`、`POST /v1/admin/reset`（清空内存，演示/自测用）。

## 7. 自测与实测结果

### 7.1 确定性自测 `scripts/selfcheck.py`（TestClient + 注入假时钟，秒级）

命令：`.venv/bin/python scripts/selfcheck.py`
结果：**21 组检查全部 PASS，`SELFCHECK_PASS`，退出码 0**。覆盖：

1. `/healthz`、`/docs`（Swagger UI）、`/openapi.json` 路径齐全、`/`→`/docs` 307；
2. 窗口边界：`now` 与 `now-4` 受理、`now-3` 的迟到记录受理、`now-5` 与未来分钟
   422 `OUT_OF_WINDOW`、ISO 分钟归一化、缺字段/状态码越界/空白客户名 422、`/v1/clock`；
3. 初始分区（K=2、1 优先→1 普通余位）：总量 48/10、列表明细顺序、优先客户与
   other 的**逐分钟**数值、路由分钟序列全部与手算一致，对账（总量+逐分钟）通过；
4. 同时改 `K=3 + [vip-a, reg-mid]`：被提升客户保留原分钟桶；再改为
   `K=1 + [reg-low]`：vip-a 等被挤出，other 的 5 个分钟点等于各被挤客户原始桶
   的精确合并（如 `CUR-3 = vip 3/1 + other-x 5/2 = 8/3`）；
5. 非法配置（名单超长、重复、K 负）422 且旧策略 `(1,[reg-low])` 原样保留；
   body 形式与含 `/` 路由的 query 别名可用；
6. 假时钟推进到 `CUR+4`：`CUR` 桶仍可见（18/2），`CUR-2` 的 reg-low 过期归零但
   优先行保留；推进到 `CUR+5`：全部旧桶到期、总量 0；新窗口内 `CUR+2` 的迟到记录
   受理、`CUR`（相对新窗口为 -5）被拒；
7. 随机 300+ 笔上报 + 40 轮随机 K/名单调整 + 时钟推进，每步及多个 `at_minute`
   回看均对账；
8. 8 个上报线程（各 300 笔）+ 配置线程（100 次）+ 查询线程（200×3 路由）并发，
   无异常、每次查询 `match`、最终对账通过；
9. demo seed 混合来源（健康采集器 + 重复采集器 `gw-dup-7` + 无归属旧格式）：
   隔离后 order-api 由 58/12 回到基线 48/10、pay-api 回到 29/5，撤回快照 14/4、
   重试逐字段幂等、隔离编号 422 拒收而其他编号继续入账、reset 清空隔离记录；
10. **采集器隔离专项（7 组）**：
    - 三个来源（两台采集器 + 旧格式 null）合并到同一客户/分钟单元格，ack 正确回显
      编号（含去空白）与 null；
    - 隔离快照精确等于窗口内该编号单元格（手算 3 请求/1 5xx），重试返回同一快照；
      GET 状态、404 `NOT_ISOLATED`、`GET /v1/collectors` 清单一致；
    - 隔离后共享客户只保留其他来源的单元格、逐分钟序列同步重算；
    - 隔离编号（含未来分钟的上报）一律 `COLLECTOR_ISOLATED`，其他采集器与旧格式
      在撤回期间继续成功写入并对账；
    - 仅由被隔离编号顶到榜首的客户隔离后排名重算（榜首换成剩余来源的客户），
      其单元格被物理清扫、不残留零行；
    - `at_minute` 五个回看档位全程使用同一隔离集快照且逐分钟分区对账；
    - 窗口外陈旧桶隔离时被清扫但**不计入**撤回计数；只靠该来源支撑的数据路由
      从 `/v1/routes` 消失；body 形式支持含 `/` 的编号、空白编号 422；
11. **隔离并发**：6 个写入线程（900 笔，编号 gw-0..gw-4）+ 3 个持续查询线程运行中
    中途隔离两台采集器：无 HTTP 异常、无对账失败，隔离重试全部幂等，隔离后两个编号
    持续被拒收而新编号照常写入。

### 7.2 真实 Uvicorn HTTP 活测 `scripts/live_check.py`

命令：`.venv/bin/python scripts/live_check.py`（对 `http://127.0.0.1:8000`）
结果：**38 项全部 PASS，`LIVE_CHECK_PASS`，退出码 0**。在真实进程、真实 socket、
真实 Pydantic/响应序列化下复现：

- 换名单分区（46/10 场景；提升 `reg-mid` 保留 `m0-1` 的 8 笔）、`m0-5` 真实时钟拒收；
- 6 上报线程（720 笔）+ 1 配置线程（40 次合法切换）+ 3 查询线程持续轮询期间
  **0 个 HTTP 错误、所有查询对账**；
- 完整隔离流程（真实时钟、`at_minute` 锚定）：混合来源 14/1 → 隔离撤回快照 **9/2**
  （触及两条路由、窗口 bucket_count=5）→ 重试幂等 → 统计重算为 6/0 → 隔离编号
  `COLLECTOR_ISOLATED` 拒收而其他采集器与旧格式继续上报至 8/1 且对账通过 →
  `/v1/routes` 总览带 `excluded_collectors` → 含 `/` 编号的 body 形式隔离 → reset 清空。

### 7.3 `scripts/demo.sh` 端到端走查（实录见 `demo-transcript.txt`）

退出码 0。走查在原有 seed/改名单/上报之外，新增第 6–9 步隔离动线，关键输出：

```
=== 6. 隔离重复上报的采集器 gw-dup-7：撤回已入账计数，返回窗口内撤回量 ===
  "already_isolated": false,
  "window": { "from_minute": 29939901, "to_minute": 29939905, "bucket_count": 5 },
  "withdrawn_requests": 14, "withdrawn_errors_5xx": 4,
  "affected_routes": ["order-api", "pay-api"]
=== 7. 再调一次隔离接口（重试）：返回首次结果，already_isolated=true ===
already_isolated: True withdrawn: 14 requests / 4 5xx
=== 8. 隔离后该编号上报被拒收；其他采集器与旧格式照常上报 ===
isolated post HTTP 422
detail: {'code': 'COLLECTOR_ISOLATED', ...}
=== 9. 统计已排除该采集器并重算；查询隔离状态与清单 ===
totals: {'requests': 51, 'errors_5xx': 11} excluded_collectors: ['gw-dup-7']
reconciliation match: True
```

> 走查每轮的精确总量取决于当时窗口内还剩哪些分钟桶与演示中追加的上报（实录为
> 51/11）；不变的是：隔离后 `excluded_collectors` 恒含该编号、`gw-dup-7` 的 14/4
> 已撤回、对账恒为 true。

### 7.4 真实墙钟到期验证 `scripts/live_check.py --expiry`

命令：`.venv/bin/python -u scripts/live_check.py --expiry`（对长驻 Uvicorn
`http://127.0.0.1:8000`，原始输出存于 `expiry-live-result.log`）
结果：**快速阶段 38 项 + 到期阶段 4 项全部 PASS，`LIVE_CHECK_PASS`（42 passed, 0
failed），进程退出码 0**。到期阶段在采集器维度存储改造后复跑，行为与旧结构一致。

设计与实测轨迹（服务器真实纪元分钟，非假时钟）：对 `live-expiry` 设
`K=1、优先=[expiry-vip]`；在 `m0=29939918` 给 `old-timer` 写 6 笔
（4×200 + 2×500，主桶），在 `m0-4=29939914` 给 `boundary-cust` 写 1 笔。
脚本每 10 秒用**自然时钟**轮询，观察到的总量变化与过期规则逐分钟吻合：

| 服务器当前分钟 | 窗口下限 | 查询总量（请求/5xx） | 说明 |
| --- | --- | --- | --- |
| 29939918（播种当分钟） | 29939914 | 7 / 2 | 主桶 6/2 + `m0-4` 边界桶 1/0 |
| 29939919 | 29939915 | 6 / 2 | `m0-4` 边界桶已按原分钟过期，少 1 笔 |
| 29939920 / 921 / 922 | 916 / 917 / 918 | 6 / 2 | 主桶 `m0=918` 仍在 `[cur-4,cur]` 内 |
| **29939923（=m0+5）** | 29939919 | **0 / 0** | 主桶也按原始分钟到期，全部计数消失 |

最终断言全部通过：`old current-minute bucket expired naturally after ~5 min`、
`expiry query still reconciles`（到期后空窗口对账仍 `match=true`）、
`priority customer row retained with zeroed series`（优先客户行保留、分钟点归零）。

> 过程说明：第一次后台运行该测试时，承载它的 Uvicorn 是用后台任务默认 10 分钟
> 超时启动的，在约第 10 分钟被执行环境回收，导致轮询连接拒绝、测试脚本以
> `expiry exit=1` 中止（失败发生在测试基础设施，不是服务逻辑；服务日志中此前的
> 数百次请求均为 202/200/422，无 500）。改用 `nohup` 脱离会话重启服务器后重跑，
> 即得到上述 42/42 的完整结果。

## 8. 完成前核对的实际改动

本次在既有服务上增量交付采集器隔离能力（旧行为全部保持）：

- `app/store.py`（565 行）：存储加一维为
  `routes[route][customer][collector_id][minute]=[req,5xx]`（旧格式归入 `None` 键）；
  新增 `CollectorIsolatedError`、不可变 `IsolationRecord`、
  `isolate_collector()/isolation_view()/list_isolation_views()` 与
  `normalize_collector()`；`ingest()` 增加隔离前置判定与采集器维度；
  `query()` 在同一临界区快照隔离集并跳过对应来源，输出新增 `excluded_collectors`；
  剪枝与 `reset()` 适配新结构（reset 同时清空隔离记录）；
- `app/main.py`（691 行）：`RecordIn` 新增可选 `collector_id`（可空、空白 422）；
  新增 `isolation` 分组的 4 条路径（隔离 path/body 两形式、状态查询、清单）与
  `IsolationAck/IsolationWindow/CollectorIsolationBody/IsolationListResponse` 模型；
  `IngestAck` 回显编号、`StatsResponse` 与 `/v1/routes` 总览带 `excluded_collectors`；
  隔离拒收映射为 `422 COLLECTOR_ISOLATED`；demo seed 混入重复采集器 `gw-dup-7`
  （14 笔，跨两条路由）并返回操作提示；版本升至 1.1.0、OpenAPI 中文说明补齐；
- `scripts/selfcheck.py`（843 行，21 组检查）：新增第 9 章隔离专项 7 组与
  第 10 章隔离并发 1 组，demo 用例升级为混合来源 + 隔离走查；
- `scripts/live_check.py`（404 行，38 项）：新增真实 HTTP 隔离全流程
  （混合来源、撤回快照、幂等重试、拒收与交错上报、重算/总览/回看、body 形式）；
- `scripts/demo.sh`（88 行）：新增第 6–9 步隔离演示；实录更新于
  `demo-transcript.txt`；
- 部署文件 `Dockerfile`、`docker-compose.yml`、`requirements.txt` 无需改动
  （纯内存、无新依赖），仍一条 `docker compose up --build` 启动；
- `.venv/` 为本地验证用虚拟环境（含已安装依赖），已被 `.gitignore` 忽略，不属于
  交付源码；`__pycache__/` 同样忽略。

核对方式与结论：

- `python -m py_compile` 全部源码/脚本通过，`bash -n scripts/demo.sh` 通过；
- `scripts/selfcheck.py` → **21/21 PASS，SELFCHECK_PASS**；
- 真实 Uvicorn + `scripts/live_check.py` 快速阶段 → **38/38 PASS，LIVE_CHECK_PASS**；
- 真实墙钟 `--expiry` → 快速 38 项 + 到期 4 项共 **42/42 PASS**（见 7.4，
  原始日志 `expiry-live-result.log`），观测到旧分钟桶按原分钟自然到期；
- `bash scripts/demo.sh` 端到端走查退出码 0，隔离/拒收/重算各步输出与预期一致；
- `curl /docs` 200 且 HTML 引用 `/static/swagger/...`，bundle/css 分别以
  `text/javascript`、`text/css` 返回完整字节数；`/openapi.json` 含全部 16 条路径，
  `collector_id` 为可空字段、`IsolationAck` 等新模型字段齐全；
- 额外手工边界验证：无数据编号隔离返回零快照、隔离后多轮 K 切换全程对账、
  隔离后时钟推进剩余来源按原分钟到期、8 线程并发重复隔离恰好一次生效且快照全等；
- `docker-compose.yml` 经 PyYAML 解析与结构断言（端口、build、healthcheck、
  环境变量）；Dockerfile 健康检查命令与镜像内 Python 版本兼容（本环境无 Docker
  守护进程，未实际构建，见第 9 节）。

## 9. 未完成项与限制（如实说明）

1. **未能在本环境实际运行 Docker Compose**：环境中没有 `docker`/`docker compose`
   二进制与守护进程，当前用户 uid=1001 无 sudo/apt 装包权限，且
   `unshare -Ur` 被禁（无法 rootless Docker）。因此 Compose/Dockerfile 只做了
   YAML 解析与逐行审查，镜像构建与 `compose up` 需在有 Docker 的环境执行
   （预期一条命令即可；应用本身已用同版本 Python 3.11 + 钉选依赖在 venv/uvicorn 实测，
   本次未引入任何新依赖，镜像构建面与上一版相同）。
2. **纯内存、单进程**：重启或 `docker compose down` 数据与隔离记录一并丢失；当前
   模型匹配任务的分钟级短时窗口与演示/值班排障场景。若要多副本水平扩展或持久化，
   需把 `MinuteStore` 换成 Redis（按 `route:customer:collector:minute` 哈希/排序集合
   + TTL 600s，隔离集放独立共享 KV）或类似存储，并把配置放共享 KV；接口与对账逻辑
   可保持不变。
3. **隔离为单向策略**：任务只要求“隔离生效后拒收并撤回”，未提供解除隔离接口；
   值班误操作只能等待进程重启或调 `POST /v1/admin/reset`（会清空全部内存态）。
   如后续需要“恢复”，可追加一个把编号移出隔离集的端点（已入账的历史单元格已被
   物理清扫，恢复只影响此后的新上报，这一语义需在接口文档中明确）。
4. **未做鉴权/限流/审计**：任务未要求；隔离接口属于管理操作，生产接入时应在前面
   加认证与审计日志，并可考虑上报批量接口（当前为单笔 `POST /v1/records`，
   已预留清晰的批量扩展点）。
5. **普通客户排名规则**采用窗口请求量（并列看 5xx、再看名字），这是确定性的
   合理默认；若值班希望按“最近活跃”或 5xx 优先排序，只需改 `store.query` 中
   `regular_rows` 的排序键，分区与对账不受影响。
6. `?at_minute=` 与 `/v1/admin/reset`、`/v1/demo/seed` 是为可测试性和 /docs 演示
   提供的只读回看/管理辅助接口；生产部署可按需要移除或加权限。隔离状态是**当前
   生效策略**，`at_minute` 回看不会让已隔离编号在历史窗口中“复活”（一次查询一个
   隔离状态）；若未来需要带时间轴的隔离历史回放，需额外持久化隔离生效分钟。
