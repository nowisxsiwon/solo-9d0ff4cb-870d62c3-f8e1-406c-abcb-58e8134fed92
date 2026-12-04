#!/usr/bin/env bash
# Interactive walkthrough of the gateway customer-metrics API.
# Usage: bash scripts/demo.sh [BASE_URL]
# Requires: curl, and optionally jq + python3 for pretty output/checks.
set -euo pipefail

BASE_URL="${1:-${BASE_URL:-http://127.0.0.1:8000}}"
ROUTE="order-api"

say() { printf '\n\033[1m=== %s ===\033[0m\n' "$*"; }
pp() { if command -v jq >/dev/null 2>&1; then jq .; else cat; fi; }

say "0. 健康检查与当前分钟（分钟字段用纪元分钟）"
curl -fsS "$BASE_URL/healthz" | pp
NOW_MIN=$(curl -fsS "$BASE_URL/v1/clock" | python3 -c 'import sys,json;print(json.load(sys.stdin)["now_minute"])')
echo "now_minute=$NOW_MIN  受理窗口: $((NOW_MIN-4)) .. $NOW_MIN"

say "1. 一键写入演示场景（也可在 /docs 调 POST /v1/demo/seed）"
curl -fsS -X POST "$BASE_URL/v1/demo/seed" | pp

say "2. 查询 $ROUTE：当前+前四分钟，K=3、优先名单=[vip-troubleshoot]"
curl -fsS "$BASE_URL/v1/routes/$ROUTE/stats" | pp

say "3. 同时调整 K=2 与优先名单（把 regular-alpha 提为优先，beta 被挤出到其他）"
curl -fsS -X PUT "$BASE_URL/v1/routes/$ROUTE/config" \
  -H 'Content-Type: application/json' \
  -d '{"k":2,"priority_customers":["vip-troubleshoot","regular-alpha"]}' | pp

say "4. 再次查询：分项变化，总数与对账不变量"
curl -fsS "$BASE_URL/v1/routes/$ROUTE/stats" | python3 -c '
import sys, json
s = json.load(sys.stdin)
print("totals:", s["totals"], "flat:", s["total_requests"], s["total_errors_5xx"])
print("customers:", [(c["customer"], c["tier"], c["requests"], c["errors_5xx"]) for c in s["customers"]])
print("other:", (s["other"]["requests"], s["other"]["errors_5xx"]))
print("reconciliation:", s["reconciliation"])
assert s["reconciliation"]["match"], "reconciliation broken"
assert sum(c["requests"] for c in s["customers"]) + s["other"]["requests"] == s["total_requests"]
assert sum(c["errors_5xx"] for c in s["customers"]) + s["other"]["errors_5xx"] == s["total_errors_5xx"]
print("DEMO_RECONCILIATION_OK")
'

say "5. 上报一笔新请求（当前分钟），随后查询"
curl -fsS -X POST "$BASE_URL/v1/records" -H 'Content-Type: application/json' \
  -d "{\"route\":\"$ROUTE\",\"customer\":\"vip-troubleshoot\",\"status_code\":503,\"minute\":$NOW_MIN}" | pp
curl -fsS "$BASE_URL/v1/routes/$ROUTE/stats" | python3 -c '
import sys, json
s = json.load(sys.stdin)
vip = next(c for c in s["customers"] if c["customer"] == "vip-troubleshoot")
print("vip-troubleshoot now:", vip["requests"], "requests /", vip["errors_5xx"], "5xx")
print("reconciliation match:", s["reconciliation"]["match"])
'

say "完成。浏览器打开 $BASE_URL/docs 可交互重试。"
