#!/usr/bin/env bash
# 一键启动合成服务并执行本地合成巡检批次。
# 用法: ./run_all.sh [port]
set -euo pipefail
cd "$(dirname "$0")"

PORT="${1:-${PORT:-18080}}"
BASE_URL="http://127.0.0.1:${PORT}"
mkdir -p runtime evidence/runs

if curl -sf --max-time 2 "${BASE_URL}/healthz" >/dev/null 2>&1; then
  echo "[run_all] 服务已在 ${BASE_URL} 运行，直接执行巡检"
else
  echo "[run_all] 启动合成服务 :${PORT}"
  nohup python3 -I synthetic_service.py --host 127.0.0.1 --port "${PORT}" \
      --runtime-dir "$(pwd)/runtime" >> runtime/server.log 2>&1 &
  echo $! > runtime/server.pid
  for i in $(seq 1 40); do
    if curl -sf --max-time 1 "${BASE_URL}/healthz" >/dev/null 2>&1; then break; fi
    sleep 0.5
  done
fi

curl -sf "${BASE_URL}/healthz" || { echo "[run_all] 服务启动失败，见 runtime/server.log"; tail -50 runtime/server.log; exit 1; }

echo "[run_all] 执行巡检驱动"
python3 -I run_inspection.py --base-url "${BASE_URL}"

echo
echo "[run_all] 完成。打开界面查看证据与追回原始响应:"
echo "          ${BASE_URL}/ui/index.html"
echo "          最新报告: evidence/inspection-report-latest.md"
