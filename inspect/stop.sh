#!/usr/bin/env bash
# 停止 run_all.sh / 手动启动的合成服务。
set -euo pipefail
cd "$(dirname "$0")"
if [[ -f runtime/server.pid ]]; then
  PID="$(cat runtime/server.pid)"
  if kill -0 "${PID}" 2>/dev/null; then
    kill "${PID}" 2>/dev/null || true
    echo "[stop] 已停止服务进程 ${PID}"
  fi
  rm -f runtime/server.pid
else
  pkill -f "synthetic_service.py" 2>/dev/null || true
  echo "[stop] 已按进程名清理 synthetic_service.py"
fi
