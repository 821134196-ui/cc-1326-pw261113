# /workspace

本仓库的巡检交付物位于 [`inspect/`](inspect/README.md)：一套服务变更后的本地合成巡检栈
（缓存穿过、后台部分写、同探测标识旧结果重放、三类现场判定、点式重跑与界面追回原始响应）。

```bash
cd inspect && ./run_all.sh
# 控制台: http://127.0.0.1:18080/ui/index.html
# 报告:   inspect/evidence/inspection-report-latest.md （最新批次 40/40 断言通过）
```

详见 [`inspect/README.md`](inspect/README.md)。
