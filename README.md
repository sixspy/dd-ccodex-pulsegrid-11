# PulseGrid（47）— 变电站远动调度台

**所属领域**：系统与存储
**子方向**：畸形字节流 · 电力远动
**帧机理**：IEC 60870-5-104 APCI/ASDU

调度台是一整屏：顶上当班条，左侧间隔树，中间字节入流和即时译码，底下遥测册、隔离廊、链路窗。

## 一键起

```bash
docker compose up -d --build
```

浏览器 http://127.0.0.1:15121  工牌 `grid01` / 口令 `grid01`

## 本地

```bash
pip install -r requirements.txt
set PULSEGRID_DB=data/pulsegrid.sqlite
set PYTHONPATH=backend
uvicorn pulsegrid.app:app --host 0.0.0.0 --port 15111
pytest -q
python scripts/count_loc.py
```

## PG-LATE-11（第 11 刀 · 激活确认迟到覆盖）口径

本任务**选定甲路径（硬拒）**，不再与乙路径（隔离待裁定）混用：

- 迟到的激活确认（`COT=7`）到达时，若该 `(公共地址, IOA)` 已有「已落正式」基线，
  由 `pulsegrid/pipeline/late_guard.py` 在时序防覆面直接裁定
  `LATE_ACT_COVER`：帧裁决为隔离，**不向 `telemetry_ledger` 写任何行**（遥测册对该测点零增改口）；
- 迟到帧整帧写入 `quarantine_lane` 留痕（隔离廊可见原因码、说明与原始十六进制），
  这是拒覆留痕，不是「收入隔离廊等待裁定、再回盖」的乙路径；
- 判旧证据：报文 CP56/CP24 时标早于基线时标（`cover_at < act_at`，任意正式帧适用）；
  无时标/不可比时，对 `COT=7` 激活确认按到达次序水位硬拒；时标明确更新的后继确认正常入册；
- 新增 `GET /api/ledger/current`（每测点现行基线）与 `GET /api/ledger/suite-board`
  （批次账实计数 + 唯一裁定）。含 `LATE_ACT_COVER` 的批次裁定为 `late_rejected`，
  `success=false`，齐套看板与顶部药丸绝不把它标成最新成功；
- `Dispatcher` 入册锁 + `SqliteStore` 连接锁把「读基线→裁定→写册/入廊」串行化，
  两路迟到确认并发冲刷同一测点也不可能双写覆盖；拒覆中位耗时预算 `REJECT_MEDIAN_BUDGET_MS=50ms`。

三面一致性由 `tests/test_cut11_late_cover.py` 固化（甲路径主场景、旧时标、批内乱序、
单调前进不误伤、预览无副作用、16 路并发、60 包中位耗时）。真实验证还包括：
对运行中的 uvicorn 跑 128 路并发 + 200 包连续冲刷（全部 200、零覆盖、中位约 8–14ms），
以及 Chromium 真实登录并在页面内亲手复现一次迟到拒覆（五个可见区域 + 齐套看板全部断言通过）。
