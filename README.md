# pointwise-delivery —— 不同确认粒度的双消息服务与可切换桥

实现：源服务 **A 按条确认（per-entry）**，目标服务 **B 按段确认（per-segment）**；
连接二者的桥维护一份**可独立复算的点条↔段进度映射**，支持 A→B 积压追平后
**反向切换到 B→A**，并用 epoch 栅栏处理“旧桥仍在重试未确认段”的僵尸世代。

全部为 Python 3.11 标准库实现，存储是真实 fsynced 文件（JSONL + 原子 JSON），
崩溃测试包含：14 个逐崩溃点矩阵、60 个随机种子战役（1600+ 次注入崩溃）、
以及一个真实 `SIGKILL` 子进程测试（30+ 次真实杀进程）。

## 快速运行

```bash
# 0) 一键全量验证（编译 + 矩阵 + 60 种子 + SIGKILL 子进程 + 空间基准，约 7 分钟）
bash scripts/run_all.sh

# 1) 完整混沌测试：14 个崩溃点矩阵 + 60 个随机种子（约 5 分钟，fsync 密集）
python3 tests/run_chaos.py 60
#    只跑矩阵 / 只跑种子：
python3 tests/run_chaos.py --matrix-only
python3 tests/run_chaos.py 40 --seeds-only

# 2) 真实子进程 SIGKILL 测试（约 15 秒）
python3 tests/test_subprocess_chaos.py

# 3) 空间测量（低延迟单条 vs 攒段 K，结果写 results/space_report.json）
python3 -m bridge_lab.space_bench

# 4) 单场景演示（保留目录、打印日志）
python3 -m bridge_lab.cli campaign --seed 7 --keep --verbose

# 5) CLI 手工流程
python3 -m bridge_lab.cli init --dir /tmp/lab
python3 -m bridge_lab.cli bridge --dir /tmp/lab --role AB --policy batch --k 8
python3 -m bridge_lab.cli switch-begin --dir /tmp/lab --cut-a 48
python3 -m bridge_lab.cli gate --dir /tmp/lab --cut-a 48      # 接手条件，全过 rc=0
python3 -m bridge_lab.cli switch-commit --dir /tmp/lab
python3 -m bridge_lab.cli bridge --dir /tmp/lab --role BA
python3 -m bridge_lab.cli verify --dir /tmp/lab --manifest <manifest.json>
```

## 代码地图

| 文件 | 职责 |
|---|---|
| `bridge_lab/durable.py` | fsync JSONL 追加、原子 JSON、文件锁、审计日志、`Faults` 崩溃注入 |
| `bridge_lab/model.py` | `Entry`/`Segment`、全局 `msg_id`/`seg_id` 确定性身份、哈希 |
| `bridge_lab/gate.py` | `control.json` 方向状态机、单调 `fence_epoch`、令牌与栅栏授权 |
| `bridge_lab/services.py` | `PointwiseService`(A) 与 `SegmentService`(B)：幂等索引、group 确认游标 |
| `bridge_lab/journal.py` | 桥侧 append-only 进度账本（映射的工作副本）与回放 |
| `bridge_lab/mapping.py` | **纯函数复算进度映射** + `takeover_conditions` 接手六条件 |
| `bridge_lab/bridge.py` | AB/BA 桥：攒段策略、幂等恢复循环、`StaleBridgePublisher` 僵尸 |
| `bridge_lab/verify.py` | 终态不变量校验：不丢 / 不环 / 重复可解释 |
| `bridge_lab/chaos.py` | 确定性随机战役引擎（两波流量 + 脚本化未确认段 + 切换 + 僵尸） |
| `bridge_lab/space_bench.py` | 空间实测与恢复工作集 |
| `tests/run_chaos.py` | 崩溃点矩阵 + 多种子战役运行器，产出 `results/chaos_report.json` |
| `tests/test_subprocess_chaos.py` | 真实子进程 + SIGKILL 端到端测试 |
| `DESIGN.md` | 形式化映射、切换/接手条件、崩溃论证、测试结论 |
| `SPACE.md` | 空间模型与实测数据 |

## 核心结论（详见 DESIGN.md / SPACE.md / results/）

- 60 个随机种子、1649 次注入崩溃、14 个崩溃点场景、33 次真实 SIGKILL
  （归档运行 `results/subprocess_test.txt`；多次运行 33–34，测试断言 ≥20）后：
  **零环发、零吞消息、零不可解释重复**；每次崩溃后 `recompute_mapping` 与桥账本一致。
  合并报告 `results/chaos_report.json`（matrix=14 + seeds=60，failures=0）。
- 防环是三层的：来源标签路由（`origin` 钉死方向）+ 全局幂等身份（`msg_id`/`seg_id`）
  + 单调 epoch 栅栏（旧世代写在服务边界被拒）。
- 空间权衡：低延迟模式每消息一条段、映射行数=N，元数据放大最大、恢复单元=1 条；
  攒段模式映射行数=⌈N/K⌉，段帧/映射开销摊薄 K 倍，代价是单次恢复重放单元=K 条载荷
  （峰值缓冲 `K·P`）。实测见 `SPACE.md`。
