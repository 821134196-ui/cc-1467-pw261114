# 设计文档：确认粒度不对称的双服务桥、可复算进度映射与安全反向切换

## 1. 问题与约束

系统中有两个消息服务，确认粒度不同：

| 服务 | 日志单元 | 确认粒度 | 在 A→B 方向中的角色 |
|---|---|---|---|
| **A**（`PointwiseService`） | 条目 `Entry`，稠密序号 `a_seq = 1..N` | **按条确认**：消费者对每个 `a_seq` 单独 `ack`；生产侧每次 `append` 也逐条返回持久化确认 | 源端：桥逐条拉取、逐条 ack |
| **B**（`SegmentService`） | 不可变**段** `Segment`，稠密段号 `b_seg = 1..M`，段内有序成员 | **仅按段确认**：`put_segment` 整段 fsync 后返回一个段 ack；反向时消费者对 `b_seg` 整段 `ack` | 目标端：桥一次发布一整段、只收一个段确认 |

桥的任务是把两种偏移空间互相翻译。额外的硬性场景要求：

1. A→B 积压追平后，系统必须能**反向切换**为 B→A；
2. 切换时刻，**旧桥世代可能仍在重试它已密封但未收到 B 段确认的段**（崩溃恢复 / 僵尸进程）；
3. 桥与服务经历**多次独立崩溃**后，不得出现：环发（消息在 A↔B 间循环复制）、吞消息、不可解释的重复；
4. 进度映射必须**可复算**，接手条件必须可判定；
5. 分别记录“低延迟转发”与“攒段恢复”所需空间（实测见 [`SPACE.md`](./SPACE.md)）。

实现是 Python 3.11 标准库、单机文件存储；所有状态转移都先 `fsync` 落盘再继续。
崩溃测试分两层：进程内故障注入（丢弃 actor、从磁盘重开，覆盖每个崩溃窗口）与
真实子进程 `SIGKILL`（`tests/test_subprocess_chaos.py`）。

---

## 2. 身份模型：防环的地基

所有消息有全局唯一、带**来源前缀**的身份，桥接只复制、永不改身份：

- A 原生条目：`msg_id = "A:{a_seq}"`，`origin = "A"`；
- B 原生段内成员：`msg_id = "B:{b_seg}:{b_idx}"`，`origin = "B"`；
- AB 桥写入 B 的段携带原 A 成员的 `msg_id`/`origin="A"`/`a_seq` 引用与载荷哈希；
- BA 桥写入 A 的条目沿用原 `msg_id`，`origin="B"`，并在 `meta` 中记录
  `{route:"BA", b_seg, seg_id, b_idx}`  provenance。

段身份是**由范围确定性派生**的幂等键：

- AB 段：`seg_id = "AB-{a_lo:06d}-{a_hi:06d}"`。同一段无论被旧桥还是接管桥
  重试多少次、用哪个世代的令牌，键都相同；
- B 原生段：`seg_id = "BN-{b_seg:06d}"`。

每个段还有 `content_sha = sha256({seg_id, 有序成员(msg_id,origin,payload)})`，
每个成员有 `sha = sha256(msg_id+payload)`。服务端幂等规则：

- A `append(msg_id)`：`msg_id` 已存在 → 返回原 `seq`（审计记 `idempotent`），
  不新增记录；
- B `put_segment(seg_id)`：`seg_id` 已存在且 `content_sha` 相同 → 返回原段 ack
  （`idempotent=true`）；同键不同内容 → `ConflictError`（说明映射/身份被破坏，
  测试中会直接失败）。

---

## 3. 可复算的进度映射

映射不依赖桥的内存。权威数据是磁盘上的四份持久日志/状态：

```
<root>/
  control.json                 # 方向阶段 + 单调 fence_epoch + cut_a
  audit.jsonl                  # 全部 RPC 尝试（含被栅栏拒绝的尝试由调用方计数）
  a/entries.jsonl              # A 条目日志（seq, msg_id, origin, payload, meta）
  a/group_acks.json            # 每个消费组的按条 ack 集合，如 {"cg-ab":[1,2,...]}
  b/segments.jsonl             # B 段日志（b_seg, seg_id, route, publish_epoch, members, content_sha）
  b/group_acks.json            # {"cg-ba":[1,2,...]} 按段 ack
  bridge_ab/journal.jsonl      # AB 桥事件账本（映射的工作副本）
  bridge_ab/lease.json         # 桥世代租约（term/instance/epoch）
  bridge_ba/journal.jsonl      # BA 桥事件账本
```

### 3.1 映射行（`bridge_lab/mapping.py::recompute_mapping` 的输出）

**AB 映射行**（从 B 中 `route=="AB"` 的段重建，按 `b_seg` 排序）：

```
R^AB_s = {
  dir: "AB", seg_id, b_seg, publish_epoch,
  a_lo, a_hi,                       # 由成员的 a_seq 引用取 min/max，并要求连续
  members: [{msg_id, origin, a_seq, sha, present_in_a, sha_match}],
  content_sha
}
```

并导出覆盖函数 `C_AB: a_seq -> seg_id`（要求区间连续、互不重叠）。

**BA 映射行**（对 B 的每个段重建，含 AB 派生段与 B 原生段）：

```
R^BA_t = {
  dir: "BA", b_seg, seg_id, route, kind: "ab-derived"|"b-native",
  acknowledged_by_ba_group: bool,
  members: [{msg_id, origin, b_seg, b_idx, a_seq(in A), in_a}]
}
```

另外从 A 中 `meta.route=="BA"` 的条目重建 `ba_forward: [{a_seq, msg_id, meta}]`，
并逐条回链 B 段成员校验载荷与 `b_idx`。

**进度前沿**：

- `F_A = contiguous(ackset(cg-ab))`：从 1 开始连续被按条确认的最大 `a_seq`；
- `F_B = contiguous(ackset(cg-ba))`：从 1 开始连续被按段确认的最大 `b_seg`。

复算过程同时产出 `issues[]`：重复 `seq/msg_id/seg_id`、哈希不符、载荷不一致、
区间不连续、覆盖重叠/缺口、路由来源泄漏、BA provenance 断链等。终态要求
`issues == []`。

### 3.2 为什么“可以复算”

1. 映射的**身份与范围信息全部冗余在目标侧日志**里：B 段成员自带 A 的 `msg_id/a_seq`
   与载荷哈希；A 中 BA 条目自带 `b_seg/seg_id/b_idx`。即使桥的账本丢失，
   仅凭 A/B 日志就能重建同一张表；
2. 桥账本 `journal.jsonl` 是 append-only 事件流（`seg_sealed → seg_published →
   a_acked → row_done`；BA 对应 `ba_seg_start → ba_entries_published →
   ba_b_acked → row_done`），`journal_matches_recompute()` 把每个 **done** 行与
   复算行逐字段比对（`seg_id/b_seg/a_lo/a_hi/成员 msg_id 顺序`），并要求每个
   复算 AB 段都有 done 账本行；
3. 测试在**每次崩溃重启后**与最终收敛时都调用复算；战役断言
   `AB_journal_equals_recompute` 与 `BA_journal_all_segments_done`。

### 3.3 “追完”的精确定义与切换屏障

切换由协调者在 A 静默点发起：`Control.begin_switch(cut_a = A.tail_seq)`。
`control.json` 原子改写（temp+fsync+rename+目录 fsync）为
`phase=SWITCHING, fence_epoch+=1, cut_a`。

栅栏规则同时让 A 原生生产者在离开 `AB` 阶段后被拒（`authorize_producer`：
A 原生写入仅在 `phase==AB` 放行；B 原生写入仅在 `phase==BA` 放行）。
因此 `cut_a` 是**硬屏障**：切换开始后不可能再有 `a_seq > cut_a` 的 A 原生消息
（桥的 BA 写入走另一条带令牌的授权路径，且只在 `BA` 阶段放行）。

---

## 4. 桥协议与崩溃窗口恢复

桥每次 `step` 都遵循 **先对账恢复、再前进** 的幂等循环；所有外部调用都可安全重试。

### 4.1 AB（A→B，条 → 段）

```
step_ab():
  replay journal → rows
  for each unfinished AB row r (按 a_lo 排序):  complete_ab_row(r)
  F_A = A.contiguous_frontier("cg-ab")
  entries = A.fetch(F_A, policy.max_entries)   # latency: K=1; batch: K
  routed  = entries with origin == "A"
  if none: return idle
  seg_id = AB-<first.seq>-<last.seq>           # 确定性
  append journal {ev:seg_sealed, seg_id, a_lo,a_hi, members:[ref+sha]}  # fsync
  complete_ab_row(row):
      members = 从 A 日志按 a_seq 回读载荷，重建成员（账本不存载荷）
      ack = B.put_segment(seg_id, members, token)   # 整段确认；幂等
      [crash window W2: B 已 fsync、ack 响应丢失]
      append journal seg_published (b_seg, sha, idempotent)
      for seq in row.a_seqs (升序):
          A.ack_entry(seq, token)                   # 逐条确认；幂等
          [crash window W3: 确认到一半]
      append a_acked; append row_done
```

策略：`latency` 即 `K=1`，每条消息立即成段转发，延迟最低；`batch` 为
`K∈{2,4,8,16,...}`（或字节阈值），一次取满 K 条成段；最后不足 K 的尾部
在切换屏障处自然成段（战役的 wave-2 专门构造该窗口）。

### 4.2 BA（B→A，段 → 条）

```
step_ba():
  replay BA journal; complete unfinished rows
  seg = B.next_unacked("cg-ba")                  # b_seg = F_B+1
  if none: return idle
  append journal ba_seg_start (b_seg, seg_id, members refs)
  complete_ba_row(row, seg):
      for m in seg.members (有序):
          if m.origin == "A":
              # AB 派生段：这些 A 原生条目本就在 A，只校验存在与载荷，不重发
              assert A.find_by_msg_id(m.msg_id) 且 payload 一致
          else:  # origin == "B"
              A.append(payload, msg_id=m.msg_id, origin=B,
                       meta={route:BA,b_seg,seg_id,b_idx}, token=BA)  # 逐条确认
              # 幂等：崩溃重试时 A 返回原 a_seq
      append ba_entries_published {msg_id -> a_seq}
      B.ack_segment(b_seg, token, "cg-ba")      # 全部条目在 A 持久后才整段 ack
      append ba_b_acked; append row_done
```

关键顺序：**B 段确认是最后一步**。任何在“条目已入 A、段未 ack”之间的崩溃，
重启后重放段：A 的 `msg_id` 幂等去重，然后补发段 ack。反向翻译因此是
“K 个条级确认 ⇒ 1 个段级确认”，且不会提前确认。

### 4.3 崩溃窗口矩阵（`tests/run_chaos.py` 逐点强制）

| 注入点 | 崩溃时已持久化的状态 | 重启恢复动作 |
|---|---|---|
| `a.append_fsync` | A 条目行已 fsync，审计 ok 未写 | BA 重发同 `msg_id` → A 幂等返回原 seq |
| `a.ack_saved` | A ack 集合已原子改写 | 重放行时重复 `ack_entry`（幂等），前沿继续 |
| `b.segment_fsync` | B 段行已 fsync，段 ack/审计未写 | 同 `seg_id` 重放 → B 幂等返回原 `b_seg` |
| `b.ack_saved` | B 组段 ack 已持久 | BA 重跑完成路径，`ack_segment` 幂等 |
| `ab.after_seal` | AB `seg_sealed` 账本已落盘，段未发布 | 接管/重启桥按账本发布（战役脚本化的“旧桥未确认段”） |
| `ab.b_after_put` | B 已确认段，桥未记 `seg_published` | 重放 → `put_segment` 幂等 → 补账本 |
| `ab.journal_published` | 发布事件已落盘，A 未 ack | 直接进入逐条 ack |
| `ab.a_ack` | 段内部分 A 条目已 ack | 整段 seq 重新 ack（幂等） |
| `ab.done` / `ba.done` | done 事件已落盘 | 重放即终态，无副作用 |
| `ba.after_start` | BA 行已建，条目未发布 | 从 B 段重读载荷，全部重发（A 幂等） |
| `ba.a_append` | 某个 B 条目已入 A | 后续/重试由 `msg_id` 去重 |
| `ba.journal_published` | 全部 A 条目已持久，B 段未 ack | 补段 ack |
| `ba.b_after_ack` | B 段 ack 已持久，done 未写 | 补 done 事件 |

每个矩阵场景以 `prob=0` 只强制一个点（外加战役脚本的 seal 崩溃），全部收敛并通过
12 项终态校验。

---

## 5. 反向切换协议与接手条件

### 5.1 状态机与栅栏令牌

`control.json` 的 `fence_epoch` 单调递增，每次阶段转移 +1；桥进程启动时用当前
epoch 铸造不可变 `BridgeToken(bridge_id, role, epoch, instance_id, pid)`。
服务在每个写/ack RPC 入口调用 `Control.authorize_bridge(token, op)`，规则：

| RPC | 允许的 phase | 允许的 role | epoch |
|---|---|---|---|
| `B.put_segment`（AB 发布段） | `AB`, `SWITCHING` | `AB` | `== fence_epoch` |
| `A.ack_entry`（AB 确认源条目） | `AB`, `SWITCHING` | `AB` | `== fence_epoch` |
| `A.append`（BA 发布条目） | `BA` | `BA` | `== fence_epoch` |
| `B.ack_segment`（BA 确认源段） | `BA` | `BA` | `== fence_epoch` |
| 原生生产者写 A | `AB` | producer cred target=A | — |
| 原生生产者写 B | `BA` | producer cred target=B | — |

旧 epoch 令牌**永远**不会重新有效（epoch 单调），因此旧桥/僵尸的任何写在服务
边界即抛 `FencedError`，发生在任何日志变更之前。

### 5.2 两阶段切换（把“未确认段”显式纳入接手）

```
稳态 AB：control={phase:AB, epoch:1, primary:A}，AB 桥世代 token epoch=1
   │
   │ 1) 第一波 A 流量在混沌下追平；再追加一小批 wave-2 消息
   │    （战役中用专用 Faults 强制在 ab.after_seal 崩溃）
   │    → 留下恰好一个 sealed-but-unpublished 段 P（旧桥视角的未确认段）
   ▼
begin_switch(cut_a)：control={phase:SWITCHING, epoch:2, cut_a=N}
   │   —— epoch 1 的所有 AB 令牌即刻被栅栏；A 原生写入冻结
   │
   │ 2) 僵尸旧桥（epoch=1 令牌）多次重试发布 P：全部 FencedError（计数取证）
   │
   │ 3) 接管 drain 桥以 epoch=2 令牌打开同一 bridge_ab 账本，
   │    新 instance/term 写 lease.json；在随机崩溃下反复重启（每次重新
   │    铸造 epoch=2 令牌、回放账本、幂等对账），把 A[1..cut] 全部闭环
   ▼
takeover_conditions(root, cut_a) == ok  （见 5.3）
   │
   │ 4) 切换前再做一轮 epoch=1 僵尸重试 → 仍被拒
   ▼
commit_switch()：control={phase:BA, epoch:3, primary:B}
   │   —— AB 数据面彻底关闭；epoch=2 的 drain 令牌也同时过期
   │
   │ 5) 提交后 epoch=1 僵尸再重试 → 因 phase=BA + epoch 过旧被拒
   ▼
BA 桥（epoch=3）从 cg-ba 游标消费全部 B 段：
   先走过 AB 派生段（校验 A 中已存在的 A 原生条目并推进段 ack），
   再把 B 原生段的 B-origin 成员逐条幂等写入 A，最后整段 ack。
```

战役引擎（`bridge_lab/chaos.py`）在每个种子里完整执行上述脚本，并在 drain 与
BA 阶段叠加随机崩溃；`tests/test_subprocess_chaos.py` 用真实进程执行同一协议。

### 5.3 接手条件（`mapping.takeover_conditions`，可复算、可命令行判定）

`gate --cut-a N` 逐项检查，全部为真才允许 `commit_switch`：

- **T1 屏障登记**：`control.phase == SWITCHING` 且 `control.cut_a == cut_a`；
- **T2 屏障精确**：`A.tail_seq == cut_a`（切换后 A 原生写入被栅栏冻结，
  不存在屏障外的 A 原生条目）；
- **T3 覆盖完整且唯一**：复算的 AB 行覆盖集合恰为 `{1..cut_a}`，无缺失、
  无超出、无重叠、每行 A 序号连续；
- **T4 目标段已按段确认且内容一致**：每个覆盖段都存在于 B 日志（B 的段确认
  即 fsync 后的持久段记录），`content_sha`、成员载荷与 A 日志全部校验通过；
- **T5 源端按条确认收敛**：`F_A(cg-ab) >= cut_a`（A 的逐条 ack 已追平屏障）；
- **T6 账本与复算一致**：`journal_matches_recompute()` 通过
  （每个 done 行的 `seg_id/b_seg/范围/成员顺序` 与独立复算相同，无缺失行）。

栅栏有效性另由测试取证：战役中僵尸尝试次数与 `FencedError` 计数写入 manifest，
终态校验 `stale_generation_fenced` 要求 `fence_rejections > 0`；子进程测试中
僵尸驱动在切换前后共发起 6 次重试，全部被拒。

**为什么“旧桥仍试图发布未确认段”不会破坏接手**：

1. 若旧桥令牌是当前 epoch 但进程是旧世代？本设计中 epoch 在 `begin_switch`
   时单调 +1，旧世代持有的令牌必然过期；服务先鉴权后写日志，拒绝无副作用；
2. 即便假设栅栏失效（纵深防御），旧桥重试的 `seg_id` 是范围确定性的，接管桥
   可能已经发布同一概念段：B 的幂等键 + 内容哈希使重试返回同一 `b_seg` 的原 ack，
   不会产生第二个段；
3. 旧桥即使把段写进 B，其成员 `origin` 全为 A；BA 桥按来源路由，不会把
   A-origin 成员当作 B→A 的新消息回写（只校验已存在），因此不会形成环。

---

## 6. 环发 / 吞消息 / 重复的论证与测试

### 6.1 防环（环发）

环的必要条件是“一条消息被桥当作新数据反向再复制一次”。设计用三道独立机制
切断：

1. **来源钉死路由（主防线）**：AB 桥只转发 `origin=="A"` 的 A 条目；BA 桥只把
   `origin=="B"` 的段成员发布到 A；`origin=="A"` 的 B 段成员在 BA 侧只做
   存在性校验与段游标推进。桥接副本永久保留原 `msg_id/origin`，所以一条
   A 原生消息永远只会在 AB 方向被逻辑转发一次，B 原生消息同理；
2. **全局幂等身份**：即使路由 bug 或崩溃重试导致同一 `msg_id/seg_id` 再次发布，
   A/B 的唯一索引与内容哈希把它折叠为同一条 canonical 记录；
3. **epoch 栅栏**：切换后旧方向世代无法写入目标服务，杜绝“旧 AB 桥在 BA
   阶段继续把 A 段灌回 B、与新 BA 流交织”的竞争。

终态校验从数据本身验证路由不变量：

- 每个 `route=="AB"` 的 B 段成员 `origin` 集合恰为 `{A}`；
- 每个 `route=="B-NATIVE"` 的段成员 `origin` 集合恰为 `{B}`；
- A 中每个 `meta.route=="BA"` 条目 `origin=="B"` 且 provenance 回链正确；
- 全库 `msg_id` 宇宙精确等于“AB 工作量 ∪ BA 工作量”，无额外记录、无重复
  canonical 记录（`universe_A_exact` / `universe_B_exact_and_unique_members`）。

### 6.2 不吞消息

- AB 方向：桥只有在 B 段确认后才 ack A 条目；任何崩溃都使未 ack 条目留在
  A 日志与 cg-ab 前沿之后，重启的“恢复+前进”循环必然重新覆盖；切换 T3/T5
  把“屏障内每条 A 都有 B 段且 A 已 ack”作为提交前提；
- BA 方向：桥只有在段内每个 B-origin 成员都被 A 逐条持久确认后才 ack B 段；
  崩溃后段游标不动，重放幂等补齐；
- 终态按 workload manifest 逐条核对：每条生产消息在来源服务存在、在目标服务
  恰好一个副本且载荷一致（`loss_AB_messages_delivered_to_B`、
  `loss_BA_messages_delivered_to_A`）。战役还故意在切换点留下未确认段并由
  drain 接管，证明该窗口不丢。

### 6.3 不可解释的重复

系统允许**传输层重试重复**（at-least-once + 幂等），但要求每个重复都可解释、
且 canonical 存储中每身份恰一条：

- 服务审计 `audit.jsonl` 记录每次 RPC 的 `ok / idempotent / ack_idempotent /
  conflict` 与键、actor、epoch；
- 校验器要求每个幂等命中要么有同键更早的 `ok` 审计（响应丢失后的重试），
  要么对应持久化钩子在战役崩溃点集合中（fsync 已完成但进程在写审计/返回前
  死亡）——见 `all_idempotent_hits_explained_by_prior_attempt_or_crash`；
- 唯一性扫描保证重复尝试全部被幂等层折叠；测试报告中的 `idempotent_hits`
  即“被折叠的可解释重复”计数。

### 6.4 测试规模与结果（复现命令见 README）

| 测试层 | 规模 | 崩溃/杀死次数 | 结果 |
|---|---|---|---|
| 逐崩溃点矩阵 `tests/run_chaos.py --matrix-only` | 14 个强制窗口场景 | 每场景 2 次（目标点+脚本 seal），栅栏拒绝 7–11 次 | **14/14 PASS** |
| 随机种子战役 `tests/run_chaos.py 60` | 60 个种子，策略/批次/载荷/崩溃概率随机 | **1649** 次注入崩溃，每种子 ≥5（最多 61）；累计 635 次栅栏拒绝、3100 次幂等命中全部可解释 | **60/60 PASS** |
| 真实进程测试 `tests/test_subprocess_chaos.py` | 38 个桥 CLI 进程世代 + init/gate/verify 等控制命令 | 归档运行 **33 次真实 SIGKILL**（32 次按段边界确定性自 kill + 1 次外部 `kill -9`；历次 33–34，断言阈值 ≥20），6 次僵尸栅栏全部被拒 | **PASS**，12/12 校验、`cli verify` rc=0；证据 `results/subprocess_test.txt` / `results/subprocess_verify.json` / `results/subprocess_manifest.json` |

每个场景的 12 项校验全部通过；失败场景的完整目录（含 `campaign_report.json`、
`campaign_error.json`）会保留在 `results/failed-runs/`（本次运行无失败）。
机器可读汇总：`results/chaos_report.json`。

> 注：60 种子完整运行约 5–6 分钟，主要耗时是 WSL 环境下高频 fsync 的等待
> （进程自身 CPU 时间仅约 17s）；`--matrix-only` 约 30s，子进程测试约 10–15s。

---

## 7. 空间：低延迟转发 vs 攒段恢复

完整模型与实测表见 [`SPACE.md`](./SPACE.md) 与 `results/space_report.json`
（由 `python -m bridge_lab.space_bench` 生成，N=800、P=128B、K∈{1,2,8,32,128}
及 P=64/1024 敏感性）。结论摘要：

- **低延迟模式（K=1）**：延迟最小（每条立即成段、一次段确认后即逐条 ack），
  但段帧、段日志记录、映射账本行、审计都按消息数 N 支付；映射行数 = N，
  单位消息元数据放大最大。崩溃恢复单元 = 1 条载荷 `P` + 1 个段记录。
- **攒段模式（K 条/段）**：映射行数 = ⌈N/K⌉，段级固定开销与映射行摊薄 K 倍；
  桥不需要额外的持久化攒段缓冲（未 seal 的条目仍在 A 日志中、未 ack，崩溃后
  重新拉取即可），峰值**内存**攒段缓冲 ≈ `K·P`；崩溃恢复重放单元 = 一整段
  `K·P` 载荷 + 段帧 + 一条 seal 账本行。若恢复时存在 R 个未确认段
  （如目标长时间不可用后的账本积压），恢复重放字节 ≈
  `R·(K·P + seg_record_frame + seal_row_bytes)`。

---

## 8. 与真实系统的对应与边界

- 本实现用本地文件 + fsync 模拟持久日志与原子状态；`control.json` 的原子
  rename 对应协调者/etcd 的一次条件写，`fence_epoch` 对应 fencing token /
  term（如 Kafka controller epoch、Raft term、Flink/YARN 租约 epoch）。
- A 的 per-entry ack 对应 Kafka 消费者逐条 commit offset（或带条目级 ack 的
  队列）；B 的 per-segment ack 对应批量生产的整批 ack 与段式存储
  （对象存储 segment / 列式块）。
- 真实部署中桥世代应通过租约 + 心跳接管同一映射存储；本测试用
  `lease.json` term 与 epoch 栅栏表达同一机制，并额外用真实 SIGKILL 验证
  进程死亡后从磁盘重建。
- 未实现网络 RPC 与多机时钟；身份、映射、栅栏、幂等与恢复论证与传输无关，
  可直接迁移到带 RPC 的版本（服务方法即 RPC 边界，`AuditLog` 即请求日志）。
