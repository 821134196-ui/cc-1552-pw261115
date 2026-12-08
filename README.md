# pointwise_store —— 带热区与只读冷区的点式分片交接小库

一个**仅依赖 Python 标准库**的教学级/可验证小库，完整实现：

- 可写的**热区**（按代际 generation 组织，老客户端可长期持有热区句柄）；
- 交接后**只读的冷区**（不可变冷段 ColdSegment + 目录发布）；
- 交接后的**补丁表**（更正与迟到新行先提交、先可见）；
- 两种**可比较的分区切法**：① 短暂停写切法；② 并行建冷区后追平切法；
- 「冷区确认迟到 × 补丁先提交 × 原写端重启」**三件事交叠**的恢复编排（确定性交错 + 真实线程两版）；
- 追加式**日志重放**：逐笔解释每笔写的归属与迁移链；
- 时间片读 `[start, end)` 的严格不变量：**不缺行、不双计**，更正可折叠且可审计。

运行环境：Python 3.11+（3.10 亦可，使用了 `str | None` 注解的延迟求值）。

## 快速开始

```bash
# 全部 50 个 unittest 用例（标准库 unittest，无需安装依赖）
python3 -m unittest discover -s tests -v

# 端到端演示：两种切法对比 + 交叠恢复 + 重放归属表
python3 demo.py

# 或一键验收（编译检查 + 测试 + 演示）
bash run_checks.sh
```

演示完整输出存档见 [`docs/demo-output.txt`](docs/demo-output.txt)（末尾打印
`ALL CHECKS PASSED ✅`）。

## 领域模型与核心不变量

每笔写是不可变事实 `Write(write_id, key, ts, value, op, target_id, author, ...)`：

- `write_id` 是**全局幂等键**。写端重启后的 outbox 重投、客户端超时重发都带同一
  `write_id`，库在提交临界区内去重，返回既有归属（`dedup=True`），绝不产生第二行。
- `ts` 是**事件时间**（点在时间轴上的位置），时间片读按 `[start, end)` 半开区间过滤。
- `op`：`put`（新增点行，含交接后的迟到新行）、`correct`（更正既有写）、`delete`（墓碑）。

每笔写在任一时刻只有**一个当前归属** `Ownership(tier, zone_id)`：

| 归属 | 含义 | 何时进入 |
|---|---|---|
| `hot:gN` | 热区第 N 代际（可写） | 提交时分区尚未交接 |
| `cold:c-...` | 已发布只读冷段 | 交接发布时由热区**迁移**（move，非复制） |
| `patch:patch-N` | 补丁表行 | 分区已交接后到达的写（更正 / 迟到新行） |

归属迁移只改归属目录与容器索引（move 语义），并向日志追加 `ownership_moved`；
因此同一 `write_id` 不可能同时被两个容器计数。

**时间片读契约**（`Store.read_slice`）：

1. 从所有已发布冷段、补丁表、所有热代际收集 `ts ∈ [start,end)` 的写；
2. 按 `write_id` 去重，并与规范表 / 归属目录交叉校验（容器索引与目录不一致时记
   `anomalies` 并以归属目录为准）；
3. 按 `ingest_seq` 顺序把 `correct/delete` 折叠到对应 `put` 基点，输出有效点行
   `EffectiveRow`，其中保留 `contributing_write_ids` 与各贡献写的 `owners`；
4. `verify_slice(store, start, end)` 断言：期望 write_id 集合 == 实读集合、
   无重复、无异常、每笔写归属容器存在且唯一。

## 两种切法（同一剧本，可比较）

标准剧本 `build_scenario()`：分区 `P-hour=[0,60)` 交接；`w-01..w-05` 为交接前基础写
（`w-05` 的 ts=70 属新范围）；`w-06/w-07` 是事件时间落在 P 内的**迟到记录**；
`w-11` 是新范围写；`w-08` 是 writer-B 对 `w-02` 的更正（101.0→101.5）；
`w-09` 是交接后才到的 P 内迟到新行；`w-10` 是原写端重启后经新代际的新写；
重启 outbox 还会重投 `w-07`。

### A. 短暂停写切法 `execute_pause_cutover`

```
注册分区 → 开老句柄 h_old(g1) → 提交 w1..w5、迟到 w6,w7
→ pause_gate（新写快速失败 WritePaused）
→ writer-C 的 w-11 被拒并计数
→ drain() 等在途排空
→ build_cold_segment（停写态一次捕获全部 P 写，含迟到）
→ catch_up（空）→ confirm_late(w6,w7)（冷区确认）
→ publish_segment（原子迁移 6 笔到 cold:c-P-hour-1，g1 封存、轮转 g2）
→ resume_gate
→ w-11 同 write_id 幂等重试 → 落 hot:g2
→ w-08/w-09 → patch-1/patch-2
→ writer-A 重启：journal writer_restarted；重投 w-07 幂等命中 cold
→ 老句柄严格探测抛 StaleHandleError / 容忍读法读全 8 笔 → refresh 得 g2 句柄 → w-10
```

特点：停写窗口内写被**拒绝而非排队**，客户端凭 `write_id` 重试即可；切法简单、
构建期间无增量追赶；指标记录停写步数、被拒尝试数、重试 id。

### B. 并行建冷区后追平切法 `execute_parallel_cutover`

```
注册分区 → h_old(g1) → 提交 w1..w5
→ build_cold_segment(base_seq=5)：快照只捕获 w1..w4（构建与写入并行，无停写）
→ 构建步与写入交错：w6,w7（P 内迟到）、w-11（新范围）提交进热区 g1
→ catch_up_segment：追平增量 [w-06,w-07]
→ confirm_late(w6,w7)
→ publish_segment：发布前闭包扫描兜底 → 迁移 6 笔；g1 封存（relocated_to=c-...）→ g2
→ w-08/w-09 → 补丁表
→ 重启 / 重投去重 / 句柄刷新 / w-10（同 A）
```

特点：**零停写**（只有发布切换瞬间持锁线性化）；冷区构建与写入并行，靠
`base_seq` 快照 + 追平增量 + 发布前闭包扫描消除窗口；指标记录快照捕获数、
追平 id、确认 id。

### 可比性结论（`compare_strategies`）

两条路径跑同一份剧本、各自独立 store，断言：

- 11 个唯一 `write_id` 的业务事实（key/ts/value/op/target/author）完全一致；
- 四个时间片视图（`[0,60)`、`[60,120)`、`[0,120)`、`temp-1@[0,60)`）的有效行指纹逐行相等；
- P 分区 6 笔最终都在 `cold:c-P-hour-1`；`w-08/w-09` 都在 `patch-1/patch-2`；
- 唯一归属差异是 `w-11`：停写路径中它被拒后在轮换完成才重试 → `hot:g2`；
  并行路径中它在构建期直接提交、轮换前留在封存 `hot:g1`（封存代际仍可读）。
  该差异由 `Comparison.ownership_diffs` 给出中文解释，且不影响任何切片结果。

## 三件事交叠的恢复编排 `overlap.py`

`execute_overlap_deterministic` 用协作步序脚本把三个 actor 放在同一逻辑轴上交错，
步序区间为 cold `[5,12]`、restart `[6,18]`、patch `[11,14]`，三方存在共同交叠窗；
`execute_overlap_threaded` 用三个真实线程 + `threading.Event`
（`build_done / late_delivered / published / patch_first_done`）复现同样的偏序，
无 sleep、无抖动，两版最终归属 map 完全一致。

编排强制的关键顺序与校验（`ordering_checks`，测试逐条断言）：

1. **补丁先提交**：`w-08`（更正 w-02）的提交序号严格小于重启端恢复后的新写 `w-10`
   （线程版中 restart 线程在 `patch_first_done` 事件后才写 w-10）；
2. **冷区确认迟到**：重启端 outbox 重放的 `w-06/w-07` 先入热区增量，冷区追平、
   逐一 `cold_late_confirmed`，发布后归属 `cold:c-P-hour-1`；
3. **原写端重启**：记录 `writer_restarted(epoch=2)`，outbox 中 `w-07` 的重复副本
   重投被幂等去重；老句柄从 g1 路由到迁出冷段，`refresh()` 后经 g2 提交 w-10。

## 老热区句柄怎么办

`HotHandle` 是长期持有的路由令牌（`handle_id/client_id/pinned_generation`），
不直接持有可变表：

- **默认容忍模式** `h.read_slice(...)`：走 `Store.read_slice` 统一路由，自动覆盖
  cold（含 pinned 代际迁出的段）+ patch + 当前活跃热代际；结果带 `routing_notes`
  说明 pinned 代际状态与重定向目标。
- **严格模式** `h.read_slice(..., strict=True)`：绑定代际已封存时抛
  `StaleHandleError`（带 `relocated_to` 与 `active_generation`），老客户端据此
  调用 `h.refresh()` 重新握手。
- **朴素旧读法对照** `h.legacy_hot_scan(...)` / `Store.legacy_generation_scan`：
  模拟老客户端直接扫它认识的旧 `HotGeneration` 对象——能沿 `relocated_to` 指针
  读到迁往冷段的 6 笔分区写，但**视野不含补丁表**（漏掉 w-08/w-09）。这正是
  必须让老句柄走统一路由 / 刷新的原因；演示与测试都固化了这一对照。
- 老句柄上的 `h.write(...)` 同样经 store 当前路由：交接后按 `ts` 落到补丁表或新代际。

## 重放与归属解释

`Journal` 是线程安全的追加事件日志（内存 list，可选 JSONL 落盘）。事件覆盖
`write_committed`、`write_redelivered`、`ownership_moved`、`cold_build_started`、
`cold_catchup_merged`、`cold_late_confirmed`、`cold_published`、`handover_switched`、
`hot_generation_rotated`、`patch_committed`、闸门事件、`writer_restarted`、
`handle_opened` 等。

`replay_events(events)` 把日志折叠成等价投影 `ReplayReport`：

- `writes` / `ownership`：每笔写的规范事实与**最终唯一归属**；
- `history[write_id]`：完整迁移链（提交→hot:g1 → 追平并入 cold → 冷区确认 →
  hot:g1→cold:c-... → 重投幂等命中 …）；
- `AttributionRow.explanation` 生成中文归属说明，demo 打印全量 11 笔；
- `check_ownership_unique()` 校验每笔写的归属容器在日志中存在；
- `Journal.write_jsonl` / `Journal(path)` / `Journal.from_jsonl` 支持落盘后用
  全新重放核对（测试 `test_jsonl_roundtrip_in_fresh_journal`）。

## 代码结构

```
pointwise_store/
  model.py        # Write / Ownership / Patch / SliceRead / EffectiveRow / TraceStep
  errors.py       # WritePaused / StaleHandleError / UnknownTarget / IntegrityViolation ...
  journal.py      # 追加事件日志 + JSONL 持久化
  zones.py        # HotGeneration/HotZone（代际、封存、relocation）、ColdSegment/ColdZone、PatchTable
  handles.py      # HotHandle（容忍路由 / 严格陈旧信号 / refresh / 朴素旧扫描）
  store.py        # PointwiseStore：提交幂等、路由、闸门/drain、建段/追平/确认/发布、时间片读
  scenario.py     # 标准剧本 build_scenario()（两种切法与交叠编排共用）
  trace.py        # TraceRecorder：actor 步骤序、区间交叠分析、墙钟区间
  cutover.py      # 两种切法执行器 + compare_strategies
  overlap.py      # 三件事交叠：确定性交错版 + 真实线程版
  replay.py       # replay_events / AttributionRow / attribution_table / verify_slice
demo.py           # 端到端演示（python3 demo.py）
tests/            # 50 个 unittest 用例（核心/切法/句柄/交叠/重放/并发/演示脚本）
docs/demo-output.txt
run_checks.sh
```

## 需求追溯

| 需求（原话要点） | 实现 | 证据 |
|---|---|---|
| 带热区与只读冷区的小库 | `zones.py` 三层容器 + `store.py` 门面；冷段发布后无写接口 | `test_core_store.py`、`test_cutover.py` |
| 分区交接前合并迟到记录 | 停写路径停写态一次合并；并行路径快照+追平；`catch_up_segment` | `test_cutover.ParallelCutoverTest.test_parallel_metrics_snapshot_then_catchup` |
| 交接后的更正走补丁表 | 交接后按 `ts` 路由 `PatchTable`；`correct` 折叠生效 | `test_core_store.test_partitioned_write_after_handover_routes_to_patch`、`test_cutover` |
| 老客户端仍握着热区句柄 | `HotHandle` 统一路由 + `StaleHandleError` + `refresh` + legacy 对照 | `tests/test_handles.py`（6 用例） |
| 短暂停写切法 | `execute_pause_cutover`：闸门/拒绝计数/drain/发布/重试 | `PauseCutoverTest`（7 用例） |
| 并行建冷区后追平切法 | `execute_parallel_cutover`：base_seq 快照、交错、追平、确认、闭包发布 | `ParallelCutoverTest`（6 用例） |
| 两种切法可比较 | `compare_strategies`：同一剧本、事实一致、切片指纹等价、差异可解释 | `ComparisonTest`（3 用例） |
| 冷区确认迟到 / 补丁先提交 / 原写端重启交叠 | `overlap.py` 双版本；步序区间交叠 + 顺序约束 + 线程版一致性 | `tests/test_overlap.py`（9 用例）、`test_demo.py` |
| 重放解释每笔写归属 | `replay.py` 迁移链 + 中文 explanation + JSONL 落盘重放 | `tests/test_replay.py`（6 用例）、demo 归属表 |
| 同一时间片不缺行不双计 | write_id 幂等、move 归属唯一、读去重交叉校验、`verify_slice`、并发压力 | `test_core_store`、`test_concurrency.py`（3 用例，含 8×200 写与发布交叠、16 线程同 id） |

## 设计取舍说明

- **内存实现 + 日志为事实源**：所有状态可由日志重放重建；持久化仅示范 JSONL，
  不依赖 sqlite 等（仓库 `.gitignore` 忽略 `*.db/*.sqlite*`）。
- **更正模型**：更正/删除是带 `target_id` 的独立不可变写，投影时按提交序折叠到
  PUT 基点；事实层保留全部写（审计与归属解释需要），有效层每点一行。
- **并发正确性**：提交路由与发布切换都在同一把 RLock 内做 check-then-act；
  发布时闭包扫描兜底窗口内漏并；闸门检查与 in-flight 计数在 Condition 临界区，
  `drain()` 可等待在途。线程版交叠与 1600 写压力测试连续多轮稳定通过。
- **确定性优先**：核心剧本与交叠的主验证走确定性步序；真实线程版用于证明并发形态，
  用 Event 固定偏序而非 sleep，避免抖动。
