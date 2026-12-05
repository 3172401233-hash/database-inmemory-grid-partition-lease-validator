# in-memory-grid partition lease validator

内存网格分区 ownership 状态机：把分区从 A 节点迁移到 B 节点时，按离散
时间片计算**合法写节点与规范数据版本**，并审计 split-brain、lease 续期
失败、backup 提升等故障，输出**冲突写、错误 owner 写和恢复顺序**。

> **模拟声明：本仓库中的所有节点都是模拟的。** A、B、协调器/lease
> 管理器、客户端 `c1/c2/c3` 以及网络事件全部是进程内的确定性模拟对象；
> 不连接任何真实内存网格、数据库、网络或时钟服务。时间是整数时间片
> `tick`，所有事件由测试/场景代码显式构造。代码仅依赖 Python 标准库，
> 以 **Python 3.8.2** 为兼容目标编写（未使用 3.9+ 语法/API），并已在
> 真实 CPython 3.8.20 与系统 Python 3.14 下跑通全部 `unittest`。

## 要解决的事故

题述场景被建模为 `split_brain_trace`（`partition_ownership/scenarios.py`）：

1. 分区 `P` 的 owner 是 `A`，lease epoch=1，TTL=10（`expires_at=10`），
   backup 是 `B`，规范数据版本 `v0`。
2. `t=2` A 与控制面网络隔离，无法续期、也收不到切换通知。
3. `t=3` 协调器开始 A→B 迁移；迁移开始本身**不改变**合法 owner。
4. `t=4` 写 `w1` 经 A（epoch=1）合法提交，规范版本到 `v1`。
5. `t=5` 客户端路由被提前切到 B（仍带 epoch=1），B 已开始接受写 `w2`
   （`base_version=0`）。此时 A 的 lease 未过期、epoch 仍是当前 term，
   所以 `w2` 是**错误 owner 写**，并与 `w1` 在 `base_version=0` 上形成
   双主分叉。
6. `t=6` 协调器把 B 提升为 owner 并把 epoch  bump 到 2（新 lease
   `expires_at=14`）。由于 A 仍隔离且旧 lease 未到期，fence 只能排队，
   状态机记录 `unsafe split-brain window`。
7. `t=7` `w3` 经 B（epoch=2）合法，规范版本 `v2`。
8. `t=8` A 网络恢复，排队的 epoch=2 fence 补发；A 仍按旧路由提交
   `w4`（epoch=1，`base_version=1`）→ 同时命中 `WRONG_OWNER` 与
   `EPOCH_FENCED`，被拒绝并记为落后版本冲突。
9. `t=9` `w5` 经 B（epoch=2）合法，规范版本 `v3`。

另一套 `migration_interruption_trace` 覆盖**迁移中断**：续期失败
（`t=5`）→ 迁移提交失败/中止（`t=6`）→ 旧 lease 在 `t=6` 到期、
该时间片无合法写节点 → `t=7` backup B 以 epoch=2 提升 → `t=9` A
恢复后提交旧 epoch 的 `w3` 被 fence 拒绝。

## 状态机与判定规则

每个分区维护一份权威 `PartitionState`：`owner`、单调递增 `epoch`
（fencing term）、`phase`、`lease_expires_at`、`backup`、规范
`data_version`、续期失败/到期记录、待送达 fence、路由历史等。

相位（`partition_ownership/models.py` 的 `Phase`）：

```
INIT ──> OWNED ──> MIGRATING ──┬──> OWNED        (MigrationCommit 成功, epoch+1)
              ^                ├──> OWNED/LEASE_EXPIRED (MigrationAbort)
              │                └──> LEASE_EXPIRED ──> PROMOTED (PromoteBackup, epoch+1)
              └──────────────────────────────────────────────┘
```

- 每个 tick 开始先做租约清扫：`tick >= lease_expires_at` 的活跃分区转入
  `LEASE_EXPIRED`，该切片 `legal_node=None`。
- 同一 tick 内事件按输入顺序应用（稳定排序保留顺序）。
- **一次写合法当且仅当**：
  1. 分区处于 `OWNED / MIGRATING / PROMOTED` 且 `tick < lease_expires_at`；
  2. 写的 `routed_node` 等于权威 `owner`；
  3. 写携带的 `epoch` 等于当前 `epoch`（更小 → `EPOCH_FENCED`，
     更大 → `EPOCH_MISMATCH`）。
- 只有合法写让规范 `data_version` 加一；非法写不进入规范链，只进入审计
  与冲突分支。
- 切换 owner（迁移提交或 backup 提升）一定 bump epoch；旧 owner 可达则
  立即送达 fence，不可达则记入 `pending_fence`，在 `NetworkHeal` 时补发。

### 三类输出

- `result.slices`：每个时间片 × 每个分区的 `SliceReport`
  （`phase / legal_node / legal_epoch / lease_expires_at / data_version`
  及该切片写审计）。
- `result.conflicting_writes`：分组冲突 `ConflictFinding`：
  - `SPLIT_BRAIN_FORK`：多个节点上的写共享同一 `base_version` 却落在
    不同 `routed_node`（双主分叉，含各分支 write id）；
  - `STALE_FENCED_WRITE`：携带旧 epoch 的落后写；
  - `MISROUTED_WRITE`：路由到非合法 owner 但 epoch 尚未过期的写
    （典型为迁移中 B 提前接受写）。
- `result.wrong_owner_writes()`：所有命中 `WRONG_OWNER` 的逐条写审计。
- `result.recovery_order`：按安全序生成的 `RecoveryStep` 列表
  （观测 → 冻结 → 等租约到期 → fence 旧主 → 提升 backup → 拒绝旧写 →
  隔离分支 → 对账合并 → 旧主降级追日志 → 刷新路由 → 恢复写入），
  每步带证据引用；规划器只输出与本次故障相关的步骤。

## 目录结构

```
partition_ownership/
  models.py      # 枚举、输入事件、配置、输出记录（Python 3.8 兼容）
  machine.py     # OwnershipStateMachine：tick 循环、租约/迁移/网络/fence
  audit.py       # 冲突检测 + 恢复顺序规划
  scenarios.py   # split_brain_trace / migration_interruption_trace
  demo.py        # python -m partition_ownership.demo 的文本报告
tests/
  test_split_brain.py            # 双主：逐切片版本、分叉、fence、恢复序
  test_migration_interruption.py # 迁移中断：续期失败、到期、backup 提升
  test_lease_fsm.py              # 续期、fencing、边界、demo、JSON 序列化
README.md
```

## 运行

```bash
# 全部 28 个 unittest（推荐，Python 3.8.2+ 均可）
python3 -m unittest discover -s tests -v

# 直接运行某个测试文件也可以（文件内已做 sys.path 引导）
python3 tests/test_split_brain.py

# 运行题述双主场景的逐时间片报告
python3 -m partition_ownership.demo
```

无第三方依赖；如需机器可读结果，`SimulationResult.to_dict()` 可直接
`json.dumps(..., ensure_ascii=False)`。

## 测试覆盖要点

- 双主场景逐 tick 断言 `(legal_node, legal_epoch, data_version)`：
  `t=4` A/e1/v1 → `t=5` 仍 A/e1/v1（w2 被拒）→ `t=6` B/e2 →
  `t=7` v2 → `t=8` 旧 A 的 w4 被 fence → `t=9` v3。
- 断言两条因果分叉：`base=0: A{w1} vs B{w2}`、
  `base=1: B{w3} vs A{w4}`，以及 `w2` 的 `MISROUTED_WRITE`、
  `w4` 的 `STALE_FENCED_WRITE`。
- 断言 fence 在 A 隔离期间为 `fence_pending(A, epoch=2)`，恢复后出现
  `fence_delivered_after_reconnect`，并记录
  `unsafe split-brain window` 警告。
- 迁移中断场景断言续期失败 tick=`[5]`、到期 tick=`[6]`、`t=6`
  `legal_node=None`、`t=7` B 以 epoch=2 提升且新 `expires_at=13`、
  合法链为 `w1@v1 -> w2@v2 -> w4@v3`。
- 恢复顺序测试断言关键偏序：等租约到期 < fence < 提升 backup <
  拒绝旧写 < 隔离分支 < 对账 < 旧主追赶 < 刷新路由 < 恢复写入，且末步
  必为 `RESUME_WRITES`，`order` 连续。
- 基础规则：续期延长 `expires_at`、续期失败不延长、TTL 边界
  `tick >= expires_at` 到期、迁移开始不切换 owner、提交即 bump epoch
  并 fence、未来 epoch 判为 `EPOCH_MISMATCH`、重复分区配置报错。

## 输出摘录（`python3 -m partition_ownership.demo`）

```
t=4  phase=MIGRATING   legal=A(epoch=1)  lease_expires_at=10  data_version=1
      write w1 route=A epoch=1 base=0  ACCEPTED -> canonical v1
t=5  phase=MIGRATING   legal=A(epoch=1)  lease_expires_at=10  data_version=1
      write w2 route=B epoch=1 base=0  REJECTED [WRONG_OWNER]
t=6  phase=PROMOTED    legal=B(epoch=2)  lease_expires_at=14  data_version=1
      note: unsafe split-brain window at t=6: A lease still valid
            (expires_at=10) and fence cannot be delivered ...
t=8  phase=PROMOTED    legal=B(epoch=2)  lease_expires_at=14  data_version=2
      write w4 route=A epoch=1 base=1  REJECTED [WRONG_OWNER,EPOCH_FENCED]

冲突写: SPLIT_BRAIN_FORK base_version=0 branches A->w1 ; B->w2
        SPLIT_BRAIN_FORK base_version=1 branches B->w3 ; A->w4
        STALE_FENCED_WRITE w4 writer_epoch=1 current_epoch=2
        MISROUTED_WRITE w2
错误 owner: w2@t=5 routed=B but legal=A ; w4@t=8 routed=A but legal=B(epoch=2)
恢复顺序: OBSERVE_FAULT -> FREEZE_WRITE_PATH -> FENCE_OLD_OWNER ->
          PROMOTE_BACKUP -> REJECT_STALE_WRITES -> QUARANTINE_ROGUE_WRITES ->
          RECONCILE_VERSION -> REBUILD_OLD_OWNER_AS_BACKUP ->
          UPDATE_CLIENT_ROUTING -> RESUME_WRITES
结论: 规范版本链 w1@v1 -> w3@v2 -> w5@v3；双主节点=['A', 'B']
```

## 接入自定义输入

构造 `PartitionConfig` 列表与 `Event` 列表（`LeaseRenew`、
`MigrationStart/Commit/Abort`、`PromoteBackup`、`NetworkIsolate/Heal`、
`RouteUpdate`、`BackupCatchUp`、`ClientWrite`），然后：

```python
from partition_ownership import OwnershipStateMachine

result = OwnershipStateMachine(configs).run(events)
for slice_report in result.slices:
    print(slice_report.tick, slice_report.legal_node, slice_report.data_version)
print(result.conflicting_writes)
print(result.wrong_owner_writes())
print(result.recovery_order)
```

这是一个**审计/推演状态机**：它按声明的协议计算“应当合法”的时间线，
并用同一套规则审计实际写入轨迹；真实网格接入时，可把各节点的 lease
renewal 结果、路由表版本、网络事件和写日志转换成上述事件喂入。
