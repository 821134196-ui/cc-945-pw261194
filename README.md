# 作业控制器：三类失败结果的重试分账

批处理平台上，一个作业停下来有三种语义完全不同的原因，必须分开计量：

| 结果 | 触发事件 | 含义 | 消耗的额度 |
|------|----------|------|------------|
| 应用退出 | `ProcessExit(exit_code != 0)` | 进程真实终止，应用自身失败 | `app_retries` |
| 平台驱逐 | `NodeLost` | 节点被平台确认丢失，与应用无关 | `eviction_retries`（独立基础设施额度） |
| 状态未知 | `NodeUnreachable` → 宽限期满仍无证据 | 不知道进程死活 | 等待期内不消耗；投机重试才扣 `unknown_retries` |

关键约束：**节点宕机绝不能耗尽应用的容错预算**，因此三笔额度独立计数、独立判耗尽。

## 状态机

```
                         ProcessExit(0)
            RUNNING ───────────────────────► SUCCEEDED
              │  │
              │  └─ ProcessExit(≠0) ─► FAILED ──(有 app 额度)──► 新代次 RUNNING
              │
              ├─ NodeUnreachable ─► UNKNOWN（启动宽限定时器，不重试、不记账）
              │                       │
              │     ┌─────────────────┼──────────────────────┐
              │     │                 │                      │
              │  NodeRecovered     ProcessExit            NodeLost
              │  (alive=True)      （确凿证据，按退出码走 app 账）  （改判 EVICTED，走 eviction 账）
              │     │
              │  回 RUNNING
              │
              └─ NodeLost ─► EVICTED ──(有 eviction 额度)──► 新代次 RUNNING

UNKNOWN 宽限期满仍无任何证据：
  有 unknown 额度 → 保留旧代次 UNKNOWN，发起投机重试（新代次，扣 unknown）
  无 unknown 额度 → UNRESOLVED（不谎报 FAILED，因为没有失败证据）
```

## 代次（generation）与 exec_id 围栏

每次尝试分配唯一 `exec_id`，所有事件按 `exec_id` 路由：

- **重复退出通知**：同一 `exec_id` 的第二条 `ProcessExit` 被幂等丢弃，计入
  `duplicate_exits`，不重复扣额度。
- **迟到通知**：事件落到旧代次上处理，绝不污染当前运行的代次。
- **孤儿事件**：找不到 `exec_id` 的通知计入 `orphan_events` 并忽略。
- **迟到成功追上新一轮**：旧代次收到 `ProcessExit(0)` 时，取消所有投机启动的
  后继代次（置 `CANCELLED`），逐笔退还它们占用的额度（`refunds`），作业整体
  判定 `SUCCEEDED`。

## 什么时候应该继续等证据

收到 `NodeUnreachable`（心跳超时）时**什么都不要判**，进入 UNKNOWN 宽限期：

1. 宽限期内 `NodeRecovered(alive=True)` → 进程活着，回 RUNNING，零消耗；
2. 宽限期内 `ProcessExit` 到达 → 有确凿证据，按退出码正常走 app 账；
3. 宽限期内 `NodeLost` 到达 → 平台确认丢失，改判驱逐，走 eviction 账；
4. 宽限期满仍无任何证据 → 才允许发起一次投机重试，且只扣 unknown 额度；
5. unknown 额度也耗尽 → 标记 `UNRESOLVED` 交人工/上层处理，不能谎报失败。

对非幂等作业，第 4 步的投机重试可能导致双跑；此时应把
`max_unknown_retries` 设为 0，让作业停在 UNRESOLVED 等待人工裁决，而不是
自动重跑。

## 计费时点（容易写错的地方）

额度统一在**决定启动一次重试试**时检查并扣减，而不是在失败发生时扣。
`Attempt.charged_to` 只作为迟到证据到达时退还对账的元数据。否则一条重试
链上的后继尝试会因为"额度已在前驱处扣过"而跳过预算检查，形成永不耗尽的
重试循环。

## 运行

```bash
python3 -m unittest discover -s tests -v   # 12 个测试
python3 demo.py                            # 三个场景 + 等待对照的完整日志
```

## 文件

- `job_controller/controller.py` — 控制器、事件与状态机
- `tests/test_job_controller.py` — 三类场景与等待时机的单测
- `demo.py` — 端到端演示与额度对账输出
